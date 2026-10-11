//! Closing operations (uzávierkové účtovné operácie) of single-entry books under
//! decree MF/27076/2007-74. Each case names the book event it belongs to and the
//! tax categories it may change; a positive allocation increases its category.

use common::proto::komp_ac::single_entry_accounting as api;
use rust_decimal::Decimal;
use tonic::Status;

use super::model::{self, Allocation, Flow};
use api::ClosingCase as Case;
use api::RegisterKind as Register;
use api::RegisterMovementKind as Movement;
use api::TaxCategory as Category;

/// The book event that carries a closing operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Book {
    /// A standalone closing adjustment in the cash journal.
    Journal,
    Register(Register, Movement),
    /// A noncash settlement of a receivable or payable.
    Obligation(api::ObligationKind),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    Increase,
    Decrease,
    Either,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pairing {
    None,
    /// § 6(4): income equal to the depreciation of an asset found at the count.
    IncomeEqualsExpense,
    /// § 18(3), § 18(7), § 18a(3): income up to the depreciation of a funded asset.
    IncomeAtMostExpense,
    /// § 15(1): the use of a provision moves expenses between categories.
    ExpensesNetZero,
}

#[derive(Debug)]
struct Rule {
    categories: &'static [(Category, Direction)],
    /// The operation may be posted without a tax effect.
    optional: bool,
    pairing: Pairing,
}

use Direction::{Decrease, Either, Increase};

const E6_UP: &[(Category, Direction)] = &[(Category::OtherDeductibleExpense, Increase)];
const E6_EITHER: &[(Category, Direction)] = &[(Category::OtherDeductibleExpense, Either)];
const D3_UP: &[(Category, Direction)] = &[(Category::OtherTaxableIncome, Increase)];
const D3_EITHER: &[(Category, Direction)] = &[(Category::OtherTaxableIncome, Either)];
const E6_AND_D3_UP: &[(Category, Direction)] = &[
    (Category::OtherDeductibleExpense, Increase),
    (Category::OtherTaxableIncome, Increase),
];
const E5_UP: &[(Category, Direction)] = &[(Category::SocialFund, Increase)];
const E1_DOWN: &[(Category, Direction)] = &[(Category::StockPurchases, Decrease)];
const PROVISION_USE: &[(Category, Direction)] = &[
    (Category::OtherDeductibleExpense, Decrease),
    (Category::StockPurchases, Increase),
    (Category::Services, Increase),
    (Category::Wages, Increase),
    (Category::InsuranceAndContributions, Increase),
    (Category::SocialFund, Increase),
];
const TAXABLE_INCOME_UP: &[(Category, Direction)] = &[
    (Category::GoodsSales, Increase),
    (Category::ProductsAndServices, Increase),
    (Category::OtherTaxableIncome, Increase),
];
const TAXABLE_EXPENSES_UP: &[(Category, Direction)] = &[
    (Category::StockPurchases, Increase),
    (Category::Services, Increase),
    (Category::Wages, Increase),
    (Category::InsuranceAndContributions, Increase),
    (Category::SocialFund, Increase),
    (Category::OtherDeductibleExpense, Increase),
];
const ANY: &[(Category, Direction)] = &[
    (Category::GoodsSales, Either),
    (Category::ProductsAndServices, Either),
    (Category::OtherTaxableIncome, Either),
    (Category::StockPurchases, Either),
    (Category::Services, Either),
    (Category::Wages, Either),
    (Category::InsuranceAndContributions, Either),
    (Category::SocialFund, Either),
    (Category::OtherDeductibleExpense, Either),
    (Category::NonTaxableIncome, Either),
    (Category::NonDeductibleExpense, Either),
];

const fn required(categories: &'static [(Category, Direction)]) -> Rule {
    Rule { categories, optional: false, pairing: Pairing::None }
}

fn asset(kind: Register) -> bool {
    matches!(kind, Register::TangibleAsset | Register::IntangibleAsset)
}

fn inventory(kind: Register) -> bool {
    matches!(
        kind,
        Register::InventoryMaterials | Register::InventoryGoods | Register::InventoryOther
    )
}

fn rule(case: Case, book: Book) -> Result<Rule, Status> {
    Ok(match (case, book) {
        // § 20(8): tax depreciation is an other expense; an adjustment corrects it.
        (Case::Depreciation, Book::Register(kind, Movement::Depreciation)) if asset(kind) => required(E6_UP),
        (Case::Depreciation, Book::Register(kind, Movement::Adjustment)) if asset(kind) => required(E6_EITHER),
        // § 6(4)
        (Case::FoundAssetDepreciation, Book::Register(kind, Movement::Depreciation)) if asset(kind) => {
            Rule { categories: E6_AND_D3_UP, optional: false, pairing: Pairing::IncomeEqualsExpense }
        }
        // § 18(3), § 18(7), § 18a(3)
        (Case::FundedAssetDepreciation, Book::Register(kind, Movement::Depreciation)) if asset(kind) => {
            Rule { categories: E6_AND_D3_UP, optional: false, pairing: Pairing::IncomeAtMostExpense }
        }
        // § 16(3), § 16a(3)
        (Case::AdjustmentWriteOff, Book::Register(Register::ActiveValuationAdjustment, Movement::Depreciation)) => required(E6_UP),
        (Case::AdjustmentWriteOff, Book::Register(Register::PassiveValuationAdjustment, Movement::Depreciation)) => required(D3_UP),
        // § 15(1)
        (Case::ProvisionCreation, Book::Register(Register::Provision, Movement::Acquisition)) => required(E6_UP),
        (Case::ProvisionUse, Book::Register(Register::Provision, Movement::Disposal)) => {
            Rule { categories: PROVISION_USE, optional: true, pairing: Pairing::ExpensesNetZero }
        }
        // § 7(3)
        (Case::SocialFundCreation, Book::Register(Register::SocialFund, Movement::Acquisition)) => required(E5_UP),
        (Case::SocialFundRelease, Book::Register(Register::SocialFund, Movement::Disposal)) => required(D3_UP),
        // § 11(7)
        (Case::InventoryShortage, Book::Register(kind, Movement::Disposal)) if inventory(kind) => required(E1_DOWN),
        // § 14(2); the decree does not state the direction of the d3 change.
        (Case::ReceivableWriteOff, Book::Obligation(api::ObligationKind::Receivable)) => required(D3_EITHER),
        // § 14(3): the write-off ends the receivable without a tax effect.
        (Case::TaxWriteOff, Book::Obligation(api::ObligationKind::Receivable)) => {
            Rule { categories: &[], optional: true, pairing: Pairing::None }
        }
        // § 14(7): only amounts that enter the tax base.
        (Case::Offset, Book::Obligation(api::ObligationKind::Receivable)) => {
            Rule { categories: TAXABLE_INCOME_UP, optional: true, pairing: Pairing::None }
        }
        (Case::Offset, Book::Obligation(api::ObligationKind::Payable)) => {
            Rule { categories: TAXABLE_EXPENSES_UP, optional: true, pairing: Pairing::None }
        }
        // § 18(3)
        (Case::SubsidyUsed, Book::Journal) => required(D3_UP),
        // § 2(3): storno in the wrong category and the amount in the correct one.
        (Case::ErrorCorrection, Book::Journal) => required(ANY),
        (Case::Other, Book::Journal) => required(ANY),
        (Case::Other, _) => Rule { categories: ANY, optional: true, pairing: Pairing::None },
        _ => {
            return Err(Status::invalid_argument(
                "This closing case does not apply to this book operation",
            ));
        }
    })
}

/// Checks the tax allocations of a closing operation against its legal case.
pub(super) fn validate(
    case: Option<Case>,
    book: Book,
    allocations: &[Allocation],
) -> Result<(), Status> {
    let Some(case) = case else {
        if allocations.is_empty() && book != Book::Journal {
            return Ok(());
        }
        return Err(Status::invalid_argument(
            "Select the closing case that explains these tax allocations",
        ));
    };
    let rule = rule(case, book)?;
    if allocations.is_empty() {
        return if rule.optional {
            Ok(())
        } else {
            Err(Status::invalid_argument(
                "This closing case needs tax allocations",
            ))
        };
    }
    let mut income = Decimal::ZERO;
    let mut expenses = Decimal::ZERO;
    for allocation in allocations {
        let direction = rule
            .categories
            .iter()
            .find(|(category, _)| *category == allocation.category)
            .map(|(_, direction)| *direction);
        let allowed = match direction {
            Some(Increase) => allocation.amount > Decimal::ZERO,
            Some(Decrease) => allocation.amount < Decimal::ZERO,
            Some(Either) => true,
            None => false,
        };
        if !allowed {
            return Err(Status::invalid_argument(
                "This closing case cannot change this tax category in this direction",
            ));
        }
        match model::category_flow(allocation.category)? {
            Flow::Income => income = model::add(income, allocation.amount)?,
            Flow::Expense => expenses = model::add(expenses, allocation.amount)?,
        }
    }
    let paired = match rule.pairing {
        Pairing::None => true,
        Pairing::IncomeEqualsExpense => income == expenses,
        Pairing::IncomeAtMostExpense => income <= expenses,
        Pairing::ExpensesNetZero => expenses.is_zero(),
    };
    if !paired {
        return Err(Status::invalid_argument(match rule.pairing {
            Pairing::IncomeEqualsExpense => {
                "The income from a found asset must equal its depreciation"
            }
            Pairing::IncomeAtMostExpense => {
                "The income from a subsidy or sponsorship cannot exceed the depreciation"
            }
            _ => "The use of a provision must move its expense into the actual expense category",
        }));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allocation(category: Category, amount: i64) -> Allocation {
        Allocation { category, amount: Decimal::from(amount) }
    }

    fn depreciation(kind: Register) -> Book {
        Book::Register(kind, Movement::Depreciation)
    }

    #[test]
    fn tax_depreciation_increases_other_expenses_only() {
        let book = depreciation(Register::TangibleAsset);
        let case = Some(Case::Depreciation);
        assert!(validate(case, book, &[allocation(Category::OtherDeductibleExpense, 500)]).is_ok());
        assert!(validate(case, book, &[allocation(Category::OtherDeductibleExpense, -500)]).is_err());
        assert!(validate(case, book, &[allocation(Category::Services, 500)]).is_err());
        assert!(validate(case, book, &[]).is_err());
        assert!(validate(case, depreciation(Register::InventoryGoods), &[allocation(Category::OtherDeductibleExpense, 500)]).is_err());
        let correction = Book::Register(Register::TangibleAsset, Movement::Adjustment);
        assert!(validate(case, correction, &[allocation(Category::OtherDeductibleExpense, -100)]).is_ok());
    }

    #[test]
    fn found_asset_income_equals_its_depreciation() {
        let book = depreciation(Register::TangibleAsset);
        let case = Some(Case::FoundAssetDepreciation);
        let both = [allocation(Category::OtherDeductibleExpense, 1_000), allocation(Category::OtherTaxableIncome, 1_000)];
        assert!(validate(case, book, &both).is_ok());
        let less = [allocation(Category::OtherDeductibleExpense, 1_000), allocation(Category::OtherTaxableIncome, 400)];
        assert!(validate(case, book, &less).is_err());
        assert!(validate(case, book, &both[..1]).is_err());
    }

    #[test]
    fn funded_asset_income_is_at_most_its_depreciation() {
        let book = depreciation(Register::IntangibleAsset);
        let case = Some(Case::FundedAssetDepreciation);
        let part = [allocation(Category::OtherDeductibleExpense, 1_000), allocation(Category::OtherTaxableIncome, 600)];
        assert!(validate(case, book, &part).is_ok());
        let more = [allocation(Category::OtherDeductibleExpense, 1_000), allocation(Category::OtherTaxableIncome, 1_200)];
        assert!(validate(case, book, &more).is_err());
    }

    #[test]
    fn provision_use_moves_its_expense_into_the_actual_category() {
        let book = Book::Register(Register::Provision, Movement::Disposal);
        let case = Some(Case::ProvisionUse);
        let moved = [allocation(Category::OtherDeductibleExpense, -800), allocation(Category::Services, 800)];
        assert!(validate(case, book, &moved).is_ok());
        assert!(validate(case, book, &[]).is_ok());
        let unbalanced = [allocation(Category::OtherDeductibleExpense, -800), allocation(Category::Services, 700)];
        assert!(validate(case, book, &unbalanced).is_err());
        let creation = Book::Register(Register::Provision, Movement::Acquisition);
        assert!(validate(Some(Case::ProvisionCreation), creation, &[allocation(Category::OtherDeductibleExpense, 800)]).is_ok());
    }

    #[test]
    fn valuation_adjustment_write_off_depends_on_its_side() {
        let case = Some(Case::AdjustmentWriteOff);
        let active = depreciation(Register::ActiveValuationAdjustment);
        let passive = depreciation(Register::PassiveValuationAdjustment);
        assert!(validate(case, active, &[allocation(Category::OtherDeductibleExpense, 50)]).is_ok());
        assert!(validate(case, passive, &[allocation(Category::OtherTaxableIncome, 50)]).is_ok());
        assert!(validate(case, passive, &[allocation(Category::OtherDeductibleExpense, 50)]).is_err());
    }

    #[test]
    fn social_fund_and_inventory_shortage_follow_the_decree() {
        let creation = Book::Register(Register::SocialFund, Movement::Acquisition);
        assert!(validate(Some(Case::SocialFundCreation), creation, &[allocation(Category::SocialFund, 300)]).is_ok());
        let release = Book::Register(Register::SocialFund, Movement::Disposal);
        assert!(validate(Some(Case::SocialFundRelease), release, &[allocation(Category::OtherTaxableIncome, 120)]).is_ok());
        let shortage = Book::Register(Register::InventoryGoods, Movement::Disposal);
        assert!(validate(Some(Case::InventoryShortage), shortage, &[allocation(Category::StockPurchases, -45)]).is_ok());
        assert!(validate(Some(Case::InventoryShortage), shortage, &[allocation(Category::StockPurchases, 45)]).is_err());
    }

    #[test]
    fn obligation_cases_match_the_obligation_side() {
        let receivable = Book::Obligation(api::ObligationKind::Receivable);
        let payable = Book::Obligation(api::ObligationKind::Payable);
        assert!(validate(Some(Case::TaxWriteOff), receivable, &[]).is_ok());
        assert!(validate(Some(Case::TaxWriteOff), receivable, &[allocation(Category::OtherDeductibleExpense, 10)]).is_err());
        assert!(validate(Some(Case::TaxWriteOff), payable, &[]).is_err());
        assert!(validate(Some(Case::Offset), receivable, &[allocation(Category::ProductsAndServices, 200)]).is_ok());
        assert!(validate(Some(Case::Offset), payable, &[allocation(Category::Services, 200)]).is_ok());
        assert!(validate(Some(Case::Offset), payable, &[allocation(Category::ProductsAndServices, 200)]).is_err());
        assert!(validate(Some(Case::ReceivableWriteOff), receivable, &[allocation(Category::OtherTaxableIncome, -90)]).is_ok());
        assert!(validate(None, payable, &[]).is_ok());
        assert!(validate(None, payable, &[allocation(Category::Services, 200)]).is_err());
    }

    #[test]
    fn journal_closing_adjustments_need_a_case_without_its_own_book() {
        let d3 = [allocation(Category::OtherTaxableIncome, 2_000)];
        assert!(validate(Some(Case::SubsidyUsed), Book::Journal, &d3).is_ok());
        assert!(validate(Some(Case::Other), Book::Journal, &d3).is_ok());
        assert!(validate(Some(Case::Other), Book::Journal, &[]).is_err());
        assert!(validate(Some(Case::Depreciation), Book::Journal, &[allocation(Category::OtherDeductibleExpense, 2)]).is_err());
        assert!(validate(None, Book::Journal, &d3).is_err());
        let correction = [allocation(Category::Services, -70), allocation(Category::StockPurchases, 70)];
        assert!(validate(Some(Case::ErrorCorrection), Book::Journal, &correction).is_ok());
    }
}

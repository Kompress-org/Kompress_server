use std::collections::BTreeSet;

use common::proto::komp_ac::single_entry_accounting as api;
use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{parse_decimal_exact, require_iso_currency_code};
use crate::column_types::money_calculation::{MoneyCalculation, exact_add};

pub(super) trait StoredChoice: Sized + Copy {
    fn storage(self) -> &'static str;
    fn from_storage(value: &str) -> Result<Self, Status>;
}

macro_rules! stored_choice {
    ($name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        impl StoredChoice for api::$name {
            fn storage(self) -> &'static str {
                match self { $(Self::$variant => $value,)+ Self::Unspecified => "unspecified" }
            }
            fn from_storage(value: &str) -> Result<Self, Status> {
                match value {
                    $($value => Ok(Self::$variant),)+
                    _ => Err(Status::data_loss(concat!("Invalid stored single-entry ", stringify!($name)))),
                }
            }
        }
    };
}

stored_choice!(PeriodState { Open => "open", Closed => "closed" });
stored_choice!(CashAccountKind { Cash => "cash", Bank => "bank" });
stored_choice!(EntryKind {
    Receipt => "receipt", Payment => "payment", TransferOut => "transfer_out", TransferIn => "transfer_in",
    ClosingAdjustment => "closing_adjustment", OpeningBalance => "opening_balance", Reversal => "reversal",
    CurrencyRevaluation => "currency_revaluation", NoncashSettlement => "noncash_settlement",
    OpeningTransfer => "opening_transfer",
    TransferAdjustment => "transfer_adjustment",
});
stored_choice!(TaxCategory {
    GoodsSales => "goods_sales", ProductsAndServices => "products_and_services", OtherTaxableIncome => "other_taxable_income",
    StockPurchases => "stock_purchases", Services => "services", Wages => "wages",
    InsuranceAndContributions => "insurance_and_contributions", SocialFund => "social_fund",
    OtherDeductibleExpense => "other_deductible_expense", NonTaxableIncome => "non_taxable_income",
    NonDeductibleExpense => "non_deductible_expense",
});
stored_choice!(ObligationKind { Receivable => "receivable", Payable => "payable" });
stored_choice!(ObligationClass {
    Trade => "trade", Loan => "loan", Advance => "advance", Employment => "employment", Tax => "tax", Other => "other",
});
stored_choice!(RegisterKind {
    TangibleAsset => "tangible_asset", IntangibleAsset => "intangible_asset", FinancialAsset => "financial_asset",
    InventoryOther => "inventory_other", CashEquivalent => "cash_equivalent", SocialFund => "social_fund",
    VatReceivable => "vat_receivable", VatPayable => "vat_payable",
    InventoryMaterials => "inventory_materials", InventoryGoods => "inventory_goods", ShortTermFinancialAsset => "short_term_financial_asset",
    ActiveValuationAdjustment => "active_valuation_adjustment", PassiveValuationAdjustment => "passive_valuation_adjustment", Provision => "provision",
});
stored_choice!(RegisterMovementKind {
    Acquisition => "acquisition", Disposal => "disposal", Depreciation => "depreciation",
    Adjustment => "adjustment", OpeningBalance => "opening_balance",
});
stored_choice!(ClosingCase {
    Depreciation => "depreciation", FoundAssetDepreciation => "found_asset_depreciation",
    FundedAssetDepreciation => "funded_asset_depreciation", AdjustmentWriteOff => "adjustment_write_off",
    ProvisionCreation => "provision_creation", ProvisionUse => "provision_use",
    SocialFundCreation => "social_fund_creation", SocialFundRelease => "social_fund_release",
    InventoryShortage => "inventory_shortage", ReceivableWriteOff => "receivable_write_off",
    TaxWriteOff => "tax_write_off", Offset => "offset", SubsidyUsed => "subsidy_used",
    ErrorCorrection => "error_correction", Other => "other",
});

pub(super) fn choice<T: TryFrom<i32>>(value: i32, label: &str) -> Result<T, Status> {
    if value == 0 {
        return Err(Status::invalid_argument(format!("Select {label}")));
    }
    T::try_from(value).map_err(|_| Status::invalid_argument(format!("Invalid {label}")))
}

pub(super) fn optional_choice<T: TryFrom<i32>>(value: i32, label: &str) -> Result<Option<T>, Status> {
    if value == 0 { Ok(None) } else { choice(value, label).map(Some) }
}

pub(super) fn id(value: &str, label: &str) -> Result<i64, Status> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Status::invalid_argument(format!("Invalid {label}")));
    }
    value
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| Status::invalid_argument(format!("Invalid {label}")))
}

pub(super) fn optional_id(value: &str, label: &str) -> Result<Option<i64>, Status> {
    if value.is_empty() {
        Ok(None)
    } else {
        id(value, label).map(Some)
    }
}

pub(super) fn date(value: &str, label: &str) -> Result<Date, Status> {
    value
        .parse()
        .map_err(|_| Status::invalid_argument(format!("Invalid {label}")))
}

pub(super) fn text(
    value: &str,
    label: &str,
    required: bool,
    limit: usize,
) -> Result<String, Status> {
    let value = value.trim();
    if (required && value.is_empty()) || value.len() > limit || value.chars().any(char::is_control)
    {
        return Err(Status::invalid_argument(format!("Invalid {label}")));
    }
    Ok(value.into())
}

pub(super) fn decimal(value: &str, label: &str) -> Result<Decimal, Status> {
    parse_decimal_exact(value).map_err(|_| Status::invalid_argument(format!("Invalid {label}")))
}

pub(super) fn currency_amount(value: &str, currency: &str) -> Result<Decimal, Status> {
    let unit = require_iso_currency_code(currency).map_err(Status::invalid_argument)?;
    let amount = decimal(value, "amount")?;
    if amount.normalize().scale() > unit.exponent {
        return Err(Status::invalid_argument(
            "Amount exceeds the currency's precision",
        ));
    }
    Ok(amount)
}

pub(super) fn eur(value: &str) -> Result<Decimal, Status> {
    currency_amount(value, "EUR")
}

pub(super) fn add(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    exact_add(left, right)
        .ok_or_else(|| Status::out_of_range("Single-entry amount exceeds supported precision"))
}

pub(super) fn converted(amount: Decimal, rate: Decimal) -> Result<Decimal, Status> {
    if rate <= Decimal::ZERO {
        return Err(Status::invalid_argument(
            "The EUR exchange rate must be positive",
        ));
    }
    prorate(amount, rate, Decimal::ONE)
}

pub(super) fn prorate(amount: Decimal, numerator: Decimal, denominator: Decimal) -> Result<Decimal, Status> {
    use common::proto::komp_ac::table_definition::MoneyRounding;
    use crate::column_types::money::IsoMoney;
    let result = MoneyCalculation::from(IsoMoney::from_decimal(amount, rusty_money::iso::EUR))
        .mul(numerator).and_then(|value| value.div(denominator))
        .and_then(|value| value.finish(MoneyRounding::HalfUp))
        .map_err(Status::out_of_range)?;
    Ok(*result.amount())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Flow {
    Income,
    Expense,
}

pub(super) fn category_flow(category: api::TaxCategory) -> Result<Flow, Status> {
    use api::TaxCategory::*;
    match category {
        GoodsSales | ProductsAndServices | OtherTaxableIncome | NonTaxableIncome => {
            Ok(Flow::Income)
        }
        StockPurchases
        | Services
        | Wages
        | InsuranceAndContributions
        | SocialFund
        | OtherDeductibleExpense
        | NonDeductibleExpense => Ok(Flow::Expense),
        Unspecified => Err(Status::invalid_argument("Select a tax category")),
    }
}

#[derive(Clone, Debug)]
pub(super) struct Allocation {
    pub category: api::TaxCategory,
    pub amount: Decimal,
}

impl Allocation {
    pub(super) fn cash_effect(&self) -> Result<Decimal, Status> {
        Ok(match category_flow(self.category)? {
            Flow::Income => self.amount,
            Flow::Expense => -self.amount,
        })
    }

    pub(super) fn to_proto(&self) -> api::Allocation {
        api::Allocation {
            category: self.category as i32,
            amount_eur: self.amount.normalize().to_string(),
        }
    }
}

pub(super) fn allocations(values: &[api::Allocation]) -> Result<Vec<Allocation>, Status> {
    let mut seen = BTreeSet::new();
    values
        .iter()
        .map(|value| {
            let category: api::TaxCategory = choice(value.category, "tax category")?;
            if !seen.insert(category) {
                return Err(Status::invalid_argument(
                    "A tax category may appear only once per entry",
                ));
            }
            let amount = eur(&value.amount_eur)?;
            if amount.is_zero() {
                return Err(Status::invalid_argument(
                    "A tax allocation must have a nonzero amount",
                ));
            }
            Ok(Allocation { category, amount })
        })
        .collect()
}

#[derive(Clone, Debug)]
pub(super) struct Entry {
    pub period_id: i64,
    pub booked_on: Date,
    pub document_number: String,
    pub description: String,
    pub kind: api::EntryKind,
    pub cash_account_id: Option<i64>,
    pub amount: Decimal,
    pub amount_eur: Decimal,
    pub exchange_rate: Decimal,
    pub exchange_rate_evidence: String,
    pub allocations: Vec<Allocation>,
    pub transfer_reference: String,
    pub closing_case: Option<api::ClosingCase>,
    /// Set by the server when a closing adjustment belongs to a settlement.
    pub closes_entry_id: Option<i64>,
}

impl Entry {
    pub(super) fn parse(
        input: &api::JournalEntry,
        currency: &str,
        starts_on: Date,
        ends_on: Date,
    ) -> Result<Self, Status> {
        use api::EntryKind;
        let kind = choice(input.kind, "entry kind")?;
        if kind == EntryKind::Reversal
            || !input.reverses_entry_id.is_empty()
            || !input.id.is_empty()
            || !input.created_at.is_empty()
            || !input.closes_entry_id.is_empty()
        {
            return Err(Status::invalid_argument(
                "Use the correction operation to reverse a recorded entry",
            ));
        }
        let booked_on = date(&input.booked_on, "booking date")?;
        if booked_on < starts_on || booked_on > ends_on {
            return Err(Status::invalid_argument(
                "The booking date is outside the selected period",
            ));
        }
        let entry = Self {
            period_id: id(&input.period_id, "period")?,
            booked_on,
            document_number: text(&input.document_number, "document number", true, 256)?,
            description: text(&input.description, "description", true, 4096)?,
            kind,
            cash_account_id: optional_id(&input.cash_account_id, "cash account")?,
            amount: currency_amount(&input.amount, currency)?,
            amount_eur: eur(&input.amount_eur)?,
            exchange_rate: decimal(&input.exchange_rate, "exchange rate")?,
            exchange_rate_evidence: text(
                &input.exchange_rate_evidence,
                "exchange-rate evidence",
                currency != "EUR",
                4096,
            )?,
            allocations: allocations(&input.allocations)?,
            transfer_reference: text(&input.transfer_reference, "transfer reference", false, 256)?,
            closing_case: optional_choice(input.closing_case, "closing case")?,
            closes_entry_id: None,
        };
        if currency == "EUR" && entry.exchange_rate != Decimal::ONE {
            return Err(Status::invalid_argument(
                "The exchange rate for EUR must be one",
            ));
        }
        if kind != EntryKind::CurrencyRevaluation
            && converted(entry.amount, entry.exchange_rate)? != entry.amount_eur
        {
            return Err(Status::invalid_argument(
                "The EUR amount does not match the original amount and exchange rate",
            ));
        }
        match kind {
            EntryKind::Receipt | EntryKind::TransferIn if entry.amount <= Decimal::ZERO => {
                return Err(Status::invalid_argument(
                    "A receipt must increase the cash or bank balance",
                ));
            }
            EntryKind::Payment | EntryKind::TransferOut if entry.amount >= Decimal::ZERO => {
                return Err(Status::invalid_argument(
                    "A payment must decrease the cash or bank balance",
                ));
            }
            _ => {}
        }
        let allocation_effect = entry
            .allocations
            .iter()
            .try_fold(Decimal::ZERO, |sum, allocation| {
                add(sum, allocation.cash_effect()?)
            })?;
        match kind {
            EntryKind::OpeningTransfer | EntryKind::TransferAdjustment => {
                if entry.cash_account_id.is_some() || !entry.allocations.is_empty()
                    || (kind == EntryKind::OpeningTransfer && booked_on != starts_on)
                    || entry.amount.is_zero() || entry.transfer_reference.is_empty() {
                    return Err(Status::invalid_argument("A transit balance needs a transfer reference and a signed EUR amount, without cash movement or tax allocations; an opening balance must use the opening date"));
                }
            }
            EntryKind::NoncashSettlement => {
                if entry.cash_account_id.is_some() || !entry.amount.is_zero() || !entry.amount_eur.is_zero() {
                    return Err(Status::invalid_argument("A noncash settlement cannot move cash; record any tax effect explicitly in allocations"));
                }
            }
            EntryKind::ClosingAdjustment => {
                if entry.cash_account_id.is_some()
                    || !entry.amount.is_zero()
                    || !entry.amount_eur.is_zero()
                    || entry.allocations.is_empty()
                    || booked_on != ends_on
                    || entry.closing_case.is_none()
                {
                    return Err(Status::invalid_argument(
                        "Closing adjustments need a closing case, tax allocations, the closing date, and no cash movement",
                    ));
                }
            }
            EntryKind::OpeningBalance => {
                if entry.cash_account_id.is_none()
                    || !entry.allocations.is_empty()
                    || booked_on != starts_on
                    || entry.amount.is_zero()
                {
                    return Err(Status::invalid_argument(
                        "An opening balance needs a cash account, the opening date, and no tax allocations",
                    ));
                }
            }
            EntryKind::TransferOut | EntryKind::TransferIn => {
                if entry.cash_account_id.is_none()
                    || entry.transfer_reference.is_empty()
                    || !entry.allocations.is_empty()
                {
                    return Err(Status::invalid_argument(
                        "Internal transfers need a cash account and matching reference, without tax allocations",
                    ));
                }
            }
            EntryKind::CurrencyRevaluation => {
                if currency == "EUR"
                    || entry.cash_account_id.is_none()
                    || !entry.amount.is_zero()
                    || entry.exchange_rate <= Decimal::ZERO
                    || booked_on != ends_on
                    || allocation_effect != entry.amount_eur
                {
                    return Err(Status::invalid_argument(
                        "Currency revaluation needs a foreign cash account, the closing date, and matching tax allocations",
                    ));
                }
            }
            EntryKind::Receipt | EntryKind::Payment => {
                if entry.cash_account_id.is_none()
                    || entry.allocations.is_empty()
                    || allocation_effect != entry.amount_eur
                {
                    return Err(Status::invalid_argument(
                        "Tax allocations must explain the entire cash movement, including amounts outside the tax base",
                    ));
                }
            }
            EntryKind::Unspecified | EntryKind::Reversal => {
                return Err(Status::invalid_argument("Invalid entry kind"));
            }
        }
        if !matches!(kind, EntryKind::ClosingAdjustment | EntryKind::NoncashSettlement) && entry.closing_case.is_some() {
            return Err(Status::invalid_argument(
                "Only closing adjustments and noncash settlements have a closing case",
            ));
        }
        if !matches!(kind, EntryKind::TransferOut | EntryKind::TransferIn | EntryKind::OpeningTransfer | EntryKind::TransferAdjustment)
            && !entry.transfer_reference.is_empty()
        {
            return Err(Status::invalid_argument(
                "Only an internal transfer may have a transfer reference",
            ));
        }
        Ok(entry)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt() -> api::JournalEntry {
        api::JournalEntry {
            period_id: "1".into(),
            booked_on: "2026-06-15".into(),
            document_number: "R-1".into(),
            description: "Invoice payment".into(),
            kind: api::EntryKind::Receipt as i32,
            cash_account_id: "1".into(),
            amount: "123".into(),
            amount_eur: "123".into(),
            exchange_rate: "1".into(),
            allocations: vec![
                api::Allocation {
                    category: api::TaxCategory::ProductsAndServices as i32,
                    amount_eur: "100".into(),
                },
                api::Allocation {
                    category: api::TaxCategory::NonTaxableIncome as i32,
                    amount_eur: "23".into(),
                },
            ],
            ..Default::default()
        }
    }

    fn parse(entry: &api::JournalEntry) -> Result<Entry, Status> {
        Entry::parse(
            entry,
            "EUR",
            "2026-01-01".parse().unwrap(),
            "2026-12-31".parse().unwrap(),
        )
    }

    #[test]
    fn a_receipt_can_separate_taxable_sales_from_vat_without_a_counter_account() {
        let entry = parse(&receipt()).unwrap();
        assert_eq!(entry.allocations[0].amount, Decimal::from(100));
        assert_eq!(entry.amount_eur, Decimal::from(123));
        let mut invalid = receipt();
        invalid.allocations.pop();
        assert!(parse(&invalid).is_err());
    }

    #[test]
    fn transfers_and_opening_balances_do_not_create_taxable_income() {
        let mut input = receipt();
        input.kind = api::EntryKind::TransferIn as i32;
        input.transfer_reference = "BANK-CASH-1".into();
        assert!(parse(&input).is_err());
        input.allocations.clear();
        assert!(parse(&input).is_ok());
        input.kind = api::EntryKind::OpeningBalance as i32;
        input.transfer_reference.clear();
        assert!(parse(&input).is_err());
        input.booked_on = "2026-01-01".into();
        assert!(parse(&input).is_ok());
    }

    #[test]
    fn supplier_refund_reduces_expenses_instead_of_becoming_sales() {
        let mut input = receipt();
        input.amount = "20".into();
        input.amount_eur = "20".into();
        input.allocations = vec![api::Allocation {
            category: api::TaxCategory::Services as i32,
            amount_eur: "-20".into(),
        }];
        assert!(parse(&input).is_ok());
    }

    #[test]
    fn opening_transit_accepts_either_sign_without_inventing_cash_or_tax() {
        let mut input = receipt();
        input.kind = api::EntryKind::OpeningTransfer as i32;
        input.booked_on = "2026-01-01".into();
        input.cash_account_id.clear();
        input.allocations.clear();
        input.transfer_reference = "2025/TRANSFER/1".into();
        assert!(parse(&input).is_ok());
        input.amount = "-123".into(); input.amount_eur = "-123".into();
        assert!(parse(&input).is_ok());
        input.cash_account_id = "1".into();
        assert!(parse(&input).is_err());
        input.cash_account_id.clear(); input.booked_on = "2026-02-01".into();
        assert!(parse(&input).is_err());
        input.kind = api::EntryKind::TransferAdjustment as i32;
        assert!(parse(&input).is_ok());
        input.amount = "123".into(); input.amount_eur = "123".into();
        assert!(parse(&input).is_ok());
        input.amount_eur = "124".into();
        assert!(parse(&input).is_err());
        input.amount_eur = "123".into(); input.exchange_rate = "2".into();
        assert!(parse(&input).is_err());
        input.exchange_rate = "1".into(); input.cash_account_id = "1".into();
        assert!(parse(&input).is_err());
        input.cash_account_id.clear();
        input.allocations = receipt().allocations;
        assert!(parse(&input).is_err());
        input.allocations.clear();
        input.booked_on = "2026-01-01".into(); input.transfer_reference.clear();
        assert!(parse(&input).is_err());
    }

    #[test]
    fn closing_depreciation_changes_expenses_without_moving_cash() {
        let mut input = receipt();
        input.kind = api::EntryKind::ClosingAdjustment as i32;
        input.booked_on = "2026-12-31".into();
        input.cash_account_id.clear();
        input.amount = "0".into();
        input.amount_eur = "0".into();
        input.allocations = vec![api::Allocation {
            category: api::TaxCategory::OtherDeductibleExpense as i32,
            amount_eur: "500".into(),
        }];
        assert!(parse(&input).is_err());
        input.closing_case = api::ClosingCase::Other as i32;
        assert!(parse(&input).is_ok());
        input.booked_on = "2026-06-30".into();
        assert!(parse(&input).is_err());
        let mut receipt = receipt();
        receipt.closing_case = api::ClosingCase::Other as i32;
        assert!(parse(&receipt).is_err());
    }

    #[test]
    fn closing_rate_evidence_can_record_a_zero_exchange_difference() {
        let mut input = receipt();
        input.kind = api::EntryKind::CurrencyRevaluation as i32;
        input.booked_on = "2026-12-31".into();
        input.amount = "0".into();
        input.amount_eur = "0".into();
        input.exchange_rate = "0.9".into();
        input.exchange_rate_evidence = "Closing reference rate".into();
        input.allocations.clear();
        assert!(Entry::parse(&input, "USD", "2026-01-01".parse().unwrap(), "2026-12-31".parse().unwrap()).is_ok());
        assert!(parse(&input).is_err());
    }

    #[test]
    fn boundaries_reject_unknown_choices_duplicate_allocations_and_fractional_cents() {
        let mut input = receipt();
        input.kind = 999;
        assert!(parse(&input).is_err());
        let mut input = receipt();
        input.allocations.push(input.allocations[0].clone());
        assert!(parse(&input).is_err());
        assert!(eur("0.001").is_err());
        assert!(id("9007199254740993", "record").is_ok());
        assert!(id("9223372036854775808", "record").is_err());
        assert!(converted(Decimal::MAX, Decimal::from(2)).is_err());
    }
}

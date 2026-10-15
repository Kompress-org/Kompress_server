//! Policy-neutral single-entry postings, the counterpart of the double-entry
//! `PostingLine` and `PostingPlan`. A line moves one book item or one income
//! or expense category by a signed amount in the profile accounting currency;
//! a posting does not know which business event it records.
//!
//! Single-entry has no full balance identity: books other than money change
//! without income or expense (an issued invoice raises receivables only). What
//! every ordinary posting satisfies is that money moves only with its full
//! classification: the change in cash, bank and money in transit equals the
//! income less expense of its category lines. Opening balances, closing
//! operations, closing-rate valuations and reversals are engine operations,
//! like the technical closing and carry-forward of double-entry; each kind has
//! its own rule here.

use std::collections::BTreeSet;

use common::proto::komp_ac::single_entry_accounting as api;
use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{IsoMoney, require_iso_currency_code};

use super::model;

/// Whether a category counts as income or expense in the result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Flow {
    Income,
    Expense,
}

impl Flow {
    pub(super) fn from_api(kind: api::CategoryKind) -> Result<Self, Status> {
        match kind {
            api::CategoryKind::Income => Ok(Self::Income),
            api::CategoryKind::Expense => Ok(Self::Expense),
            api::CategoryKind::Unspecified => {
                Err(Status::invalid_argument("Select income or expense"))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Target {
    /// A cash desk or bank account.
    Cash(i64),
    /// Money in transit between accounts, identified by its transfer reference.
    Transit(String),
    Obligation(i64),
    Register(i64),
    /// An income or expense category; a positive amount increases it.
    Category(i64, Flow),
}

impl Target {
    /// Cash, bank and money in transit: the books whose change must be classified.
    fn is_money(&self) -> bool {
        matches!(self, Self::Cash(_) | Self::Transit(_))
    }
}

/// The currency amount of a foreign book item beside its accounting value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Foreign {
    pub currency: String,
    pub amount: IsoMoney,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Line {
    target: Target,
    amount_accounting: IsoMoney,
    foreign: Option<Foreign>,
    quantity: Option<Decimal>,
}

fn precise(amount: Decimal, currency: &str) -> Result<(), Status> {
    let unit = require_iso_currency_code(currency).map_err(Status::invalid_argument)?;
    if amount.normalize().scale() > unit.exponent {
        return Err(Status::invalid_argument(
            "Amount exceeds the currency's precision",
        ));
    }
    Ok(())
}

impl Line {
    /// A line valued in `accounting`, the profile accounting currency.
    pub(super) fn new(
        target: Target,
        amount_accounting: Decimal,
        accounting: &str,
    ) -> Result<Self, Status> {
        precise(amount_accounting, accounting)?;
        match &target {
            Target::Transit(reference) if reference.trim().is_empty() => {
                return Err(Status::invalid_argument(
                    "Money in transit needs a transfer reference",
                ));
            }
            _ => {}
        }
        Ok(Self {
            target,
            amount_accounting: model::money(amount_accounting, accounting)?,
            foreign: None,
            quantity: None,
        })
    }

    /// The amount in the item's own currency. A revaluation changes the
    /// accounting value with a zero currency amount.
    pub(super) fn with_foreign(mut self, currency: &str, amount: Decimal) -> Result<Self, Status> {
        if !matches!(self.target, Target::Cash(_) | Target::Obligation(_))
            || currency == self.accounting_currency()
        {
            return Err(Status::invalid_argument(
                "Only a foreign cash account or obligation has a currency amount",
            ));
        }
        precise(amount, currency)?;
        self.foreign = Some(Foreign {
            currency: currency.into(),
            amount: model::money(amount, currency)?,
        });
        Ok(self)
    }

    pub(super) fn with_quantity(mut self, quantity: Decimal) -> Result<Self, Status> {
        if !matches!(self.target, Target::Register(_)) {
            return Err(Status::invalid_argument(
                "Only a register item has a quantity",
            ));
        }
        self.quantity = Some(quantity);
        Ok(self)
    }

    pub(super) fn target(&self) -> &Target {
        &self.target
    }

    pub(super) fn amount_accounting(&self) -> Decimal {
        *self.amount_accounting.amount()
    }

    pub(super) fn accounting_currency(&self) -> &'static str {
        self.amount_accounting.currency().iso_alpha_code
    }

    pub(super) fn foreign(&self) -> Option<&Foreign> {
        self.foreign.as_ref()
    }

    pub(super) fn quantity(&self) -> Option<Decimal> {
        self.quantity
    }

    /// The same line with every amount and quantity of the opposite sign.
    pub(super) fn negated(&self) -> Self {
        Self {
            target: self.target.clone(),
            amount_accounting: self.amount_accounting.negated(),
            foreign: self.foreign.as_ref().map(|foreign| Foreign {
                currency: foreign.currency.clone(),
                amount: foreign.amount.negated(),
            }),
            quantity: self.quantity.map(|quantity| -quantity),
        }
    }

    pub(super) fn moves_nothing(&self) -> bool {
        self.amount_accounting.is_zero()
            && self
                .foreign
                .as_ref()
                .is_none_or(|foreign| foreign.amount.is_zero())
            && self.quantity.is_none_or(|quantity| quantity.is_zero())
    }
}

#[derive(Clone, Debug)]
pub(super) struct Plan {
    lines: Vec<Line>,
}

impl Plan {
    pub(super) fn new(lines: Vec<Line>) -> Self {
        Self { lines }
    }

    pub(super) fn validate(self, kind: Kind) -> Result<Posting, Status> {
        if self.lines.is_empty() {
            return Err(Status::invalid_argument(
                "A posting must contain at least one line",
            ));
        }
        // A zero line is meaningful next to one that moves value, so zero is
        // only rejected when the whole posting moves nothing. A closing-rate
        // valuation with no difference is still evidence of the valuation.
        if matches!(kind, Kind::Ordinary | Kind::Opening | Kind::Closing)
            && self.lines.iter().all(Line::moves_nothing)
        {
            return Err(Status::invalid_argument(
                "A posting must move a nonzero amount or quantity",
            ));
        }
        let accounting = self.lines[0].accounting_currency();
        if self
            .lines
            .iter()
            .any(|line| line.accounting_currency() != accounting)
        {
            return Err(Status::invalid_argument(
                "Every line of a posting is valued in the profile accounting currency",
            ));
        }
        let mut categories = BTreeSet::new();
        let mut money = model::money(Decimal::ZERO, accounting)?;
        let mut result = money;
        for line in &self.lines {
            if let Target::Category(id, flow) = line.target {
                if !categories.insert(id) {
                    return Err(Status::invalid_argument(
                        "A category may appear only once per posting",
                    ));
                }
                let effect = match flow {
                    Flow::Income => line.amount_accounting,
                    Flow::Expense => line.amount_accounting.negated(),
                };
                result = result.add(effect).map_err(Status::out_of_range)?;
            } else if line.target.is_money() {
                money = money
                    .add(line.amount_accounting)
                    .map_err(Status::out_of_range)?;
            }
        }
        let items = || {
            self.lines
                .iter()
                .filter(|line| !matches!(line.target, Target::Category(..)))
        };
        match kind {
            Kind::Ordinary => {}
            Kind::Opening => {
                if !categories.is_empty() {
                    return Err(Status::invalid_argument(
                        "An opening balance carries no income or expense",
                    ));
                }
            }
            Kind::Closing => {
                if items().any(|line| line.target.is_money()) {
                    return Err(Status::invalid_argument(
                        "A closing operation does not move cash, bank or money in transit",
                    ));
                }
            }
            Kind::Revaluation => {
                let mut items = items();
                let valid = match (items.next(), items.next()) {
                    (Some(line), None) => {
                        matches!(line.target, Target::Cash(_) | Target::Obligation(_))
                            && line
                                .foreign
                                .as_ref()
                                .is_some_and(|foreign| foreign.amount.is_zero())
                    }
                    _ => false,
                };
                if !valid {
                    return Err(Status::invalid_argument(
                        "A closing-rate valuation changes the accounting value of one foreign cash account or obligation",
                    ));
                }
            }
            // A reversal repeats a valid posting with the opposite sign.
            Kind::Reversal => {
                return Ok(Posting { lines: self.lines });
            }
        }
        if matches!(kind, Kind::Ordinary | Kind::Revaluation)
            && !money.eq(&result).map_err(Status::out_of_range)?
        {
            return Err(Status::invalid_argument(
                "The change in cash, bank and money in transit must equal the income less expense of the categories",
            ));
        }
        Ok(Posting { lines: self.lines })
    }
}

/// The engine operation a posting is, the counterpart of `api::PostingKind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Ordinary,
    /// The opening state of a book item in the initial period.
    Opening,
    /// A change of books or categories on the closing date, without money.
    Closing,
    /// The accounting value of a foreign item at the closing rate.
    Revaluation,
    Reversal,
}

impl Kind {
    pub(super) fn from_api(kind: api::PostingKind) -> Result<Self, Status> {
        Ok(match kind {
            api::PostingKind::Ordinary => Self::Ordinary,
            api::PostingKind::Opening => Self::Opening,
            api::PostingKind::Closing => Self::Closing,
            api::PostingKind::Revaluation => Self::Revaluation,
            api::PostingKind::Reversal => Self::Reversal,
            api::PostingKind::Unspecified => {
                return Err(Status::invalid_argument("Select a posting kind"));
            }
        })
    }

    pub(super) fn to_api(self) -> api::PostingKind {
        match self {
            Self::Ordinary => api::PostingKind::Ordinary,
            Self::Opening => api::PostingKind::Opening,
            Self::Closing => api::PostingKind::Closing,
            Self::Revaluation => api::PostingKind::Revaluation,
            Self::Reversal => api::PostingKind::Reversal,
        }
    }

    pub(super) fn storage(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::Opening => "opening",
            Self::Closing => "closing",
            Self::Revaluation => "revaluation",
            Self::Reversal => "reversal",
        }
    }

    pub(super) fn from_storage(value: &str) -> Result<Self, Status> {
        Ok(match value {
            "ordinary" => Self::Ordinary,
            "opening" => Self::Opening,
            "closing" => Self::Closing,
            "revaluation" => Self::Revaluation,
            "reversal" => Self::Reversal,
            _ => {
                return Err(Status::data_loss(
                    "Invalid stored single-entry posting kind",
                ));
            }
        })
    }
}

#[derive(Clone, Debug)]
pub(super) struct Posting {
    lines: Vec<Line>,
}

impl Posting {
    pub(super) fn lines(&self) -> &[Line] {
        &self.lines
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// Category ids of the tests.
    #[derive(Clone, Copy)]
    enum T {
        GoodsSales = 1,
        ProductsAndServices = 2,
        OtherTaxableIncome = 3,
        StockPurchases = 4,
        Services = 5,
        OtherDeductibleExpense = 9,
    }

    fn line(target: Target, amount: Decimal) -> Line {
        Line::new(target, amount, "EUR").unwrap()
    }

    fn category(category: T, amount: Decimal) -> Line {
        let flow = match category {
            T::GoodsSales | T::ProductsAndServices | T::OtherTaxableIncome => Flow::Income,
            T::StockPurchases | T::Services | T::OtherDeductibleExpense => Flow::Expense,
        };
        line(Target::Category(category as i64, flow), amount)
    }

    fn post(lines: Vec<Line>) -> Result<Posting, Status> {
        Plan::new(lines).validate(Kind::Ordinary)
    }

    fn post_as(kind: Kind, lines: Vec<Line>) -> Result<Posting, Status> {
        Plan::new(lines).validate(kind)
    }

    #[test]
    fn a_receipt_settles_the_invoice_and_classifies_the_money() {
        let posting = post(vec![
            line(Target::Cash(1), dec!(1200)),
            line(Target::Obligation(7), dec!(-1200)),
            category(T::ProductsAndServices, dec!(1200)),
        ])
        .unwrap();
        assert_eq!(posting.lines().len(), 3);
        assert!(
            post(vec![
                line(Target::Cash(1), dec!(1200)),
                category(T::ProductsAndServices, dec!(1000))
            ])
            .is_err()
        );
    }

    #[test]
    fn a_payment_increases_an_expense() {
        assert!(
            post(vec![
                line(Target::Cash(1), dec!(-500)),
                category(T::Services, dec!(500))
            ])
            .is_ok()
        );
        assert!(
            post(vec![
                line(Target::Cash(1), dec!(-500)),
                category(T::Services, dec!(-500))
            ])
            .is_err()
        );
    }

    #[test]
    fn transfers_move_money_without_income_or_expense() {
        assert!(
            post(vec![
                line(Target::Cash(1), dec!(-100)),
                line(Target::Cash(2), dec!(100))
            ])
            .is_ok()
        );
        assert!(
            post(vec![
                line(Target::Cash(1), dec!(-100)),
                line(Target::Transit("T-1".into()), dec!(100))
            ])
            .is_ok()
        );
        assert!(post(vec![line(Target::Cash(1), dec!(-100))]).is_err());
        assert!(Line::new(Target::Transit(" ".into()), dec!(100), "EUR").is_err());
    }

    #[test]
    fn invoices_and_offsets_change_books_without_money() {
        assert!(post(vec![line(Target::Obligation(7), dec!(1200))]).is_ok());
        assert!(
            post(vec![
                line(Target::Obligation(7), dec!(-100)),
                line(Target::Obligation(8), dec!(-100))
            ])
            .is_ok()
        );
    }

    #[test]
    fn a_purchase_of_stock_moves_money_register_and_expense_together() {
        let stock = line(Target::Register(4), dec!(300))
            .with_quantity(dec!(10))
            .unwrap();
        assert!(
            post(vec![
                line(Target::Cash(1), dec!(-300)),
                stock,
                category(T::StockPurchases, dec!(300))
            ])
            .is_ok()
        );
    }

    #[test]
    fn a_settlement_exchange_difference_stays_in_the_classified_money() {
        let bank = line(Target::Cash(3), dec!(1210))
            .with_foreign("USD", dec!(1300))
            .unwrap();
        let invoice = line(Target::Obligation(7), dec!(-1200))
            .with_foreign("USD", dec!(-1300))
            .unwrap();
        assert!(
            post(vec![
                bank,
                invoice,
                category(T::ProductsAndServices, dec!(1210))
            ])
            .is_ok()
        );
    }

    #[test]
    fn a_revaluation_changes_accounting_value_without_currency_amount() {
        let bank = || {
            line(Target::Cash(3), dec!(20))
                .with_foreign("USD", Decimal::ZERO)
                .unwrap()
        };
        assert!(
            post_as(
                Kind::Revaluation,
                vec![bank(), category(T::OtherTaxableIncome, dec!(20))]
            )
            .is_ok()
        );
        assert!(post_as(Kind::Revaluation, vec![bank()]).is_err());
        let debt = line(Target::Obligation(7), dec!(-15))
            .with_foreign("USD", Decimal::ZERO)
            .unwrap();
        assert!(post_as(Kind::Revaluation, vec![debt]).is_ok());
        let unchanged = line(Target::Cash(3), Decimal::ZERO)
            .with_foreign("USD", Decimal::ZERO)
            .unwrap();
        assert!(post_as(Kind::Revaluation, vec![unchanged]).is_ok());
        let moved = line(Target::Cash(3), dec!(20))
            .with_foreign("USD", dec!(1))
            .unwrap();
        assert!(
            post_as(
                Kind::Revaluation,
                vec![moved, category(T::OtherTaxableIncome, dec!(20))]
            )
            .is_err()
        );
        assert!(post_as(Kind::Revaluation, vec![line(Target::Register(4), dec!(20))]).is_err());
    }

    #[test]
    fn closing_operations_and_opening_balances_are_not_ordinary_postings() {
        let depreciation = || {
            vec![
                line(Target::Register(4), dec!(-1000)),
                category(T::OtherDeductibleExpense, dec!(1200)),
            ]
        };
        assert!(post(depreciation()).is_err());
        assert!(post_as(Kind::Closing, depreciation()).is_ok());
        assert!(
            post_as(
                Kind::Closing,
                vec![
                    line(Target::Cash(1), dec!(-5)),
                    category(T::Services, dec!(5))
                ]
            )
            .is_err()
        );
        let opening = || {
            vec![
                line(Target::Cash(1), dec!(1000)),
                line(Target::Obligation(7), dec!(300)),
            ]
        };
        assert!(post(opening()).is_err());
        assert!(post_as(Kind::Opening, opening()).is_ok());
        assert!(
            post_as(
                Kind::Opening,
                vec![
                    line(Target::Cash(1), dec!(1000)),
                    category(T::GoodsSales, dec!(1000))
                ]
            )
            .is_err()
        );
    }

    #[test]
    fn a_reversal_is_the_opposite_of_a_valid_posting() {
        let original = vec![line(Target::Cash(1), dec!(1000))];
        let reversal: Vec<_> = original.iter().map(Line::negated).collect();
        assert_eq!(reversal[0].amount_accounting(), dec!(-1000));
        assert!(post_as(Kind::Reversal, reversal).is_ok());
        let stock = line(Target::Register(4), dec!(300))
            .with_quantity(dec!(10))
            .unwrap()
            .negated();
        assert_eq!(stock.quantity(), Some(dec!(-10)));
    }

    #[test]
    fn native_money_reversals_preserve_both_currency_values() {
        let original = line(Target::Cash(1), dec!(85))
            .with_foreign("USD", dec!(100))
            .unwrap();
        let reversed = original.negated();
        assert_eq!(reversed.amount_accounting(), dec!(-85));
        let foreign = reversed.foreign().unwrap();
        assert_eq!(foreign.currency, "USD");
        assert_eq!(foreign.amount.currency().iso_alpha_code, "USD");
        assert_eq!(*foreign.amount.amount(), dec!(-100));
        assert_eq!(reversed.negated(), original);
    }

    #[test]
    fn native_money_rejects_overflow_while_balancing_postings() {
        let error = post(vec![
            line(Target::Cash(1), Decimal::MAX),
            line(Target::Cash(2), Decimal::ONE),
        ])
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::OutOfRange);
    }

    #[test]
    fn stored_kinds_round_trip() {
        for kind in [
            Kind::Ordinary,
            Kind::Opening,
            Kind::Closing,
            Kind::Revaluation,
            Kind::Reversal,
        ] {
            assert_eq!(Kind::from_storage(kind.storage()).unwrap(), kind);
            assert_eq!(Kind::from_api(kind.to_api()).unwrap(), kind);
        }
        assert!(Kind::from_api(api::PostingKind::Unspecified).is_err());
    }

    #[test]
    fn lines_reject_foreign_parts_they_cannot_have() {
        assert!(
            category(T::Services, dec!(1))
                .with_foreign("USD", dec!(1))
                .is_err()
        );
        assert!(
            line(Target::Cash(1), dec!(1))
                .with_foreign("EUR", dec!(1))
                .is_err()
        );
        assert!(
            line(Target::Cash(1), dec!(1))
                .with_quantity(dec!(1))
                .is_err()
        );
        assert!(
            line(Target::Cash(1), dec!(1))
                .with_foreign("USD", dec!(0.001))
                .is_err()
        );
        assert!(Line::new(Target::Cash(1), dec!(0.001), "EUR").is_err());
        assert!(Line::new(Target::Cash(1), dec!(0.5), "JPY").is_err());
        assert!(Flow::from_api(api::CategoryKind::Unspecified).is_err());
    }

    #[test]
    fn a_posting_must_move_something_and_name_each_category_once() {
        assert!(post(Vec::new()).is_err());
        assert!(post(vec![line(Target::Cash(1), Decimal::ZERO)]).is_err());
        assert!(
            post(vec![
                line(Target::Cash(1), dec!(2)),
                category(T::Services, dec!(-1)),
                category(T::Services, dec!(-1))
            ])
            .is_err()
        );
    }

    #[test]
    fn postings_follow_the_profile_accounting_currency() {
        let czk = |target, amount| Line::new(target, amount, "CZK").unwrap();
        assert!(
            post(vec![
                czk(Target::Cash(1), dec!(-100)),
                czk(Target::Cash(2), dec!(100))
            ])
            .is_ok()
        );
        assert!(
            czk(Target::Cash(1), dec!(1))
                .with_foreign("CZK", dec!(1))
                .is_err()
        );
        assert!(
            czk(Target::Cash(1), dec!(25))
                .with_foreign("EUR", dec!(1))
                .is_ok()
        );
        let mixed = post(vec![
            czk(Target::Cash(1), dec!(-100)),
            line(Target::Cash(2), dec!(100)),
        ])
        .unwrap_err();
        assert_eq!(mixed.code(), tonic::Code::InvalidArgument);
    }
}

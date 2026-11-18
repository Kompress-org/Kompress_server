//! Policy-neutral double-entry values and calculations.

use ledger_core::posting::{self as ledger, PostingError};
use rust_decimal::Decimal;
#[cfg(test)]
use rusty_money::iso;

use super::AccountNumber;
#[cfg(test)]
use crate::column_types::money::money_from_strings;
use crate::column_types::money::IsoMoney;

const MAX_LINE_DESCRIPTION_LENGTH: usize = 1_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccountSide {
    Debit,
    Credit,
}

impl AccountSide {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Debit => "debit",
            Self::Credit => "credit",
        }
    }

    pub(crate) fn ledger(self) -> ledger_core::Side {
        match self {
            Self::Debit => ledger_core::Side::Debit,
            Self::Credit => ledger_core::Side::Credit,
        }
    }
}

impl std::str::FromStr for AccountSide {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "debit" => Ok(Self::Debit),
            "credit" => Ok(Self::Credit),
            _ => Err(crate::i18n::text_args(
                "server-extra-8b87f14f2bac",
                &[("v0", format!("{}", value))],
            )),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostingLine {
    account: AccountNumber,
    side: AccountSide,
    line: ledger_core::Line,
    description: String,
}

impl PostingLine {
    pub fn debit(
        account: AccountNumber,
        money: IsoMoney,
        description: String,
    ) -> Result<Self, String> {
        Self::new(account, AccountSide::Debit, money, description)
    }

    pub fn credit(
        account: AccountNumber,
        money: IsoMoney,
        description: String,
    ) -> Result<Self, String> {
        Self::new(account, AccountSide::Credit, money, description)
    }

    fn new(
        account: AccountNumber,
        side: AccountSide,
        money: IsoMoney,
        description: String,
    ) -> Result<Self, String> {
        if description.chars().count() > MAX_LINE_DESCRIPTION_LENGTH {
            return Err(crate::i18n::text_args(
                "server-extra-24235aa16e8f",
                &[("v0", format!("{}", MAX_LINE_DESCRIPTION_LENGTH))],
            ));
        }
        // A line carries a side plus a signed amount. A negative amount is a
        // contra movement on its own side, not a movement on the opposite side,
        // so it stays on the side the caller chose. Zero is allowed here because
        // a single line is not the unit that has to move value; the posting it
        // belongs to is, and `PostingPlan::validate` enforces that.
        let Some(line) = ledger_core::Line::new(side.ledger(), money.into()) else {
            return Err(crate::i18n::text_args(
                "server-extra-7cfb6515c258",
                &[
                    ("v0", format!("{}", money.currency().exponent)),
                    ("v1", format!("{}", money.currency().iso_alpha_code)),
                ],
            ));
        };

        Ok(Self {
            account,
            side,
            line,
            description,
        })
    }

    pub fn account(&self) -> &AccountNumber {
        &self.account
    }

    pub fn side(&self) -> AccountSide {
        self.side
    }

    pub fn amount(&self) -> Decimal {
        *self.money().amount()
    }

    pub fn money(&self) -> IsoMoney {
        self.line.money().iso()
    }

    pub fn currency_code(&self) -> &'static str {
        self.money().currency().iso_alpha_code
    }

    pub fn description(&self) -> &str {
        &self.description
    }
}

#[derive(Clone, Debug)]
pub struct PostingPlan {
    lines: Vec<PostingLine>,
}

impl PostingPlan {
    pub fn new(lines: Vec<PostingLine>) -> Self {
        Self { lines }
    }

    pub fn validate(self) -> Result<ValidatedPosting, tonic::Status> {
        // A zero line is meaningful next to a line that moves value, so zero is
        // only rejected when the whole posting moves nothing.
        let lines = self.lines.iter().map(|line| line.line).collect::<Vec<_>>();
        let totals = ledger::validate(&lines).map_err(|error| match error {
            PostingError::Empty => {
                tonic::Status::invalid_argument("A posting must contain at least one journal line")
            }
            PostingError::NothingMoves => {
                tonic::Status::invalid_argument("A posting must move a nonzero amount")
            }
            PostingError::CurrencyMismatch { index } => crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-d94aced0d6cc",
                &[
                    ("v0", format!("{}", self.lines[0].currency_code())),
                    ("v1", format!("{}", self.lines[index].currency_code())),
                ],
            ),
            PostingError::Money(error) => crate::error::money(error),
        })?;

        Ok(ValidatedPosting {
            lines: self.lines,
            totals,
        })
    }
}

#[derive(Clone, Debug)]
pub struct ValidatedPosting {
    lines: Vec<PostingLine>,
    totals: ledger_core::Totals,
}

impl ValidatedPosting {
    pub fn lines(&self) -> &[PostingLine] {
        &self.lines
    }

    pub fn currency(&self) -> &str {
        self.total_debit().currency().iso_alpha_code
    }

    pub fn total_debit(&self) -> IsoMoney {
        self.totals.debit.iso()
    }

    pub fn total_credit(&self) -> IsoMoney {
        self.totals.credit.iso()
    }

    pub fn balance(&self) -> Result<IsoMoney, rusty_money::MoneyError> {
        ledger::balance(&self.totals).map(ledger_core::Money::iso)
    }

    pub fn is_balanced(&self) -> bool {
        ledger::is_balanced(&self.totals)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_side_parses_only_canonical_stored_values() {
        for side in [AccountSide::Debit, AccountSide::Credit] {
            assert_eq!(side.as_str().parse::<AccountSide>().unwrap(), side);
        }
        for value in ["", "Debit", "CREDIT", " debit", "credit ", "unknown"] {
            assert!(value.parse::<AccountSide>().is_err());
        }
    }

    fn eur(amount: &str) -> IsoMoney {
        money_from_strings("EUR", amount).expect("test money must be valid")
    }

    fn account(segment: &str) -> AccountNumber {
        AccountNumber::parse(segment).expect("test account must be valid")
    }

    #[test]
    fn balanced_multi_line_posting_is_accepted() {
        let posting = PostingPlan::new(vec![
            PostingLine::debit(account("311"), eur("120"), String::new()).unwrap(),
            PostingLine::credit(account("604"), eur("100"), String::new()).unwrap(),
            PostingLine::credit(account("343"), eur("20"), String::new()).unwrap(),
        ])
        .validate()
        .expect("balanced posting should validate");

        assert_eq!(*posting.total_debit().amount(), Decimal::from(120));
        assert_eq!(*posting.total_credit().amount(), Decimal::from(120));
        assert_eq!(posting.currency(), "EUR");
    }

    #[test]
    fn unbalanced_posting_is_accepted_and_reports_the_difference() {
        let posting = PostingPlan::new(vec![
            PostingLine::debit(account("311"), eur("120"), String::new()).unwrap(),
            PostingLine::credit(account("604"), eur("100"), String::new()).unwrap(),
        ])
        .validate()
        .expect("an informational journal may be unbalanced");

        assert_eq!(*posting.balance().unwrap().amount(), Decimal::from(-20));
    }

    #[test]
    fn a_single_journal_line_is_accepted() {
        let posting = PostingPlan::new(vec![
            PostingLine::debit(account("311"), eur("50"), String::new()).unwrap(),
        ])
        .validate()
        .expect("one line may contribute to an open journal");

        assert_eq!(*posting.total_debit().amount(), Decimal::from(50));
        assert_eq!(*posting.total_credit().amount(), Decimal::ZERO);
        assert_eq!(*posting.balance().unwrap().amount(), Decimal::from(-50));
    }

    #[test]
    fn a_zero_line_is_accepted_beside_a_line_that_moves_value() {
        let posting = PostingPlan::new(vec![
            PostingLine::debit(account("311"), eur("120"), String::new()).unwrap(),
            PostingLine::credit(account("604"), eur("0"), String::new()).unwrap(),
            PostingLine::credit(account("343"), eur("120"), String::new()).unwrap(),
        ])
        .validate()
        .expect("a zero line is meaningful next to lines that move value");

        assert_eq!(posting.lines().len(), 3);
        assert_eq!(posting.lines()[1].amount(), Decimal::ZERO);
        assert_eq!(*posting.total_debit().amount(), Decimal::from(120));
        assert_eq!(*posting.total_credit().amount(), Decimal::from(120));
        assert_eq!(*posting.balance().unwrap().amount(), Decimal::ZERO);
    }

    #[test]
    fn a_posting_that_moves_nothing_is_rejected() {
        let error = PostingPlan::new(vec![
            PostingLine::debit(account("311"), eur("0"), String::new()).unwrap(),
            PostingLine::credit(account("604"), eur("0"), String::new()).unwrap(),
        ])
        .validate()
        .expect_err("an all-zero posting must fail");

        assert_eq!(error.message(), "A posting must move a nonzero amount");

        let single = PostingPlan::new(vec![
            PostingLine::debit(account("311"), eur("0"), String::new()).unwrap(),
        ])
        .validate()
        .expect_err("a lone zero line must fail");

        assert_eq!(single.message(), "A posting must move a nonzero amount");
    }

    #[test]
    fn negative_line_keeps_its_side_and_amount() {
        let debit = PostingLine::debit(account("311"), eur("-25.50"), String::new())
            .expect("a negative debit is a contra debit");
        assert_eq!(debit.side(), AccountSide::Debit);
        assert_eq!(debit.amount(), Decimal::new(-2550, 2));

        let credit = PostingLine::credit(account("604"), eur("-25.50"), String::new())
            .expect("a negative credit is a contra credit");
        assert_eq!(credit.side(), AccountSide::Credit);
        assert_eq!(credit.amount(), Decimal::new(-2550, 2));
    }

    #[test]
    fn negative_lines_reduce_their_own_side_total() {
        let posting = PostingPlan::new(vec![
            PostingLine::debit(account("311"), eur("120"), String::new()).unwrap(),
            PostingLine::debit(account("311"), eur("-20"), String::new()).unwrap(),
            PostingLine::credit(account("604"), eur("100"), String::new()).unwrap(),
        ])
        .validate()
        .expect("a contra debit balances against a smaller credit");

        assert_eq!(*posting.total_debit().amount(), Decimal::from(100));
        assert_eq!(*posting.total_credit().amount(), Decimal::from(100));
        assert_eq!(*posting.balance().unwrap().amount(), Decimal::ZERO);
    }

    #[test]
    fn a_negative_debit_equals_the_matching_positive_credit() {
        let contra_debit = PostingPlan::new(vec![
            PostingLine::debit(account("311"), eur("-40"), String::new()).unwrap(),
        ])
        .validate()
        .unwrap();
        let credit = PostingPlan::new(vec![
            PostingLine::credit(account("311"), eur("40"), String::new()).unwrap(),
        ])
        .validate()
        .unwrap();

        assert_eq!(
            *contra_debit.balance().unwrap().amount(),
            *credit.balance().unwrap().amount()
        );
        assert_eq!(*contra_debit.balance().unwrap().amount(), Decimal::from(40));
    }

    #[test]
    fn a_wholly_negative_posting_still_validates() {
        let posting = PostingPlan::new(vec![
            PostingLine::debit(account("311"), eur("-120"), String::new()).unwrap(),
            PostingLine::credit(account("604"), eur("-120"), String::new()).unwrap(),
        ])
        .validate()
        .expect("a full reversal of a balanced posting is balanced");

        assert_eq!(*posting.total_debit().amount(), Decimal::from(-120));
        assert_eq!(*posting.total_credit().amount(), Decimal::from(-120));
        assert_eq!(*posting.balance().unwrap().amount(), Decimal::ZERO);
    }

    #[test]
    fn negative_amounts_still_obey_currency_precision() {
        assert!(PostingLine::debit(account("311"), eur("-10.001"), String::new()).is_err());
        assert!(PostingLine::debit(account("311"), eur("-10.00"), String::new()).is_ok());
    }

    #[test]
    fn posting_amount_must_already_match_currency_precision() {
        assert!(PostingLine::debit(account("311"), eur("10.001"), String::new()).is_err());
        assert!(PostingLine::debit(account("311"), eur("10.000"), String::new()).is_ok());

        let jpy = IsoMoney::from_decimal(Decimal::new(101, 1), iso::JPY);
        assert!(PostingLine::debit(account("311"), jpy, String::new()).is_err());

        let kwd = IsoMoney::from_decimal(Decimal::new(10_001, 3), iso::KWD);
        assert!(PostingLine::debit(account("311"), kwd, String::new()).is_ok());
    }
    #[test]
    fn journal_totals_follow_native_decimal_precision() {
        let posting = PostingPlan::new(vec![
            PostingLine::debit(
                account("311"),
                eur("792281625142643375935439503.35"),
                String::new(),
            )
            .unwrap(),
            PostingLine::debit(account("311"), eur("0.01"), String::new()).unwrap(),
            PostingLine::credit(
                account("604"),
                eur("792281625142643375935439503.4"),
                String::new(),
            )
            .unwrap(),
        ]);
        assert!(posting.validate().unwrap().balance().unwrap().is_zero());
    }
}

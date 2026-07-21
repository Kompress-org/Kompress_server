use rust_decimal::Decimal;
use rusty_money::Round;
#[cfg(test)]
use rusty_money::iso;
use steel::rvals::Custom;

use crate::shared::money::{IsoMoney, add_money, subtract_money};
#[cfg(test)]
use crate::shared::money::money_from_strings;

const MAX_ACCOUNT_CODE_LENGTH: usize = 128;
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
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostingLine {
    account_code: String,
    side: AccountSide,
    money: IsoMoney,
    description: String,
}

impl Custom for PostingLine {}

impl PostingLine {
    pub fn debit(
        account_code: String,
        money: IsoMoney,
        description: String,
    ) -> Result<Self, String> {
        Self::new(account_code, AccountSide::Debit, money, description)
    }

    pub fn credit(
        account_code: String,
        money: IsoMoney,
        description: String,
    ) -> Result<Self, String> {
        Self::new(account_code, AccountSide::Credit, money, description)
    }

    fn new(
        account_code: String,
        side: AccountSide,
        money: IsoMoney,
        description: String,
    ) -> Result<Self, String> {
        let account_code = account_code.trim().to_string();
        if account_code.is_empty() {
            return Err("Posting account code cannot be empty".to_string());
        }
        if account_code.chars().count() > MAX_ACCOUNT_CODE_LENGTH {
            return Err(format!(
                "Posting account code cannot exceed {} characters",
                MAX_ACCOUNT_CODE_LENGTH
            ));
        }
        if description.chars().count() > MAX_LINE_DESCRIPTION_LENGTH {
            return Err(format!(
                "Posting line description cannot exceed {} characters",
                MAX_LINE_DESCRIPTION_LENGTH
            ));
        }
        if *money.amount() <= Decimal::ZERO {
            return Err("Posting amount must be greater than zero".to_string());
        }
        if money.round(money.currency().exponent, Round::HalfUp) != money {
            return Err(format!(
                "Posting amount cannot contain more than {} decimal places for {}",
                money.currency().exponent,
                money.currency().iso_alpha_code
            ));
        }

        Ok(Self {
            account_code,
            side,
            money,
            description,
        })
    }

    pub fn account_code(&self) -> &str {
        &self.account_code
    }

    pub fn side(&self) -> AccountSide {
        self.side
    }

    pub fn amount(&self) -> Decimal {
        *self.money.amount()
    }

    pub fn money(&self) -> IsoMoney {
        self.money
    }

    pub fn currency_code(&self) -> &'static str {
        self.money.currency().iso_alpha_code
    }

    pub fn description(&self) -> &str {
        &self.description
    }
}

#[derive(Clone, Debug)]
pub struct PostingPlan {
    lines: Vec<PostingLine>,
}

impl Custom for PostingPlan {}

impl PostingPlan {
    pub fn new(lines: Vec<PostingLine>) -> Self {
        Self { lines }
    }

    pub fn validate(self) -> Result<ValidatedPosting, String> {
        if self.lines.is_empty() {
            return Err("A posting must contain at least one journal line".to_string());
        }

        let currency = self.lines[0].money().currency();
        let mut total_debit = IsoMoney::from_decimal(Decimal::ZERO, currency);
        let mut total_credit = IsoMoney::from_decimal(Decimal::ZERO, currency);

        for line in &self.lines {
            if line.money().currency() != currency {
                return Err(format!(
                    "All posting lines must use {}; found {}",
                    currency.iso_alpha_code,
                    line.currency_code()
                ));
            }

            match line.side() {
                AccountSide::Debit => {
                    total_debit = add_money(total_debit, line.money())?;
                }
                AccountSide::Credit => {
                    total_credit = add_money(total_credit, line.money())?;
                }
            }
        }

        Ok(ValidatedPosting {
            lines: self.lines,
            total_debit,
            total_credit,
        })
    }
}

#[derive(Clone, Debug)]
pub struct ValidatedPosting {
    lines: Vec<PostingLine>,
    total_debit: IsoMoney,
    total_credit: IsoMoney,
}

impl ValidatedPosting {
    pub fn lines(&self) -> &[PostingLine] {
        &self.lines
    }

    pub fn currency(&self) -> &str {
        self.total_debit.currency().iso_alpha_code
    }

    pub fn total_debit(&self) -> IsoMoney {
        self.total_debit
    }

    pub fn total_credit(&self) -> IsoMoney {
        self.total_credit
    }

    pub fn balance(&self) -> Result<IsoMoney, String> {
        subtract_money(self.total_credit, self.total_debit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn eur(amount: &str) -> IsoMoney {
        money_from_strings("EUR".to_string(), amount.to_string())
            .expect("test money must be valid")
    }

    #[test]
    fn balanced_multi_line_posting_is_accepted() {
        let posting = PostingPlan::new(vec![
            PostingLine::debit("311".to_string(), eur("120"), String::new()).unwrap(),
            PostingLine::credit("604".to_string(), eur("100"), String::new()).unwrap(),
            PostingLine::credit("343".to_string(), eur("20"), String::new()).unwrap(),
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
            PostingLine::debit("311".to_string(), eur("120"), String::new()).unwrap(),
            PostingLine::credit("604".to_string(), eur("100"), String::new()).unwrap(),
        ])
        .validate()
        .expect("an informational journal may be unbalanced");

        assert_eq!(*posting.balance().unwrap().amount(), Decimal::from(-20));
    }

    #[test]
    fn a_single_journal_line_is_accepted() {
        let posting = PostingPlan::new(vec![
            PostingLine::debit("311".to_string(), eur("50"), String::new()).unwrap(),
        ])
        .validate()
        .expect("one line may contribute to an open journal");

        assert_eq!(*posting.total_debit().amount(), Decimal::from(50));
        assert_eq!(*posting.total_credit().amount(), Decimal::ZERO);
        assert_eq!(*posting.balance().unwrap().amount(), Decimal::from(-50));
    }

    #[test]
    fn non_positive_line_is_rejected_at_construction() {
        let error = PostingLine::debit("311".to_string(), eur("0"), String::new())
            .expect_err("zero posting line must fail");

        assert_eq!(error, "Posting amount must be greater than zero");
    }

    #[test]
    fn posting_amount_must_already_match_currency_precision() {
        assert!(
            PostingLine::debit("311".to_string(), eur("10.001"), String::new()).is_err()
        );
        assert!(
            PostingLine::debit("311".to_string(), eur("10.000"), String::new()).is_ok()
        );

        let jpy = IsoMoney::from_decimal(Decimal::new(101, 1), iso::JPY);
        assert!(PostingLine::debit("311".to_string(), jpy, String::new()).is_err());

        let kwd = IsoMoney::from_decimal(Decimal::new(10_001, 3), iso::KWD);
        assert!(PostingLine::debit("311".to_string(), kwd, String::new()).is_ok());
    }
}

use common::proto::komp_ac::single_entry_accounting as api;
use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{parse_decimal_exact, require_iso_currency_code};
use crate::column_types::money::{IsoExchangeRate, IsoMoney, money_from_decimal, round_money};
use crate::column_types::money_calculation::exact_add;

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
stored_choice!(CategoryKind { Income => "income", Expense => "expense" });
stored_choice!(ObligationKind { Receivable => "receivable", Payable => "payable" });
stored_choice!(ClassBook { Register => "register", Receivable => "receivable", Payable => "payable" });
stored_choice!(RevaluationMode { Manual => "manual", Automatic => "automatic", NotApplicable => "not_applicable" });
stored_choice!(RatePolicy { Published => "published", Saved => "saved" });

pub(super) fn choice<T: TryFrom<i32>>(value: i32, label: &str) -> Result<T, Status> {
    if value == 0 {
        return Err(Status::invalid_argument(format!("Select {label}")));
    }
    T::try_from(value).map_err(|_| Status::invalid_argument(format!("Invalid {label}")))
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

pub(super) fn money(value: Decimal, currency: &str) -> Result<IsoMoney, Status> {
    money_from_decimal(value, currency).map_err(Status::invalid_argument)
}

pub(super) fn add(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    Ok(*money(left, "EUR")?.add(money(right, "EUR")?).map_err(Status::out_of_range)?.amount())
}

pub(super) fn subtract(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    Ok(*money(left, "EUR")?.sub(money(right, "EUR")?).map_err(Status::out_of_range)?.amount())
}

pub(super) fn add_quantity(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    exact_add(left, right).ok_or_else(|| Status::out_of_range("Single-entry quantity exceeds supported precision"))
}

pub(super) fn converted(amount: Decimal, currency: &str, rate: Decimal) -> Result<Decimal, Status> {
    if rate <= Decimal::ZERO {
        return Err(Status::invalid_argument(
            "The EUR exchange rate must be positive",
        ));
    }
    let source = money(amount, currency)?;
    let converted = if currency == "EUR" {
        if rate != Decimal::ONE { return Err(Status::invalid_argument("The exchange rate for EUR must be one")); }
        source
    } else {
        let rate = IsoExchangeRate::new(source.currency(), rusty_money::iso::EUR, rate)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        source.convert_with_rate(&rate).map_err(Status::out_of_range)?
    };
    Ok(*round_money(converted, common::proto::komp_ac::table_definition::MoneyRounding::HalfUp).amount())
}

/// The statement line an income or expense category feeds, or `None` when it
/// stays outside the tax base.
pub(super) fn category_statement_item(kind: api::CategoryKind, value: i32) -> Result<Option<api::StatementItem>, Status> {
    use api::StatementItem as Item;
    if value == Item::Unspecified as i32 {
        return Ok(None);
    }
    let item: Item = choice(value, "statement item")?;
    let valid = match kind {
        api::CategoryKind::Income => matches!(item, Item::GoodsSales | Item::ProductsAndServices | Item::OtherIncome),
        api::CategoryKind::Expense => matches!(
            item,
            Item::StockPurchases | Item::Services | Item::Wages | Item::InsuranceAndContributions
                | Item::SocialFundExpense | Item::OtherExpense
        ),
        api::CategoryKind::Unspecified => false,
    };
    if !valid {
        return Err(Status::invalid_argument(
            "An income category feeds an income line and an expense category an expense line of the statement",
        ));
    }
    Ok(Some(item))
}

/// The statement line the items of a class feed. Register items may be
/// assets or liabilities; receivables and payables stay on their own side.
pub(super) fn class_statement_item(book: api::ClassBook, value: i32) -> Result<api::StatementItem, Status> {
    use api::StatementItem as Item;
    let item: Item = choice(value, "statement item")?;
    let valid = match book {
        api::ClassBook::Register => matches!(
            item,
            Item::TangibleAssets | Item::IntangibleAssets | Item::FinancialAssets | Item::InventoryMaterials
                | Item::InventoryGoods | Item::InventoryOther | Item::Cash | Item::OtherShortTermFinancialAssets
                | Item::Receivables | Item::Payables | Item::ActiveValuationAdjustment
                | Item::PassiveValuationAdjustment | Item::Provisions
        ),
        api::ClassBook::Receivable => matches!(item, Item::Receivables | Item::FinancialAssets | Item::OtherShortTermFinancialAssets),
        api::ClassBook::Payable => matches!(item, Item::Payables | Item::Loans),
        api::ClassBook::Unspecified => false,
    };
    if !valid {
        return Err(Status::invalid_argument(
            "The statement line must suit the class's register, receivables or payables",
        ));
    }
    Ok(item)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn boundaries_reject_unknown_choices_and_fractional_cents() {
        assert!(choice::<api::CategoryKind>(999, "category kind").is_err());
        assert!(choice::<api::CategoryKind>(0, "category kind").is_err());
        assert!(eur("0.001").is_err());
        assert!(currency_amount("0.5", "JPY").is_err());
        assert!(id("9007199254740993", "record").is_ok());
        assert!(id("9223372036854775808", "record").is_err());
        assert!(converted(Decimal::MAX, "USD", Decimal::from(2)).is_err());
    }

    #[test]
    fn native_exchange_values_signed_foreign_amounts_in_eur() {
        use rust_decimal_macros::dec;
        assert_eq!(converted(dec!(100), "USD", dec!(0.85)).unwrap(), dec!(85));
        assert_eq!(converted(dec!(-100), "USD", dec!(0.85)).unwrap(), dec!(-85));
        assert_eq!(converted(dec!(100), "JPY", dec!(0.0065)).unwrap(), dec!(0.65));
        assert_eq!(converted(dec!(1.001), "KWD", dec!(0.1)).unwrap(), dec!(0.10));
        assert_eq!(converted(dec!(10), "EUR", Decimal::ONE).unwrap(), dec!(10));
        assert!(converted(dec!(10), "EUR", dec!(2)).is_err());
        assert!(converted(dec!(10), "USD", Decimal::ZERO).is_err());
        assert!(converted(dec!(10), "AAA", Decimal::ONE).is_err());
    }

    #[test]
    fn categories_feed_only_statement_lines_of_their_own_side() {
        use api::{CategoryKind as Kind, StatementItem as Item};
        assert_eq!(category_statement_item(Kind::Income, 0).unwrap(), None);
        assert_eq!(category_statement_item(Kind::Expense, Item::Services as i32).unwrap(), Some(Item::Services));
        assert_eq!(category_statement_item(Kind::Income, Item::OtherIncome as i32).unwrap(), Some(Item::OtherIncome));
        assert!(category_statement_item(Kind::Income, Item::Services as i32).is_err());
        assert!(category_statement_item(Kind::Expense, Item::TotalExpense as i32).is_err());
        assert!(category_statement_item(Kind::Expense, Item::Cash as i32).is_err());
        assert!(category_statement_item(Kind::Income, 999).is_err());
    }

    #[test]
    fn classes_feed_only_statement_lines_of_their_book() {
        use api::{ClassBook as Book, StatementItem as Item};
        assert_eq!(class_statement_item(Book::Register, Item::Provisions as i32).unwrap(), Item::Provisions);
        assert_eq!(class_statement_item(Book::Register, Item::Payables as i32).unwrap(), Item::Payables);
        assert_eq!(class_statement_item(Book::Payable, Item::Loans as i32).unwrap(), Item::Loans);
        assert!(class_statement_item(Book::Receivable, Item::Loans as i32).is_err());
        assert!(class_statement_item(Book::Payable, Item::Receivables as i32).is_err());
        assert!(class_statement_item(Book::Register, Item::Services as i32).is_err());
        assert!(class_statement_item(Book::Register, 0).is_err(), "a class always names its statement line");
    }
}

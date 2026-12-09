use crate::column_types::money as amounts;
use common::proto::kompress::single_entry_accounting as api;
use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::Status;

use crate::column_types::money::{IsoMoney, money_from_decimal, round_money};
use crate::column_types::money::{parse_decimal_exact, require_iso_currency_code};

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
                    _ => Err(crate::i18n::status_args(
                        tonic::Code::DataLoss,
                        "server-template-77d3f9d5cc36",
                        &[("v0", stringify!($name).to_owned())],
                    )),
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
stored_choice!(Statement { IncomeAndExpenses => "income_and_expenses", AssetsAndLiabilities => "assets_and_liabilities" });
stored_choice!(LineSection { Income => "income", Expense => "expense", Asset => "asset", Liability => "liability" });

pub(super) fn choice<T: TryFrom<i32>>(value: i32, label: &str) -> Result<T, Status> {
    if value == 0 {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-0df24106af34",
            &[("label0", format!("{}", label))],
        ));
    }
    T::try_from(value).map_err(|_| crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-90961c9deea7",
        &[("label0", format!("{}", label))],
    ))
}

pub(super) fn id(value: &str, label: &str) -> Result<i64, Status> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-90961c9deea7",
            &[("label0", format!("{}", label))],
        ));
    }
    value
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-90961c9deea7",
            &[("label0", format!("{}", label))],
        ))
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
        .map_err(|_| crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-90961c9deea7",
            &[("label0", format!("{}", label))],
        ))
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
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-90961c9deea7",
            &[("label0", format!("{}", label))],
        ));
    }
    Ok(value.into())
}

pub(super) fn decimal(value: &str, label: &str) -> Result<Decimal, Status> {
    parse_decimal_exact(value).map_err(|_| crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-90961c9deea7",
        &[("label0", format!("{}", label))],
    ))
}

pub(super) fn add_quantity(left: Decimal, right: Decimal) -> Result<Decimal, Status> {
    crate::ledgers::numeric::ledger::exact_quantity_add(left, right)
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-4096a8a15d94"))
}

/// The value of an amount in the accounting currency at a rate in
/// accounting currency per unit of the amount's currency.
pub(super) fn converted(
    amount: IsoMoney,
    accounting: &str,
    rate: Decimal,
) -> Result<IsoMoney, Status> {
    if rate <= Decimal::ZERO {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-009be6f5da44",
        ));
    }
    let converted = if amount.currency().iso_alpha_code == accounting {
        if rate != Decimal::ONE {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-da352e4b1953",
            ));
        }
        amount
    } else {
        let target = require_iso_currency_code(accounting).map_err(Status::invalid_argument)?;
        if rate <= Decimal::ZERO {
            return Err(crate::error::money(rusty_money::MoneyError::InvalidRatio));
        }
        rusty_money::ExchangeRate::new(amount.currency(), target, rate)
            .map_err(crate::error::money)?
            .convert(&amount)
            .map_err(crate::error::money)?
            .round(target.exponent, rusty_money::Round::HalfUp)
    };
    Ok(round_money(
        converted,
        common::proto::kompress::table_definition::MoneyRounding::HalfUp,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn of(amount: Decimal, currency: &str) -> IsoMoney {
        money_from_decimal(amount, currency).unwrap()
    }

    #[test]
    fn boundaries_reject_unknown_choices() {
        assert!(choice::<api::CategoryKind>(999, "category kind").is_err());
        assert!(choice::<api::CategoryKind>(0, "category kind").is_err());
        assert!(amounts::money("10", "AAA").is_err());
        assert!(id("9007199254740993", "record").is_ok());
        assert!(id("9223372036854775808", "record").is_err());
        assert!(converted(of(Decimal::MAX, "USD"), "EUR", Decimal::from(2)).is_err());
    }

    #[test]
    fn native_exchange_values_signed_foreign_amounts_in_accounting_currency() {
        let usd = |amount| of(amount, "USD");
        let eur = |amount| of(amount, "EUR");
        assert_eq!(converted(usd(dec!(100)), "EUR", dec!(0.85)).unwrap(), eur(dec!(85)));
        assert_eq!(converted(usd(dec!(-100)), "EUR", dec!(0.85)).unwrap(), eur(dec!(-85)));
        assert_eq!(
            converted(of(dec!(100), "JPY"), "EUR", dec!(0.0065)).unwrap(),
            eur(dec!(0.65))
        );
        assert_eq!(
            converted(of(dec!(1.001), "KWD"), "EUR", dec!(0.1)).unwrap(),
            eur(dec!(0.10))
        );
        assert_eq!(converted(eur(dec!(10)), "EUR", Decimal::ONE).unwrap(), eur(dec!(10)));
        assert!(converted(eur(dec!(10)), "EUR", dec!(2)).is_err());
        assert!(converted(usd(dec!(10)), "EUR", Decimal::ZERO).is_err());
    }

    #[test]
    fn values_follow_the_accounting_currency() {
        assert_eq!(
            converted(of(dec!(10), "EUR"), "CZK", dec!(25.123)).unwrap(),
            of(dec!(251.23), "CZK")
        );
        assert_eq!(
            converted(of(dec!(3), "USD"), "JPY", dec!(150.4)).unwrap(),
            of(dec!(451), "JPY")
        );
        assert_eq!(
            converted(of(dec!(10), "CZK"), "CZK", Decimal::ONE).unwrap(),
            of(dec!(10), "CZK")
        );
        assert_eq!(
            amounts::add(of(dec!(1.5), "JPY"), of(dec!(1), "JPY")).unwrap(),
            of(dec!(2.5), "JPY")
        );
        assert_eq!(
            amounts::add(of(dec!(1.5), "EUR"), of(dec!(1), "EUR")).unwrap(),
            of(dec!(2.5), "EUR")
        );
        assert!(amounts::same(&of(dec!(2.50), "EUR"), &of(dec!(2.5), "EUR")).unwrap());
    }
}

use rust_decimal::Decimal;
use rusty_money::{Money, iso};
use std::fmt::Debug;
use std::panic::{AssertUnwindSafe, catch_unwind};
use steel::rvals::Custom;

pub type IsoMoney = Money<'static, iso::Currency>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SteelValue<T>(T);

impl<T: Clone + Debug + Send + Sync + 'static> Custom for SteelValue<T> {}

impl<T> SteelValue<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }

    pub fn into_inner(self) -> T {
        self.0
    }

    pub fn inner(&self) -> &T {
        &self.0
    }
}

pub type ScriptMoney = SteelValue<IsoMoney>;

pub(crate) fn require_iso_currency_code(
    currency_code: &str,
) -> Result<&'static iso::Currency, String> {
    if currency_code.len() != 3
        || !currency_code
            .chars()
            .all(|character| character.is_ascii_uppercase())
    {
        return Err("Currency must be a canonical uppercase ISO-4217 code".to_string());
    }

    iso::find(currency_code)
        .ok_or_else(|| format!("Unknown ISO-4217 currency: {}", currency_code))
}

pub fn money_from_decimal(amount: Decimal, currency_code: &str) -> Result<IsoMoney, String> {
    Ok(Money::from_decimal(
        amount,
        require_iso_currency_code(currency_code)?,
    ))
}

pub fn money_from_strings(currency_code: String, amount: String) -> Result<IsoMoney, String> {
    let currency = require_iso_currency_code(&currency_code)?;
    let amount = amount
        .parse::<Decimal>()
        .map_err(|_| format!("Invalid money amount: {}", amount))?;
    Ok(Money::from_decimal(amount, currency))
}

fn parse_scalar(value: String) -> Result<Decimal, String> {
    value
        .parse()
        .map_err(|_| format!("Invalid decimal scalar: {}", value))
}

fn run_money_operation(
    operation: impl FnOnce() -> Result<IsoMoney, rusty_money::MoneyError>,
    overflow_error: &str,
) -> Result<IsoMoney, String> {
    catch_unwind(AssertUnwindSafe(operation))
        .map_err(|_| overflow_error.to_string())?
        .map_err(|error| error.to_string())
}

pub fn money_new(currency: String, amount: String) -> Result<ScriptMoney, String> {
    money_from_strings(currency, amount).map(SteelValue::new)
}

pub fn money_add(left: ScriptMoney, right: ScriptMoney) -> Result<ScriptMoney, String> {
    run_money_operation(
        || left.inner().add(right.into_inner()),
        "Money addition overflow",
    )
    .map(SteelValue::new)
}

pub fn money_sub(left: ScriptMoney, right: ScriptMoney) -> Result<ScriptMoney, String> {
    run_money_operation(
        || left.inner().sub(right.into_inner()),
        "Money subtraction overflow",
    )
    .map(SteelValue::new)
}

pub fn money_mul(money: ScriptMoney, scalar: String) -> Result<ScriptMoney, String> {
    let scalar = parse_scalar(scalar)?;
    run_money_operation(|| money.inner().mul(scalar), "Money multiplication overflow")
        .map(SteelValue::new)
}

pub fn money_div(money: ScriptMoney, scalar: String) -> Result<ScriptMoney, String> {
    let scalar = parse_scalar(scalar)?;
    run_money_operation(|| money.inner().div(scalar), "Money division overflow")
        .map(SteelValue::new)
}

pub fn money_abs(money: ScriptMoney) -> ScriptMoney {
    SteelValue::new(money.inner().abs())
}

pub fn money_amount(money: ScriptMoney, expected_currency: String) -> Result<String, String> {
    let expected = require_iso_currency_code(&expected_currency)?;
    if money.inner().currency() != expected {
        return Err(format!(
            "Currency mismatch: expected {}, got {}",
            expected.iso_alpha_code,
            money.inner().currency().iso_alpha_code
        ));
    }
    Ok(money.inner().amount().to_string())
}

pub fn money_eq(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .eq(right.inner())
        .map_err(|error| error.to_string())
}

pub fn money_gt(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .gt(right.inner())
        .map_err(|error| error.to_string())
}

pub fn money_gte(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .gte(right.inner())
        .map_err(|error| error.to_string())
}

pub fn money_lt(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .lt(right.inner())
        .map_err(|error| error.to_string())
}

pub fn money_lte(left: ScriptMoney, right: ScriptMoney) -> Result<bool, String> {
    left.inner()
        .lte(right.inner())
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn script_money(amount: Decimal, currency: &str) -> ScriptMoney {
        SteelValue::new(money_from_decimal(amount, currency).unwrap())
    }

    #[test]
    fn money_operations_preserve_currency() {
        let result = money_mul(
            money_add(script_money(dec!(10), "EUR"), script_money(dec!(2.5), "EUR")).unwrap(),
            "2".to_string(),
        )
        .unwrap();

        assert_eq!(*result.inner().amount(), dec!(25));
        assert_eq!(result.inner().currency().iso_alpha_code, "EUR");
    }

    #[test]
    fn money_operations_reject_currency_mismatch() {
        let error = money_add(script_money(dec!(10), "EUR"), script_money(dec!(10), "USD"))
            .unwrap_err();

        assert!(error.contains("Currency mismatch"));
    }

    #[test]
    fn money_rejects_non_canonical_currency_input() {
        for currency in ["eur", " EUR", "EUR ", "AAA"] {
            assert!(money_from_decimal(dec!(10), currency).is_err());
        }
    }

    #[test]
    fn money_arithmetic_reports_invalid_results_without_panicking() {
        assert!(
            money_add(
                script_money(Decimal::MAX, "EUR"),
                script_money(Decimal::ONE, "EUR"),
            )
            .is_err()
        );
        assert!(
            money_mul(script_money(Decimal::MAX, "EUR"), "2".to_string()).is_err()
        );
        assert!(
            money_div(script_money(Decimal::MAX, "EUR"), "0.1".to_string()).is_err()
        );
        assert!(money_div(script_money(dec!(10), "EUR"), "0".to_string()).is_err());
    }
}

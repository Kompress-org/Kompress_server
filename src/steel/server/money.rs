use rust_decimal::Decimal;
use rusty_money::{Money, iso};
use std::str::FromStr;
use steel::rvals::Custom;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SteelMoney {
    amount: Decimal,
    currency: &'static iso::Currency,
}

impl Custom for SteelMoney {}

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

impl SteelMoney {
    pub fn new(amount: Decimal, currency_code: &str) -> Result<Self, String> {
        let currency = require_iso_currency_code(currency_code)?;
        Ok(Self { amount, currency })
    }

    pub fn from_strings(currency_code: String, amount: String) -> Result<Self, String> {
        let amount =
            Decimal::from_str(&amount).map_err(|_| format!("Invalid money amount: {}", amount))?;
        Self::new(amount, &currency_code)
    }

    pub fn amount(&self) -> Decimal {
        self.amount
    }

    pub fn currency_code(&self) -> &'static str {
        self.currency.iso_alpha_code
    }

    fn as_money(&self) -> Money<'static, iso::Currency> {
        Money::from_decimal(self.amount, self.currency)
    }
}

fn parse_scalar(value: String) -> Result<Decimal, String> {
    Decimal::from_str(&value).map_err(|_| format!("Invalid decimal scalar: {}", value))
}

pub fn money_new(currency: String, amount: String) -> Result<SteelMoney, String> {
    SteelMoney::from_strings(currency, amount)
}

pub fn money_add(left: SteelMoney, right: SteelMoney) -> Result<SteelMoney, String> {
    let result = left
        .as_money()
        .add(right.as_money())
        .map_err(|error| error.to_string())?;
    SteelMoney::new(*result.amount(), result.currency().iso_alpha_code)
}

pub fn money_sub(left: SteelMoney, right: SteelMoney) -> Result<SteelMoney, String> {
    let result = left
        .as_money()
        .sub(right.as_money())
        .map_err(|error| error.to_string())?;
    SteelMoney::new(*result.amount(), result.currency().iso_alpha_code)
}

pub fn money_mul(money: SteelMoney, scalar: String) -> Result<SteelMoney, String> {
    let result = money
        .as_money()
        .mul(parse_scalar(scalar)?)
        .map_err(|error| error.to_string())?;
    SteelMoney::new(*result.amount(), result.currency().iso_alpha_code)
}

pub fn money_div(money: SteelMoney, scalar: String) -> Result<SteelMoney, String> {
    let scalar = parse_scalar(scalar)?;
    let result = money
        .as_money()
        .div(scalar)
        .map_err(|error| error.to_string())?;
    SteelMoney::new(*result.amount(), result.currency().iso_alpha_code)
}

pub fn money_abs(money: SteelMoney) -> SteelMoney {
    let result = money.as_money().abs();
    SteelMoney {
        amount: *result.amount(),
        currency: result.currency(),
    }
}

pub fn money_amount(money: SteelMoney, expected_currency: String) -> Result<String, String> {
    let expected = require_iso_currency_code(&expected_currency)?;
    let value = money.as_money();
    if value.currency() != expected {
        return Err(format!(
            "Currency mismatch: expected {}, got {}",
            expected.iso_alpha_code,
            value.currency().iso_alpha_code
        ));
    }
    Ok(value.amount().to_string())
}

pub fn money_eq(left: SteelMoney, right: SteelMoney) -> Result<bool, String> {
    left.as_money()
        .eq(&right.as_money())
        .map_err(|error| error.to_string())
}

pub fn money_gt(left: SteelMoney, right: SteelMoney) -> Result<bool, String> {
    left.as_money()
        .gt(&right.as_money())
        .map_err(|error| error.to_string())
}

pub fn money_gte(left: SteelMoney, right: SteelMoney) -> Result<bool, String> {
    left.as_money()
        .gte(&right.as_money())
        .map_err(|error| error.to_string())
}

pub fn money_lt(left: SteelMoney, right: SteelMoney) -> Result<bool, String> {
    left.as_money()
        .lt(&right.as_money())
        .map_err(|error| error.to_string())
}

pub fn money_lte(left: SteelMoney, right: SteelMoney) -> Result<bool, String> {
    left.as_money()
        .lte(&right.as_money())
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn money_operations_preserve_currency() {
        let result = money_mul(
            money_add(
                SteelMoney::new(dec!(10), "EUR").unwrap(),
                SteelMoney::new(dec!(2.5), "EUR").unwrap(),
            )
            .unwrap(),
            "2".to_string(),
        )
        .unwrap();

        assert_eq!(result.amount(), dec!(25));
        assert_eq!(result.currency_code(), "EUR");
    }

    #[test]
    fn money_operations_reject_currency_mismatch() {
        let error = money_add(
            SteelMoney::new(dec!(10), "EUR").unwrap(),
            SteelMoney::new(dec!(10), "USD").unwrap(),
        )
        .unwrap_err();

        assert!(error.contains("Currency mismatch"));
    }

    #[test]
    fn money_rejects_non_canonical_currency_input() {
        for currency in ["eur", " EUR", "EUR ", "AAA"] {
            assert!(SteelMoney::new(dec!(10), currency).is_err());
        }
    }
}

use common::proto::komp_ac::table_definition::MoneyRounding;
use rust_decimal::Decimal;
use rusty_money::{Money, Round, iso};
use std::panic::{AssertUnwindSafe, catch_unwind};
use tonic::Status;

pub type IsoMoney = Money<'static, iso::Currency>;

pub fn require_iso_currency_code(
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

pub fn add_money(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, String> {
    catch_unwind(AssertUnwindSafe(|| left.add(right)))
        .map_err(|_| "Money addition overflow".to_string())?
        .map_err(|error| error.to_string())
}

pub fn subtract_money(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, String> {
    catch_unwind(AssertUnwindSafe(|| left.sub(right)))
        .map_err(|_| "Money subtraction overflow".to_string())?
        .map_err(|error| error.to_string())
}

pub fn normalize_currency_code(currency_code: &str) -> Result<String, Status> {
    if currency_code != currency_code.trim() {
        return Err(Status::invalid_argument(
            "Base currency cannot have leading or trailing whitespace",
        ));
    }

    if currency_code.len() != 3
        || !currency_code
            .chars()
            .all(|character| character.is_ascii_uppercase())
    {
        return Err(Status::invalid_argument(
            "Base currency must be a canonical uppercase ISO-4217 code",
        ));
    }

    iso::find(currency_code).ok_or_else(|| {
        Status::invalid_argument(format!("Unknown ISO-4217 currency: {}", currency_code))
    })?;
    Ok(currency_code.to_string())
}

pub fn round_money(
    money: IsoMoney,
    rounding: MoneyRounding,
) -> IsoMoney {
    match rounding {
        MoneyRounding::None => money,
        MoneyRounding::HalfUp => money.round(money.currency().exponent, Round::HalfUp),
    }
}

pub fn stored_rounding(value: &str) -> Result<MoneyRounding, Status> {
    match value {
        "none" => Ok(MoneyRounding::None),
        "half_up" => Ok(MoneyRounding::HalfUp),
        _ => Err(Status::internal(format!(
            "Stored money rounding policy is invalid: {}",
            value
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn rounds_using_currency_exponent() {
        assert_eq!(
            *round_money(
                money_from_decimal(dec!(12.345), "EUR").unwrap(),
                MoneyRounding::HalfUp,
            )
            .amount(),
            dec!(12.35)
        );
        assert_eq!(
            *round_money(
                money_from_decimal(dec!(12.5), "JPY").unwrap(),
                MoneyRounding::HalfUp,
            )
            .amount(),
            dec!(13)
        );
        assert_eq!(
            *round_money(
                money_from_decimal(dec!(12.3455), "KWD").unwrap(),
                MoneyRounding::HalfUp,
            )
            .amount(),
            dec!(12.346)
        );
    }

    #[test]
    fn half_up_rounds_away_from_zero_for_negative_amounts() {
        assert_eq!(
            *round_money(
                money_from_decimal(dec!(-12.345), "EUR").unwrap(),
                MoneyRounding::HalfUp,
            )
            .amount(),
            dec!(-12.35)
        );
        assert_eq!(
            *round_money(
                money_from_decimal(dec!(0.005), "EUR").unwrap(),
                MoneyRounding::HalfUp,
            )
            .amount(),
            dec!(0.01)
        );
        assert_eq!(
            *round_money(
                money_from_decimal(dec!(-0.005), "EUR").unwrap(),
                MoneyRounding::HalfUp,
            )
            .amount(),
            dec!(-0.01)
        );
    }

    #[test]
    fn none_preserves_decimal() {
        let amount = dec!(12.345678901234567890123456);
        assert_eq!(
            *round_money(
                money_from_decimal(amount, "EUR").unwrap(),
                MoneyRounding::None,
            )
            .amount(),
            amount
        );
    }

    #[test]
    fn currency_code_must_be_canonical_iso_input() {
        assert_eq!(normalize_currency_code("EUR").unwrap(), "EUR");
        assert!(normalize_currency_code("eur").is_err());
        assert!(normalize_currency_code(" EUR").is_err());
        assert!(normalize_currency_code("AAA").is_err());
    }
}

use common::proto::komp_ac::table_definition::MoneyRounding;
use rust_decimal::Decimal;
use rusty_money::{Money, Round, iso};
use tonic::Status;

pub fn normalize_currency_code(currency_code: &str) -> Result<String, Status> {
    if currency_code != currency_code.trim() {
        return Err(Status::invalid_argument(
            "Base currency cannot have leading or trailing whitespace",
        ));
    }

    let normalized = currency_code.to_ascii_uppercase();
    iso::find(&normalized).ok_or_else(|| {
        Status::invalid_argument(format!("Unknown ISO-4217 currency: {}", currency_code))
    })?;
    Ok(normalized)
}

pub fn round_money(
    amount: Decimal,
    currency_code: &str,
    rounding: MoneyRounding,
) -> Result<Decimal, Status> {
    let currency = iso::find(currency_code).ok_or_else(|| {
        Status::internal(format!(
            "Stored base currency is invalid: {}",
            currency_code
        ))
    })?;
    let money = Money::from_decimal(amount, currency);

    Ok(match rounding {
        MoneyRounding::None => amount,
        MoneyRounding::HalfUp => *money.round(currency.exponent, Round::HalfUp).amount(),
    })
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
            round_money(dec!(12.345), "EUR", MoneyRounding::HalfUp).unwrap(),
            dec!(12.35)
        );
        assert_eq!(
            round_money(dec!(12.5), "JPY", MoneyRounding::HalfUp).unwrap(),
            dec!(13)
        );
        assert_eq!(
            round_money(dec!(12.3455), "KWD", MoneyRounding::HalfUp).unwrap(),
            dec!(12.346)
        );
    }

    // Council Regulation (EC) No 1103/97, Art. 5: amounts exactly at the
    // midpoint are rounded up; for negative amounts standard practice is
    // half away from zero. rusty-money HalfUp maps to MidpointAwayFromZero,
    // which satisfies this for both signs.
    #[test]
    fn half_up_rounds_away_from_zero_for_negative_amounts() {
        assert_eq!(
            round_money(dec!(-12.345), "EUR", MoneyRounding::HalfUp).unwrap(),
            dec!(-12.35)
        );
        assert_eq!(
            round_money(dec!(0.005), "EUR", MoneyRounding::HalfUp).unwrap(),
            dec!(0.01)
        );
        assert_eq!(
            round_money(dec!(-0.005), "EUR", MoneyRounding::HalfUp).unwrap(),
            dec!(-0.01)
        );
    }

    #[test]
    fn none_preserves_decimal() {
        let amount = dec!(12.345678901234567890123456);
        assert_eq!(
            round_money(amount, "EUR", MoneyRounding::None).unwrap(),
            amount
        );
    }
}

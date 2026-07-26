use common::proto::komp_ac::table_definition::MoneyRounding;
use rust_decimal::Decimal;
use rusty_money::{Money, Round, iso};
use tonic::Status;

pub type IsoMoney = Money<'static, iso::Currency>;

/// Accounting records are kept in euros; every other currency is converted on entry.
pub const EUR_CURRENCY_CODE: &str = "EUR";

pub fn parse_decimal_exact(value: &str) -> Result<Decimal, String> {
    if value.is_empty() || value.len() > 128 {
        return Err("Decimal must contain between 1 and 128 characters".to_string());
    }
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    if unsigned.is_empty() {
        return Err("Decimal must contain digits".to_string());
    }
    let mut parts = unsigned.split('.');
    let integer = parts.next().unwrap_or_default();
    let fraction = parts.next();
    if parts.next().is_some()
        || integer.is_empty()
        || !integer.bytes().all(|byte| byte.is_ascii_digit())
        || fraction.is_some_and(|fraction| {
            fraction.is_empty() || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        })
    {
        return Err("Decimal must use canonical base-10 notation".to_string());
    }
    Decimal::from_str_exact(value).map_err(|error| error.to_string())
}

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
    let amount = parse_decimal_exact(&amount)
        .map_err(|_| format!("Invalid money amount: {}", amount))?;
    Ok(Money::from_decimal(amount, currency))
}

pub fn add_money(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, String> {
    if left.currency() == right.currency()
        && left.amount().checked_add(*right.amount()).is_none()
    {
        return Err("Money addition overflow".to_string());
    }
    left.add(right).map_err(|error| error.to_string())
}

pub fn subtract_money(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, String> {
    if left.currency() == right.currency()
        && left.amount().checked_sub(*right.amount()).is_none()
    {
        return Err("Money subtraction overflow".to_string());
    }
    left.sub(right).map_err(|error| error.to_string())
}

pub fn divide_money(money: IsoMoney, scalar: Decimal) -> Result<IsoMoney, String> {
    if scalar.is_zero() {
        return Err("Money division by zero".to_string());
    }
    if money.amount().checked_div(scalar).is_none() {
        return Err("Money division overflow".to_string());
    }
    money.div(scalar).map_err(|error| error.to_string())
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
    use std::panic::{AssertUnwindSafe, catch_unwind};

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

    #[test]
    fn canonical_money_parser_rejects_ambiguous_or_non_finite_input() {
        for amount in [
            "",
            " 1",
            "1 ",
            "1,00",
            "1_000",
            "+1",
            "1e2",
            "NaN",
            "inf",
            "+inf",
            "--1",
            "79228162514264337593543950336",
            "8000000000000000000000000000.1",
            "0.00000000000000000000000000001",
        ] {
            assert!(
                money_from_strings("EUR".to_string(), amount.to_string()).is_err(),
                "unexpectedly accepted {amount:?}"
            );
        }
    }

    #[test]
    fn decimal_string_round_trip_preserves_exact_amount_and_currency() {
        for amount in [
            Decimal::ZERO,
            Decimal::ONE,
            Decimal::NEGATIVE_ONE,
            dec!(0.0000000000000000000000000001),
            dec!(12345678901234567890.12345678),
            dec!(1234567890.123456789012345678),
            Decimal::MAX,
            Decimal::MIN,
        ] {
            let money = money_from_strings("EUR".to_string(), amount.to_string()).unwrap();
            assert_eq!(*money.amount(), amount);
            assert_eq!(money.currency(), iso::EUR);
        }
    }

    #[test]
    fn checked_money_wrappers_contain_upstream_overflow_panics() {
        let max = Money::from_decimal(Decimal::MAX, iso::EUR);
        let min = Money::from_decimal(Decimal::MIN, iso::EUR);
        let one = Money::from_decimal(Decimal::ONE, iso::EUR);

        assert!(catch_unwind(AssertUnwindSafe(|| add_money(max, one))).is_ok());
        assert!(add_money(max, one).is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| subtract_money(min, one))).is_ok());
        assert!(subtract_money(min, one).is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| divide_money(max, dec!(0.1)))).is_ok());
        assert!(divide_money(max, dec!(0.1)).is_err());
        assert!(divide_money(one, Decimal::ZERO).is_err());
    }

    #[test]
    fn repeating_division_uses_full_decimal_precision_without_currency_rounding() {
        let ten = Money::from_decimal(dec!(10), iso::EUR);
        let result = divide_money(ten, dec!(3)).unwrap();

        assert_eq!(
            *result.amount(),
            dec!(3.3333333333333333333333333333)
        );
    }

    #[test]
    fn checked_money_wrappers_reject_currency_mismatch() {
        let eur = Money::from_decimal(Decimal::ONE, iso::EUR);
        let usd = Money::from_decimal(Decimal::ONE, iso::USD);

        assert!(add_money(eur, usd).is_err());
        assert!(subtract_money(eur, usd).is_err());
    }

    #[test]
    fn deterministic_arithmetic_stress_preserves_decimal_results() {
        let mut state = 0x4d595df4d0f33173_u64;
        for _ in 0..20_000 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let left_mantissa = (state as i64) >> 16;
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let right_mantissa = (state as i64) >> 16;
            let scale = (state % 9) as u32;
            let left_amount = Decimal::new(left_mantissa, scale);
            let right_amount = Decimal::new(right_mantissa, scale);
            let left = Money::from_decimal(left_amount, iso::EUR);
            let right = Money::from_decimal(right_amount, iso::EUR);

            assert_eq!(
                *add_money(left, right).unwrap().amount(),
                left_amount.checked_add(right_amount).unwrap()
            );
            assert_eq!(
                *subtract_money(left, right).unwrap().amount(),
                left_amount.checked_sub(right_amount).unwrap()
            );
        }
    }

    #[test]
    fn rounding_extreme_values_never_changes_currency_or_panics() {
        for amount in [Decimal::MIN, Decimal::MAX, Decimal::ZERO] {
            for currency in [iso::EUR, iso::JPY, iso::KWD] {
                let money = Money::from_decimal(amount, currency);
                let rounded = catch_unwind(AssertUnwindSafe(|| {
                    round_money(money, MoneyRounding::HalfUp)
                }))
                .expect("rounding must not panic");
                assert_eq!(rounded.currency(), currency);
            }
        }
    }
}

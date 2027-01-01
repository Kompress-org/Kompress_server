use num_bigint::BigInt;
use num_traits::{Signed, ToPrimitive, Zero};
use rust_decimal::Decimal;
use sqlx::error::BoxDynError;
use sqlx::postgres::{PgRow, PgTypeInfo, PgValueFormat, PgValueRef};
use sqlx::{Decode, Postgres, Row, Type};

/// PostgreSQL NUMERIC decoder that rejects any loss before producing a Decimal.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StoredDecimal(pub Decimal);

impl Type<Postgres> for StoredDecimal {
    fn type_info() -> PgTypeInfo {
        <Decimal as Type<Postgres>>::type_info()
    }
}

impl<'r> Decode<'r, Postgres> for StoredDecimal {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        match value.format() {
            PgValueFormat::Text => common::decimal::parse_decimal_exact(value.as_str()?)
                .map(Self)
                .map_err(Into::into),
            PgValueFormat::Binary => decode_numeric(value.as_bytes()?)
                .map(Self)
                .map_err(Into::into),
        }
    }
}

pub(crate) fn read(row: &PgRow, column: &str) -> Result<Decimal, sqlx::Error> {
    row.try_get::<StoredDecimal, _>(column).map(|value| value.0)
}

pub(crate) fn read_optional(row: &PgRow, column: &str) -> Result<Option<Decimal>, sqlx::Error> {
    row.try_get::<Option<StoredDecimal>, _>(column)
        .map(|value| value.map(|value| value.0))
}

fn decode_numeric(bytes: &[u8]) -> Result<Decimal, String> {
    if bytes.len() < 8 {
        return Err("Truncated PostgreSQL numeric".into());
    }
    let word = |offset| u16::from_be_bytes([bytes[offset], bytes[offset + 1]]);
    let count = usize::from(word(0));
    let weight = i32::from(word(2) as i16);
    let sign = word(4);
    let scale = word(6);
    if bytes.len() != 8 + count * 2 || !matches!(sign, 0 | 0x4000) || scale > 0x3fff {
        return Err("Invalid or nonfinite PostgreSQL numeric".into());
    }
    let digits: Vec<u16> = (0..count).map(|index| word(8 + index * 2)).collect();
    if digits.iter().any(|digit| *digit >= 10_000) {
        return Err("Invalid PostgreSQL numeric digit".into());
    }
    let Some(first) = digits.iter().position(|digit| *digit != 0) else {
        return Ok(Decimal::ZERO);
    };
    let last = digits
        .iter()
        .rposition(|digit| *digit != 0)
        .ok_or("Missing numeric digit")?;
    let first_weight = weight - first as i32;
    let last_weight = weight - last as i32;
    if first_weight > 7 || last_weight < -7 {
        return Err("Stored numeric cannot be represented exactly as Decimal".into());
    }
    let coefficient = digits[first..=last]
        .iter()
        .fold(BigInt::zero(), |value, digit| value * 10_000 + *digit);
    let factor = BigInt::from(10_000).pow(last_weight.unsigned_abs());
    let mut numerator = if last_weight >= 0 {
        coefficient * &factor
    } else {
        coefficient
    };
    let denominator = if last_weight >= 0 {
        BigInt::from(1)
    } else {
        factor
    };
    if sign == 0x4000 {
        numerator = -numerator;
    }
    let mut decimal = exact_decimal(numerator, denominator)?;
    if scale <= 28 {
        let original = decimal;
        decimal.rescale(u32::from(scale));
        if decimal != original {
            return Err("Stored numeric scale loses precision".into());
        }
    }
    Ok(decimal)
}

fn exact_decimal(numerator: BigInt, denominator: BigInt) -> Result<Decimal, String> {
    let mut numerator = numerator;
    for scale in 0..=28 {
        if (&numerator % &denominator).is_zero() {
            return decimal_from_coefficient(numerator / &denominator, scale);
        }
        numerator *= 10;
    }
    Err("Stored numeric cannot be represented exactly as Decimal".into())
}

fn decimal_from_coefficient(
    mut coefficient: BigInt,
    mut scale: u32,
) -> Result<Decimal, String> {
    while scale > 0 && (&coefficient % BigInt::from(10)).is_zero() {
        coefficient /= 10;
        scale -= 1;
    }
    if coefficient.abs() > BigInt::from(Decimal::MAX.mantissa()) {
        return Err("Stored numeric exceeds Decimal range".into());
    }
    let coefficient = coefficient
        .to_i128()
        .ok_or("Stored numeric coefficient overflow")?;
    Ok(Decimal::from_i128_with_scale(coefficient, scale))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numeric(weight: i16, scale: u16, digits: &[u16]) -> Vec<u8> {
        [digits.len() as u16, weight as u16, 0, scale]
            .into_iter()
            .chain(digits.iter().copied())
            .flat_map(u16::to_be_bytes)
            .collect()
    }

    #[test]
    fn stored_money_rejects_inexact_aggregate() {
        assert!(
            decode_numeric(&numeric(
                6,
                2,
                &[792, 2816, 2514, 2643, 3759, 3543, 9503, 3600]
            ))
            .is_err()
        );
        let exact = decode_numeric(&numeric(
            6,
            2,
            &[792, 2816, 2514, 2643, 3759, 3543, 9503, 3500],
        ))
        .unwrap();
        assert_eq!(
            exact,
            Decimal::from_str_exact("792281625142643375935439503.35").unwrap()
        );
    }

    #[test]
    fn stored_money_rejects_underflow_and_invalid_digits() {
        assert!(decode_numeric(&numeric(-8, 32, &[1])).is_err());
        assert!(decode_numeric(&numeric(0, 0, &[10_000])).is_err());
        assert!(decode_numeric(&[0, 0, 0]).is_err());
        assert_eq!(
            decode_numeric(&numeric(0, 2, &[12, 5000]))
                .unwrap()
                .to_string(),
            "12.50"
        );
    }

    #[test]
    fn stored_money_handles_extremes_sign_and_nonfinite_values() {
        let maximum = numeric(7, 0, &[7, 9228, 1625, 1426, 4337, 5935, 4395, 335]);
        assert_eq!(decode_numeric(&maximum).unwrap(), Decimal::MAX);
        let mut minimum = maximum.clone();
        minimum[4] = 0x40;
        assert_eq!(decode_numeric(&minimum).unwrap(), Decimal::MIN);
        let mut nan = numeric(0, 0, &[]);
        nan[4] = 0xc0;
        assert!(decode_numeric(&nan).is_err());
        assert_eq!(
            decode_numeric(&numeric(-7, 28, &[1])).unwrap(),
            Decimal::from_i128_with_scale(1, 28)
        );
    }

    #[test]
    fn stored_money_keeps_every_digit_of_the_longest_fraction() {
        let longest = Decimal::from_i128_with_scale(Decimal::MAX.mantissa(), 28);
        let mut bytes = numeric(0, 28, &[7, 9228, 1625, 1426, 4337, 5935, 4395, 335]);
        assert_eq!(decode_numeric(&bytes).unwrap(), longest);
        bytes[4] = 0x40;
        assert_eq!(decode_numeric(&bytes).unwrap(), -longest);
    }
}

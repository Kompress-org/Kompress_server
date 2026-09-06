use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::Zero;
use rust_decimal::Decimal;
use sqlx::{Decode, Postgres, Row, Type};
use sqlx::error::BoxDynError;
use sqlx::postgres::{PgRow, PgTypeInfo, PgValueFormat, PgValueRef};

/// PostgreSQL NUMERIC decoder that rejects any loss before producing a Decimal.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StoredDecimal(pub Decimal);

impl Type<Postgres> for StoredDecimal {
    fn type_info() -> PgTypeInfo { <Decimal as Type<Postgres>>::type_info() }
}

impl<'r> Decode<'r, Postgres> for StoredDecimal {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        match value.format() {
            PgValueFormat::Text => Decimal::from_str_exact(value.as_str()?).map(Self).map_err(Into::into),
            PgValueFormat::Binary => decode_numeric(value.as_bytes()?).map(Self).map_err(Into::into),
        }
    }
}

impl From<StoredDecimal> for Decimal {
    fn from(value: StoredDecimal) -> Self { value.0 }
}

pub(crate) struct StoredOptionalDecimal(Option<Decimal>);

impl Type<Postgres> for StoredOptionalDecimal {
    fn type_info() -> PgTypeInfo { StoredDecimal::type_info() }
}

impl<'r> Decode<'r, Postgres> for StoredOptionalDecimal {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        <Option<StoredDecimal> as Decode<'r, Postgres>>::decode(value).map(|value| Self(value.map(|value| value.0)))
    }
}

impl From<StoredOptionalDecimal> for Option<Decimal> {
    fn from(value: StoredOptionalDecimal) -> Self { value.0 }
}

pub(crate) trait ExactColumn: Sized {
    fn read(row: &PgRow, index: usize) -> Result<Self, sqlx::Error>;
}

impl ExactColumn for Decimal {
    fn read(row: &PgRow, index: usize) -> Result<Self, sqlx::Error> {
        row.try_get::<StoredDecimal, _>(index).map(|value| value.0)
    }
}

macro_rules! plain_column {
    ($($ty:ty),*) => { $(impl ExactColumn for $ty {
        fn read(row: &PgRow, index: usize) -> Result<Self, sqlx::Error> { row.try_get(index) }
    })* };
}
plain_column!(i64, String, Vec<String>);

pub(crate) trait ExactRow: Sized {
    fn read(row: &PgRow) -> Result<Self, sqlx::Error>;
}

macro_rules! exact_tuple {
    ($($ty:ident:$index:tt),*) => {
        impl<$($ty: ExactColumn),*> ExactRow for ($($ty,)*) {
            fn read(row: &PgRow) -> Result<Self, sqlx::Error> { Ok(($($ty::read(row, $index)?,)*)) }
        }
    };
}
exact_tuple!(A:0, B:1);
exact_tuple!(A:0, B:1, C:2);
exact_tuple!(A:0, B:1, C:2, D:3);

pub(crate) struct ExactQuery<'q, T> {
    query: sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments>,
    output: std::marker::PhantomData<T>,
}

pub(crate) fn query_as<'q, T: ExactRow>(sql: impl sqlx::SqlSafeStr) -> ExactQuery<'q, T> {
    ExactQuery { query: sqlx::query(sql), output: std::marker::PhantomData }
}

impl<'q, T: ExactRow + Send + Unpin> ExactQuery<'q, T> {
    pub fn bind<'t, V: sqlx::Encode<'t, Postgres> + Type<Postgres>>(self, value: V) -> Self {
        Self { query: self.query.bind(value), output: self.output }
    }

    pub async fn fetch_all<'e, 'c: 'e, E>(self, executor: E) -> Result<Vec<T>, sqlx::Error>
    where 'q: 'e, T: 'e, E: 'e + sqlx::Executor<'c, Database = Postgres> {
        self.query.try_map(|row| T::read(&row)).fetch_all(executor).await
    }
}

pub(crate) fn read(row: &PgRow, column: &str) -> Result<Decimal, sqlx::Error> {
    row.try_get::<StoredDecimal, _>(column).map(|value| value.0)
}

pub(crate) fn read_optional(row: &PgRow, column: &str) -> Result<Option<Decimal>, sqlx::Error> {
    row.try_get::<Option<StoredDecimal>, _>(column).map(|value| value.map(|value| value.0))
}

fn decode_numeric(bytes: &[u8]) -> Result<Decimal, String> {
    if bytes.len() < 8 { return Err("Truncated PostgreSQL numeric".into()); }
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
    let Some(first) = digits.iter().position(|digit| *digit != 0) else { return Ok(Decimal::ZERO); };
    let last = digits.iter().rposition(|digit| *digit != 0).ok_or("Missing numeric digit")?;
    let first_weight = weight - first as i32;
    let last_weight = weight - last as i32;
    if first_weight > 7 || last_weight < -7 {
        return Err("Stored numeric cannot be represented exactly as Decimal".into());
    }
    let coefficient = digits[first..=last].iter().fold(BigInt::zero(), |value, digit| value * 10_000 + *digit);
    let mut exact = if last_weight >= 0 {
        BigRational::from_integer(coefficient * BigInt::from(10_000).pow(last_weight as u32))
    } else {
        BigRational::new(coefficient, BigInt::from(10_000).pow((-last_weight) as u32))
    };
    if sign == 0x4000 { exact = -exact; }
    let mut decimal = super::money_calculation::exact_decimal(&exact)?;
    if scale <= 28 {
        let original = decimal;
        decimal.rescale(u32::from(scale));
        if decimal != original { return Err("Stored numeric scale loses precision".into()); }
    }
    Ok(decimal)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numeric(weight: i16, scale: u16, digits: &[u16]) -> Vec<u8> {
        [digits.len() as u16, weight as u16, 0, scale].into_iter()
            .chain(digits.iter().copied()).flat_map(u16::to_be_bytes).collect()
    }

    #[test]
    fn stored_money_rejects_inexact_aggregate() {
        assert!(decode_numeric(&numeric(6, 2, &[792, 2816, 2514, 2643, 3759, 3543, 9503, 3600])).is_err());
        let exact = decode_numeric(&numeric(6, 2, &[792, 2816, 2514, 2643, 3759, 3543, 9503, 3500])).unwrap();
        assert_eq!(exact, Decimal::from_str_exact("792281625142643375935439503.35").unwrap());
    }

    #[test]
    fn stored_money_rejects_underflow_and_invalid_digits() {
        assert!(decode_numeric(&numeric(-8, 32, &[1])).is_err());
        assert!(decode_numeric(&numeric(0, 0, &[10_000])).is_err());
        assert!(decode_numeric(&[0, 0, 0]).is_err());
        assert_eq!(decode_numeric(&numeric(0, 2, &[12, 5000])).unwrap().to_string(), "12.50");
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
        assert_eq!(decode_numeric(&numeric(-7, 28, &[1])).unwrap(), Decimal::from_i128_with_scale(1, 28));
    }
}

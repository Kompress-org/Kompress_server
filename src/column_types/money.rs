use common::proto::komp_ac::table_definition::MoneyRounding;
use rust_decimal::Decimal;
use rusty_money::{Money, Round, iso};
use tonic::Status;

/// The canonical decimal parser and currency validator live in `common` so the
/// client rejects exactly what this server rejects.
pub use common::decimal::parse_decimal_exact;
pub use common::money::require_iso_currency_code;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IsoMoney(Money<'static, iso::Currency>);

impl IsoMoney {
    pub fn from_decimal(amount: Decimal, currency: &'static iso::Currency) -> Self {
        Self(Money::from_decimal(amount, currency))
    }

    pub fn amount(&self) -> &Decimal { self.0.amount() }
    pub fn currency(&self) -> &'static iso::Currency { self.0.currency() }
    pub fn is_zero(&self) -> bool { self.0.is_zero() }
    pub fn abs(&self) -> Self { Self(self.0.abs()) }
    pub fn negated(&self) -> Self { Self::from_decimal(-*self.amount(), self.currency()) }
    pub fn round(&self, digits: u32, strategy: Round) -> Self {
        Self(self.0.round(digits, strategy))
    }
    pub fn mul(&self, scalar: Decimal) -> Result<Self, String> {
        MoneyCalculation::from(*self).mul(scalar)?.finish(MoneyRounding::None)
    }
    pub fn eq(&self, other: &Self) -> Result<bool, String> { self.0.eq(&other.0).map_err(|e| e.to_string()) }
    pub fn gt(&self, other: &Self) -> Result<bool, String> { self.0.gt(&other.0).map_err(|e| e.to_string()) }
    pub fn gte(&self, other: &Self) -> Result<bool, String> { self.0.gte(&other.0).map_err(|e| e.to_string()) }
    pub fn lt(&self, other: &Self) -> Result<bool, String> { self.0.lt(&other.0).map_err(|e| e.to_string()) }
    pub fn lte(&self, other: &Self) -> Result<bool, String> { self.0.lte(&other.0).map_err(|e| e.to_string()) }
}

pub fn money_from_decimal(amount: Decimal, currency_code: &str) -> Result<IsoMoney, String> {
    Ok(IsoMoney::from_decimal(amount, require_iso_currency_code(currency_code)?))
}

pub fn money_from_strings(currency_code: String, amount: String) -> Result<IsoMoney, String> {
    money_from_decimal(parse_decimal_exact(&amount)?, &currency_code)
}

pub fn add_money(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, String> {
    MoneyCalculation::from(left).add(MoneyCalculation::from(right))?.finish(MoneyRounding::None)
}

pub fn subtract_money(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, String> {
    MoneyCalculation::from(left).sub(MoneyCalculation::from(right))?.finish(MoneyRounding::None)
}

pub fn divide_money(money: IsoMoney, scalar: Decimal) -> Result<IsoMoney, String> {
    MoneyCalculation::from(money).div(scalar)?.finish(MoneyRounding::None)
}

pub use super::money_calculation::MoneyCalculation;

pub fn normalize_currency_code(currency_code: &str) -> Result<String, Status> {
    require_iso_currency_code(currency_code)
        .map(|currency| currency.iso_alpha_code.to_string())
        .map_err(Status::invalid_argument)
}

pub(crate) fn validate_money_input(
    data: &crate::catalog::shared::row_data::PhysicalRow<prost_types::Value>,
    columns: &[crate::catalog::shared::column_mapping::TableColumnMapping],
) -> Result<(), Status> {
    use prost_types::value::Kind;

    for column in columns.iter().filter(|column| column.field_type.eq_ignore_ascii_case("money")) {
        let Some(value) = data.get(&column.physical_name) else { continue; };
        match value.kind.as_ref() {
            None | Some(Kind::NullValue(_)) => {}
            Some(Kind::StringValue(value)) if value.is_empty() => {}
            Some(Kind::StringValue(value)) => {
                parse_decimal_exact(value).map_err(|_| Status::invalid_argument(format!(
                    "Invalid decimal string format for column '{}': {}", column.display_name, value,
                )))?;
            }
            _ => return Err(Status::invalid_argument(format!(
                "Expected a string representation for decimal column '{}', but received a different type.",
                column.display_name,
            ))),
        }
    }
    Ok(())
}

pub fn round_money(money: IsoMoney, rounding: MoneyRounding) -> IsoMoney {
    match rounding {
        MoneyRounding::None => money,
        MoneyRounding::HalfUp => money.round(money.currency().exponent, Round::HalfUp),
    }
}

pub fn read_rounding(row: &sqlx::postgres::PgRow, column: &str) -> Result<MoneyRounding, sqlx::Error> {
    use sqlx::Row;
    row.try_get::<String, _>(column)?.parse().map_err(|error| sqlx::Error::ColumnDecode {
        index: column.to_string(),
        source: Box::new(error),
    })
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
        let max = IsoMoney::from_decimal(Decimal::MAX, iso::EUR);
        let min = IsoMoney::from_decimal(Decimal::MIN, iso::EUR);
        let one = IsoMoney::from_decimal(Decimal::ONE, iso::EUR);

        assert!(catch_unwind(AssertUnwindSafe(|| add_money(max, one))).is_ok());
        assert!(add_money(max, one).is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| subtract_money(min, one))).is_ok());
        assert!(subtract_money(min, one).is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| divide_money(max, dec!(0.1)))).is_ok());
        assert!(divide_money(max, dec!(0.1)).is_err());
        assert!(divide_money(one, Decimal::ZERO).is_err());
    }

    #[test]
    fn repeating_division_requires_an_explicit_rounding_boundary() {
        let ten = IsoMoney::from_decimal(dec!(10), iso::EUR);
        assert!(divide_money(ten, dec!(3)).is_err());
        let result = MoneyCalculation::from(ten).div(dec!(3)).unwrap()
            .finish(MoneyRounding::HalfUp).unwrap();
        assert_eq!(*result.amount(), dec!(3.33));
    }

    #[test]
    fn checked_money_wrappers_reject_currency_mismatch() {
        let eur = IsoMoney::from_decimal(Decimal::ONE, iso::EUR);
        let usd = IsoMoney::from_decimal(Decimal::ONE, iso::USD);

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
            let left = IsoMoney::from_decimal(left_amount, iso::EUR);
            let right = IsoMoney::from_decimal(right_amount, iso::EUR);

            assert_eq!(
                *add_money(left, right).unwrap().amount(),
                Decimal::from_i128_with_scale(left_amount.mantissa() + right_amount.mantissa(), scale)
            );
            assert_eq!(
                *subtract_money(left, right).unwrap().amount(),
                Decimal::from_i128_with_scale(left_amount.mantissa() - right_amount.mantissa(), scale)
            );
        }
    }

    #[test]
    fn rounding_extreme_values_never_changes_currency_or_panics() {
        for amount in [Decimal::MIN, Decimal::MAX, Decimal::ZERO] {
            for currency in [iso::EUR, iso::JPY, iso::KWD] {
                let money = IsoMoney::from_decimal(amount, currency);
                let rounded = catch_unwind(AssertUnwindSafe(|| {
                    round_money(money, MoneyRounding::HalfUp)
                }))
                .expect("rounding must not panic");
                assert_eq!(rounded.currency(), currency);
            }
        }
    }
}

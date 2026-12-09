use common::proto::kompress::table_definition::MoneyRounding;
use rust_decimal::Decimal;
use tonic::Status;
pub use common::iso_money::*;

pub fn read_money_proto(value: Option<&common::proto::kompress::common::Money>) -> Result<IsoMoney, Status> {
    money_from_proto(value.ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-47a3cace7148"))?)
        .map_err(Status::invalid_argument)
}

/// Parses a required protobuf money value that must be in `currency`.
pub fn read_money_proto_in(
    value: Option<&common::proto::kompress::common::Money>,
    currency: &str,
) -> Result<IsoMoney, Status> {
    let value = value.ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-47a3cace7148"))?;
    money_from_proto_in(value, currency).map_err(Status::invalid_argument)
}

pub fn read_optional_money_proto(value: Option<&common::proto::kompress::common::Money>) -> Result<Option<IsoMoney>, Status> {
    optional_money_from_proto(value).map_err(Status::invalid_argument)
}

pub fn money(value: &str, currency: &str) -> Result<IsoMoney, Status> {
    money_from_strings(currency, value).map_err(Status::invalid_argument)
}

pub fn zero(currency: &str) -> Result<IsoMoney, Status> {
    money_from_decimal(Decimal::ZERO, currency).map_err(Status::invalid_argument)
}

pub fn sum(currency: &str, values: impl IntoIterator<Item = IsoMoney>) -> Result<IsoMoney, Status> {
    values.into_iter().try_fold(zero(currency)?, add)
}

pub fn add(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, Status> {
    left.add(right).map_err(crate::error::money)
}

pub fn subtract(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, Status> {
    left.sub(right).map_err(crate::error::money)
}

/// Whether two values in a currency have exactly the same amount.
pub fn same(left: &IsoMoney, right: &IsoMoney) -> Result<bool, Status> {
    left.eq(right).map_err(crate::error::money)
}

/// The `Money::allocate` share of a money weight: its whole minor units.
pub fn money_share(weight: IsoMoney) -> Result<u32, Status> {
    weight
        .round(weight.currency().exponent, rusty_money::Round::HalfUp)
        .try_to_minor_units()
        .ok()
        .and_then(|units| u32::try_from(units).ok())
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-092523dac10c"))
}

/// The `Money::allocate` share of a quantity or ratio weight, in thousandths.
pub fn quantity_share(weight: Decimal) -> Result<u32, Status> {
    weight
        .checked_mul(Decimal::ONE_THOUSAND)
        .and_then(|thousandths| u32::try_from(thousandths.round()).ok())
        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-092523dac10c"))
}

pub fn normalize_currency_code(currency_code: &str) -> Result<String, Status> {
    require_iso_currency_code(currency_code)
        .map(|currency| currency.iso_alpha_code.to_string())
        .map_err(Status::invalid_argument)
}

pub(crate) fn validate_money_input(
    data: &crate::catalog::shared::row_data::PhysicalRow<crate::catalog::shared::cell::Cell>,
    columns: &[crate::catalog::shared::column_mapping::TableColumnMapping],
) -> Result<(), Status> {
    for column in columns
        .iter()
        .filter(|column| column.field_type.is_money())
    {
        if let Some(value) = data.get(&column.physical_name) {
            column_money(value, column)?;
        }
    }
    Ok(())
}

/// A money column's value, rounded as the column rounds: money in the column's
/// currency, or nothing.
pub(crate) fn column_money(
    value: &crate::catalog::shared::cell::Cell,
    column: &crate::catalog::shared::column_mapping::TableColumnMapping,
) -> Result<Option<IsoMoney>, Status> {
    use crate::catalog::shared::cell::Cell;

    // The row's currency column or source decides this one: checked when the
    // row's currency is settled, once its links are known.
    if column.row_currency.is_row_money() {
        return match value {
            value if value.is_empty() => Ok(None),
            Cell::Money(money) => Ok(Some(round_money(*money, column.rounding))),
            _ => Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-cell-expected-money",
                &[("v0", column.display_name.clone())],
            )),
        };
    }
    let currency = column.currency.as_deref().ok_or_else(|| {
        crate::error::internal(format!(
            "MONEY column '{}' is missing its currency",
            column.display_name
        ))
    })?;
    match value {
        value if value.is_empty() => Ok(None),
        Cell::Money(money) if money.currency().iso_alpha_code == currency => {
            Ok(Some(round_money(*money, column.rounding)))
        }
        Cell::Money(money) => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-cell-money-currency",
            &[
                ("v0", column.display_name.clone()),
                ("v1", currency.to_string()),
                ("v2", money.currency().iso_alpha_code.to_string()),
            ],
        )),
        _ => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-cell-expected-money",
            &[("v0", column.display_name.clone())],
        )),
    }
}

pub fn read_rounding(
    row: &sqlx::postgres::PgRow,
    column: &str,
) -> Result<MoneyRounding, sqlx::Error> {
    use sqlx::Row;
    row.try_get::<String, _>(column)?
        .parse()
        .map_err(|error| sqlx::Error::ColumnDecode {
            index: column.to_string(),
            source: Box::new(error),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use rusty_money::iso;
    use rust_decimal_macros::dec;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    #[test]
    fn allocation_shares_count_minor_units_and_thousandths() {
        let eur = |amount| money_from_decimal(amount, "EUR").unwrap();
        assert_eq!(money_share(eur(dec!(1234.56))).unwrap(), 123456);
        assert_eq!(money_share(eur(dec!(0.005))).unwrap(), 1);
        assert_eq!(money_share(eur(dec!(0))).unwrap(), 0);
        assert!(money_share(eur(dec!(-1))).is_err());
        assert!(money_share(eur(dec!(42949673))).is_err());
        assert_eq!(quantity_share(dec!(0.25)).unwrap(), 250);
        assert_eq!(quantity_share(dec!(2.5)).unwrap(), 2500);
        assert!(quantity_share(dec!(-0.25)).is_err());
        assert!(quantity_share(dec!(4294968)).is_err());
    }

    #[test]
    fn native_money_signs_and_comparison_keep_currency_checks() {
        let negative = money_from_decimal(dec!(-1), "EUR").unwrap();
        let zero = money_from_decimal(Decimal::ZERO, "EUR").unwrap();
        let positive = money_from_decimal(dec!(1), "EUR").unwrap();
        assert!(negative.is_negative() && !negative.is_positive());
        assert!(positive.is_positive() && !positive.is_negative());
        assert!(!zero.is_positive() && !zero.is_negative());
        assert_eq!(
            negative.compare(&positive).unwrap(),
            std::cmp::Ordering::Less
        );
        assert_eq!(
            positive.compare(&positive).unwrap(),
            std::cmp::Ordering::Equal
        );
        assert_eq!(
            positive.compare(&negative).unwrap(),
            std::cmp::Ordering::Greater
        );
        assert!(
            positive
                .compare(&money_from_decimal(dec!(1), "USD").unwrap())
                .is_err()
        );
    }

    #[test]
    fn native_money_allocation_distributes_indivisible_cents() {
        let total = money_from_decimal(dec!(0.03), "EUR").unwrap();
        let allocated = total.allocate(vec![1, 1]).unwrap();
        assert_eq!(*allocated[0].amount(), dec!(0.02));
        assert_eq!(*allocated[1].amount(), dec!(0.01));
        let zero_weight = total.allocate(vec![0, 1, 1]).unwrap();
        assert!(zero_weight[0].is_zero());
        assert_eq!(&zero_weight[1..], allocated.as_slice());
    }

    #[test]
    fn native_money_allocation_preserves_signed_totals_and_currency_precision() {
        for (currency, amount) in [("EUR", dec!(0.03)), ("JPY", dec!(3)), ("KWD", dec!(0.003))] {
            for sign in [Decimal::ONE, Decimal::NEGATIVE_ONE, Decimal::ZERO] {
                let total = money_from_decimal(amount * sign, currency).unwrap();
                for parts in [
                    total.allocate(vec![1, 1]).unwrap(),
                    total.allocate(vec![1, 1, 1]).unwrap(),
                    total.allocate(vec![1, 2, 3]).unwrap(),
                ] {
                    let mut sum = money_from_decimal(Decimal::ZERO, currency).unwrap();
                    for part in parts {
                        assert_eq!(part.currency(), total.currency());
                        assert!(part.is_zero() || part.is_positive() == total.is_positive());
                        sum = sum.add(part).unwrap();
                    }
                    assert_eq!(sum, total);
                }
            }
        }
    }

    #[test]
    fn money_allocation_floors_fractional_minor_units_and_rejects_invalid_weights() {
        for (currency, amount, _) in [
            ("EUR", dec!(0.015), dec!(0.01)),
            ("EUR", dec!(-0.015), dec!(-0.02)),
            ("JPY", dec!(0.5), dec!(0)),
            ("JPY", dec!(-0.5), dec!(-1)),
            ("KWD", dec!(0.0005), dec!(0)),
            ("KWD", dec!(-0.0005), dec!(-0.001)),
        ] {
            let money = money_from_decimal(amount, currency).unwrap();
            let parts = money.allocate(vec![1, 1]).unwrap();
            assert_eq!(
                parts.iter().map(|part| *part.amount()).sum::<Decimal>(),
                amount.round_dp_with_strategy(
                    common::money::require_iso_currency_code(currency)
                        .unwrap()
                        .exponent,
                    rust_decimal::RoundingStrategy::ToNegativeInfinity,
                )
            );
        }
        let cent = money_from_decimal(dec!(0.01), "EUR").unwrap();
        assert!(cent.allocate(Vec::new()).is_err());
        assert!(cent.allocate(vec![0, 0]).is_err());
    }

    #[test]
    fn native_money_allocation_handles_extreme_totals_without_panicking() {
        for amount in [Decimal::MIN, Decimal::MAX] {
            let money = money_from_decimal(amount, "JPY").unwrap();
            let parts = money.allocate(vec![1, 1]).unwrap();
            assert_eq!(
                parts.iter().map(|part| *part.amount()).sum::<Decimal>(),
                amount
            );
        }
        for amount in [Decimal::MIN, Decimal::MAX] {
            let money = money_from_decimal(amount, "EUR").unwrap();
            assert_eq!(money.allocate(vec![1, 1]), Err(rusty_money::MoneyError::Overflow));
        }
    }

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
                money_from_strings("EUR", amount).is_err(),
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
            let money = money_from_strings("EUR", &amount.to_string()).unwrap();
            assert_eq!(*money.amount(), amount);
            assert_eq!(money.currency(), iso::EUR);
        }
    }

    #[test]
    fn native_money_arithmetic_returns_overflow_errors() {
        let max = IsoMoney::from_decimal(Decimal::MAX, iso::EUR);
        let min = IsoMoney::from_decimal(Decimal::MIN, iso::EUR);
        let one = IsoMoney::from_decimal(Decimal::ONE, iso::EUR);

        assert!(catch_unwind(AssertUnwindSafe(|| max.add(one))).is_ok());
        assert!(max.add(one).is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| min.sub(one))).is_ok());
        assert!(min.sub(one).is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| max.div(dec!(0.1)))).is_ok());
        assert!(max.div(dec!(0.1)).is_err());
        assert!(one.div(Decimal::ZERO).is_err());
    }

    #[test]
    fn repeating_division_keeps_decimal_precision_until_rounding() {
        let ten = IsoMoney::from_decimal(dec!(10), iso::EUR);
        assert_eq!(*ten.div(dec!(3)).unwrap().amount(), dec!(3.3333333333333333333333333333));
        let result = ten
            .div(dec!(3))
            .unwrap()
            .round(ten.currency().exponent, rusty_money::Round::HalfUp);
        assert_eq!(*result.amount(), dec!(3.33));
    }

    #[test]
    fn native_money_arithmetic_rejects_currency_mismatch() {
        let eur = IsoMoney::from_decimal(Decimal::ONE, iso::EUR);
        let usd = IsoMoney::from_decimal(Decimal::ONE, iso::USD);

        assert!(eur.add(usd).is_err());
        assert!(eur.sub(usd).is_err());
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
                *left.add(right).unwrap().amount(),
                Decimal::from_i128_with_scale(
                    left_amount.mantissa() + right_amount.mantissa(),
                    scale
                )
            );
            assert_eq!(
                *left.sub(right).unwrap().amount(),
                Decimal::from_i128_with_scale(
                    left_amount.mantissa() - right_amount.mantissa(),
                    scale
                )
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

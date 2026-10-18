use common::proto::komp_ac::table_definition::MoneyRounding;
use rust_decimal::Decimal;
use tonic::Status;
pub use common::iso_money::*;

pub fn to_shares(weights: &[Decimal]) -> Result<Vec<u32>, Status> {
    use num_bigint::BigUint;
    use num_traits::{ToPrimitive, Zero};

    if weights.iter().any(|weight| weight.is_sign_negative() && !weight.is_zero()) {
        return Err(Status::invalid_argument("Allocation weights must be nonnegative"));
    }
    let scale = weights.iter().map(Decimal::scale).max().unwrap_or_default();
    let mut shares = weights
        .iter()
        .map(|weight| {
            BigUint::from(weight.mantissa().unsigned_abs())
                * BigUint::from(10u32).pow(scale - weight.scale())
        })
        .collect::<Vec<_>>();
    let mut divisor = BigUint::zero();
    for share in &shares {
        let mut other = share.clone();
        while !other.is_zero() {
            let remainder = &divisor % &other;
            divisor = other;
            other = remainder;
        }
    }
    if divisor.is_zero() {
        return Err(Status::invalid_argument("Allocation requires a positive weight"));
    }
    for share in &mut shares {
        *share /= &divisor;
    }
    let maximum = shares.iter().max().expect("positive allocation weight");
    let limit = BigUint::from(u32::MAX);
    shares
        .iter()
        .map(|share| {
            let scaled = if maximum > &limit {
                (share * &limit + maximum / 2u32) / maximum
            } else {
                share.clone()
            };
            scaled
                .to_u32()
                .map(|value| if share.is_zero() { 0 } else { value.max(1) })
                .ok_or_else(|| Status::out_of_range("Allocation share exceeds u32 range"))
        })
        .collect()
}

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

    for column in columns
        .iter()
        .filter(|column| column.field_type.eq_ignore_ascii_case("money"))
    {
        let Some(value) = data.get(&column.physical_name) else {
            continue;
        };
        match value.kind.as_ref() {
            None | Some(Kind::NullValue(_)) => {}
            Some(Kind::StringValue(value)) if value.is_empty() => {}
            Some(Kind::StringValue(value)) => {
                parse_decimal_exact(value).map_err(|_| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-3e28119d088b",
                        &[
                            ("v0", format!("{}", column.display_name)),
                            ("v1", format!("{}", value)),
                        ],
                    )
                })?;
            }
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-696d4792dd1f",
                    &[("v0", format!("{}", column.display_name))],
                ));
            }
        }
    }
    Ok(())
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
    fn allocation_shares_preserve_fractional_proportions() {
        assert_eq!(to_shares(&[dec!(0.25), dec!(0.75)]).unwrap(), vec![1, 3]);
        assert_eq!(to_shares(&[dec!(1.5), dec!(2.5)]).unwrap(), vec![3, 5]);
        assert_eq!(to_shares(&[dec!(0), dec!(1), dec!(1)]).unwrap(), vec![0, 1, 1]);
        assert_eq!(to_shares(&[dec!(4294967296), dec!(8589934592)]).unwrap(), vec![1, 2]);
        assert_eq!(
            to_shares(&[dec!(4294967296), dec!(4294967295)]).unwrap(),
            vec![u32::MAX, u32::MAX - 1]
        );
        assert_eq!(
            to_shares(&[Decimal::MAX, dec!(0.0000000000000000000000000001)]).unwrap(),
            vec![u32::MAX, 1]
        );
        assert!(to_shares(&[dec!(-1), dec!(2)]).is_err());
        assert!(to_shares(&[Decimal::ZERO]).is_err());
        assert!(to_shares(&[]).is_err());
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
    fn native_money_allocation_accepts_large_integer_currencies_without_panicking() {
        for amount in [Decimal::MIN, Decimal::MAX] {
            let money = money_from_decimal(amount, "JPY").unwrap();
            let parts = money.allocate(vec![1, 1]).unwrap();
            assert_eq!(
                parts.iter().map(|part| *part.amount()).sum::<Decimal>(),
                amount
            );
        }
        let money = money_from_decimal(Decimal::MAX, "EUR").unwrap();
        let parts = money.allocate(vec![1, 1]).unwrap();
        assert_eq!(
            parts.iter().map(|part| *part.amount()).sum::<Decimal>(),
            Decimal::MAX
        );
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

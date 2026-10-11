use common::proto::komp_ac::table_definition::MoneyRounding;
use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{ToPrimitive, Zero};
use rust_decimal::Decimal;
use rusty_money::{Exchange, ExchangeRate, Money, MoneyError, Round, iso};
use tonic::Status;

/// The canonical decimal parser and currency validator live in `common` so the
/// client rejects exactly what this server rejects.
pub use common::decimal::parse_decimal_exact;
pub use common::money::require_iso_currency_code;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IsoMoney(Money<'static, iso::Currency>);

pub type IsoExchange = Exchange<'static, iso::Currency>;
pub type IsoExchangeRate = ExchangeRate<'static, iso::Currency>;

impl IsoMoney {
    pub fn from_decimal(amount: Decimal, currency: &'static iso::Currency) -> Self {
        Self(Money::from_decimal(amount, currency))
    }

    pub fn amount(&self) -> &Decimal { self.0.amount() }
    pub fn currency(&self) -> &'static iso::Currency { self.0.currency() }
    pub fn is_zero(&self) -> bool { self.0.is_zero() }
    pub fn is_positive(&self) -> bool { self.0.is_positive() }
    pub fn is_negative(&self) -> bool { self.0.is_negative() }
    pub fn abs(&self) -> Self { Self(self.0.abs()) }
    pub fn negated(&self) -> Self { Self(-self.0) }
    pub fn round(&self, digits: u32, strategy: Round) -> Self {
        Self(self.0.round(digits, strategy))
    }
    pub fn add(&self, other: Self) -> Result<Self, String> {
        if self.currency() == other.currency() {
            self.amount().checked_add(*other.amount()).ok_or_else(|| MoneyError::Overflow.to_string())?;
        }
        self.0.add(other.0).map(Self).map_err(|error| error.to_string())
    }
    pub fn sub(&self, other: Self) -> Result<Self, String> {
        if self.currency() == other.currency() {
            self.amount().checked_sub(*other.amount()).ok_or_else(|| MoneyError::Overflow.to_string())?;
        }
        self.0.sub(other.0).map(Self).map_err(|error| error.to_string())
    }
    pub fn mul(&self, scalar: Decimal) -> Result<Self, String> {
        self.0.mul(scalar).map(Self).map_err(|error| error.to_string())
    }
    pub fn div(&self, scalar: Decimal) -> Result<Self, String> {
        if scalar.is_zero() { return Err(MoneyError::DivisionByZero.to_string()); }
        self.amount().checked_div(scalar).ok_or_else(|| MoneyError::Overflow.to_string())?;
        self.0.div(scalar).map(Self).map_err(|error| error.to_string())
    }
    pub fn compare(&self, other: &Self) -> Result<std::cmp::Ordering, String> {
        self.0.compare(&other.0).map_err(|error| error.to_string())
    }

    pub fn min(&self, other: Self) -> Result<Self, String> {
        Ok(if self.lte(&other)? { *self } else { other })
    }
    pub fn max(&self, other: Self) -> Result<Self, String> {
        Ok(if self.gte(&other)? { *self } else { other })
    }
    pub fn clamp(&self, minimum: Self, maximum: Self) -> Result<Self, String> {
        if minimum.gt(&maximum)? { return Err("Invalid money bounds".into()); }
        self.max(minimum)?.min(maximum)
    }

    /// Splits whole minor units equally, using rusty-money's remainder order.
    pub fn split(&self, count: u32) -> Result<Vec<Self>, String> {
        if count == 0 { return Err(MoneyError::InvalidRatio.to_string()); }
        let minor = self.allocation_minor_units()?;
        let count_decimal = Decimal::from(count);
        minor.abs().checked_add(count_decimal).ok_or("Money split exceeds Decimal range")?;
        let base = minor.checked_div(count_decimal)
            .ok_or("Money split exceeds Decimal range")?.floor();
        base.checked_mul(count_decimal).ok_or("Money split exceeds Decimal range")?;
        base.checked_add(Decimal::ONE).ok_or("Money split exceeds Decimal range")?;
        let parts = self.0.split(count).map_err(|error| error.to_string())?;
        self.allocated_parts(parts)
    }

    /// Allocates whole minor units by relative weights; zero weights receive nothing.
    pub fn allocate(&self, shares: Vec<u32>) -> Result<Vec<Self>, String> {
        let positive = shares.iter().copied().filter(|share| *share > 0).collect::<Vec<_>>();
        if positive.is_empty() { return Err(MoneyError::InvalidRatio.to_string()); }
        positive.iter().try_fold(0_u64, |sum, share| sum.checked_add(u64::from(*share)))
            .ok_or("Money allocation weights exceed u64 range")?;
        let minor = self.allocation_minor_units()?;
        let largest = positive.iter().copied().max().unwrap();
        minor.checked_mul(Decimal::from(largest)).ok_or("Money allocation exceeds Decimal range")?;
        minor.abs().checked_add(Decimal::from(positive.len() as u64))
            .ok_or("Money allocation exceeds Decimal range")?;
        let parts = self.0.allocate(positive).map_err(|error| error.to_string())?;
        let mut allocated = self.allocated_parts(parts)?.into_iter();
        shares.into_iter().map(|share| {
            if share == 0 {
                Ok(Self::from_decimal(Decimal::ZERO, self.currency()))
            } else {
                allocated.next().ok_or_else(|| "Money allocation returned too few shares".to_string())
            }
        }).collect()
    }

    /// Converts decimal ratios to exact native weights before allocating money.
    pub fn allocate_decimal(&self, shares: Vec<Decimal>) -> Result<Vec<Self>, String> {
        if shares.iter().any(|share| *share < Decimal::ZERO) {
            return Err(MoneyError::InvalidRatio.to_string());
        }
        let shares = shares.into_iter().map(|share| share.normalize()).collect::<Vec<_>>();
        let scale = shares.iter().map(Decimal::scale).max().unwrap_or(0);
        let shares = shares.iter().map(|share| {
            BigInt::from(share.mantissa()) * BigInt::from(10).pow(scale - share.scale())
        }).collect::<Vec<_>>();
        let mut divisor = shares.iter().find(|share| !share.is_zero()).cloned()
            .ok_or_else(|| MoneyError::InvalidRatio.to_string())?;
        for share in shares.iter().filter(|share| !share.is_zero()) {
            let reduced = BigRational::new(divisor.clone(), share.clone());
            divisor /= reduced.numer();
        }
        let shares = shares.into_iter().map(|share| {
            (share / &divisor).to_u32().ok_or_else(|| "Allocation ratio exceeds rusty-money's u32 weight range".to_string())
        }).collect::<Result<Vec<_>, _>>()?;
        self.allocate(shares)
    }

    fn allocation_minor_units(&self) -> Result<Decimal, String> {
        let factor = Decimal::from(10_u64.pow(self.currency().exponent));
        let minor = self.amount().checked_mul(factor).ok_or("Money allocation exceeds Decimal range")?;
        if !minor.fract().is_zero() {
            return Err("Money allocation requires whole minor units; select rounding first".into());
        }
        Ok(minor)
    }

    fn allocated_parts(&self, parts: Vec<Money<'static, iso::Currency>>) -> Result<Vec<Self>, String> {
        let parts = parts.into_iter().map(Self).collect::<Vec<_>>();
        let total = parts.iter().try_fold(Self::from_decimal(Decimal::ZERO, self.currency()), |total, part| {
            add_money(total, *part)
        })?;
        if total != *self {
            return Err("Money allocation did not preserve the original total".into());
        }
        Ok(parts)
    }

    /// Applies a native decimal exchange rate without implicit currency rounding.
    pub fn convert_with_rate(&self, rate: &IsoExchangeRate) -> Result<Self, String> {
        self.validate_exchange_rate(rate)?;
        rate.convert(&self.0).map(Self).map_err(|error| error.to_string())
    }

    pub fn exchange_to(&self, target: &'static iso::Currency, exchange: &IsoExchange) -> Result<Self, String> {
        let rate = exchange.get_rate(self.currency(), target)
            .ok_or_else(|| MoneyError::InvalidCurrency.to_string())?;
        self.validate_exchange_rate(&rate)?;
        self.0.exchange_to(target, exchange).map(Self).map_err(|error| error.to_string())
    }

    fn validate_exchange_rate(&self, rate: &IsoExchangeRate) -> Result<(), String> {
        let unit = Money::from_decimal(Decimal::ONE, self.currency());
        let multiplier = rate.convert(&unit).map_err(|error| error.to_string())?;
        self.0.mul(*multiplier.amount()).map(|_| ()).map_err(|error| error.to_string())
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
    left.add(right)
}

pub fn subtract_money(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, String> {
    left.sub(right)
}

pub fn divide_money(money: IsoMoney, scalar: Decimal) -> Result<IsoMoney, String> {
    money.div(scalar)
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
                parse_decimal_exact(value).map_err(|_| crate::i18n::status_args(tonic::Code::InvalidArgument, "server-template-3e28119d088b", &[("v0", format!("{}", column.display_name)), ("v1", format!("{}", value))]))?;
            }
            _ => return Err(crate::i18n::status_args(tonic::Code::InvalidArgument, "server-template-696d4792dd1f", &[("v0", format!("{}", column.display_name))])),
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
    fn native_money_signs_and_comparison_keep_currency_checks() {
        let negative = money_from_decimal(dec!(-1), "EUR").unwrap();
        let zero = money_from_decimal(Decimal::ZERO, "EUR").unwrap();
        let positive = money_from_decimal(dec!(1), "EUR").unwrap();
        assert!(negative.is_negative() && !negative.is_positive());
        assert!(positive.is_positive() && !positive.is_negative());
        assert!(!zero.is_positive() && !zero.is_negative());
        assert_eq!(negative.compare(&positive).unwrap(), std::cmp::Ordering::Less);
        assert_eq!(positive.compare(&positive).unwrap(), std::cmp::Ordering::Equal);
        assert_eq!(positive.compare(&negative).unwrap(), std::cmp::Ordering::Greater);
        assert!(positive.compare(&money_from_decimal(dec!(1), "USD").unwrap()).is_err());
    }

    #[test]
    fn native_money_allocation_distributes_indivisible_cents() {
        let total = money_from_decimal(dec!(0.03), "EUR").unwrap();
        let allocated = total.allocate(vec![1, 1]).unwrap();
        assert_eq!(*allocated[0].amount(), dec!(0.02));
        assert_eq!(*allocated[1].amount(), dec!(0.01));
        assert_eq!(allocated, total.split(2).unwrap());
        let zero_weight = total.allocate(vec![0, 1, 1]).unwrap();
        assert!(zero_weight[0].is_zero());
        assert_eq!(&zero_weight[1..], allocated.as_slice());
        assert_eq!(total.allocate_decimal(vec![dec!(0.5), dec!(0.5)]).unwrap(), allocated);
        assert_eq!(total.allocate_decimal(vec![dec!(5000000000), dec!(5000000000)]).unwrap(), allocated);
        assert!(total.allocate_decimal(vec![dec!(-1), dec!(1)]).is_err());
        assert!(total.allocate_decimal(vec![dec!(0.0000000000000000000000000001), dec!(1)]).is_err());
    }

    #[test]
    fn native_money_allocation_preserves_signed_totals_and_currency_precision() {
        for (currency, amount) in [("EUR", dec!(0.03)), ("JPY", dec!(3)), ("KWD", dec!(0.003))] {
            for sign in [Decimal::ONE, Decimal::NEGATIVE_ONE, Decimal::ZERO] {
                let total = money_from_decimal(amount * sign, currency).unwrap();
                for parts in [total.split(2).unwrap(), total.split(3).unwrap(), total.allocate(vec![1, 2, 3]).unwrap()] {
                    let mut sum = money_from_decimal(Decimal::ZERO, currency).unwrap();
                    for part in parts {
                        assert_eq!(part.currency(), total.currency());
                        assert!(part.is_zero() || part.is_positive() == total.is_positive());
                        sum = add_money(sum, part).unwrap();
                    }
                    assert_eq!(sum, total);
                }
            }
        }
    }

    #[test]
    fn native_money_allocation_rejects_truncation_invalid_weights_and_overflow() {
        for (currency, amount) in [("EUR", dec!(0.015)), ("JPY", dec!(0.5)), ("KWD", dec!(0.0005))] {
            for sign in [Decimal::ONE, Decimal::NEGATIVE_ONE] {
                let money = money_from_decimal(amount * sign, currency).unwrap();
                assert!(money.split(2).is_err());
                assert!(money.allocate(vec![1, 1]).is_err());
            }
        }
        let cent = money_from_decimal(dec!(0.01), "EUR").unwrap();
        assert!(cent.split(0).is_err());
        assert!(cent.allocate(Vec::new()).is_err());
        assert!(cent.allocate(vec![0, 0]).is_err());
        for amount in [Decimal::MIN, Decimal::MAX] {
            for currency in ["EUR", "JPY"] {
                let money = money_from_decimal(amount, currency).unwrap();
                assert!(catch_unwind(AssertUnwindSafe(|| money.split(2))).unwrap().is_err());
                assert!(catch_unwind(AssertUnwindSafe(|| money.allocate(vec![1, 1]))).unwrap().is_err());
            }
        }
        let money = money_from_decimal(Decimal::MAX / dec!(1000), "EUR").unwrap();
        assert!(catch_unwind(AssertUnwindSafe(|| money.allocate(vec![u32::MAX, 1]))).unwrap().is_err());
    }

    #[test]
    fn native_money_exchange_supports_direct_rates_and_rate_replacement() {
        let money = money_from_decimal(dec!(10), "USD").unwrap();
        let rate = IsoExchangeRate::new(iso::USD, iso::EUR, dec!(0.85)).unwrap();
        let mut exchange = IsoExchange::new();
        assert!(money.exchange_to(iso::EUR, &exchange).is_err());
        exchange.set_rate(&rate);
        assert_eq!(exchange.get_rate(iso::USD, iso::EUR), Some(rate));
        let expected = money_from_decimal(dec!(8.5), "EUR").unwrap();
        assert_eq!(money.convert_with_rate(&rate).unwrap(), expected);
        assert_eq!(money.exchange_to(iso::EUR, &exchange).unwrap(), expected);
        let replacement = IsoExchangeRate::new(iso::USD, iso::EUR, dec!(0.9)).unwrap();
        exchange.set_rate(&replacement);
        assert_eq!(money.exchange_to(iso::EUR, &exchange).unwrap(), money_from_decimal(dec!(9), "EUR").unwrap());
        assert!(expected.convert_with_rate(&rate).is_err());
        assert!(exchange.get_rate(iso::EUR, iso::USD).is_none());
        assert!(expected.exchange_to(iso::USD, &exchange).is_err());
    }

    #[test]
    fn native_money_exchange_keeps_explicit_rounding_and_rejects_overflow() {
        let rate = IsoExchangeRate::new(iso::USD, iso::EUR, dec!(0.8515)).unwrap();
        let converted = money_from_decimal(dec!(0.01), "USD").unwrap().convert_with_rate(&rate).unwrap();
        assert_eq!(*converted.amount(), dec!(0.008515));
        assert_eq!(*round_money(converted, MoneyRounding::HalfUp).amount(), dec!(0.01));
        let rate = IsoExchangeRate::new(iso::USD, iso::EUR, dec!(2)).unwrap();
        let money = money_from_decimal(Decimal::MAX, "USD").unwrap();
        let mut exchange = IsoExchange::new();
        exchange.set_rate(&rate);
        assert!(catch_unwind(AssertUnwindSafe(|| money.convert_with_rate(&rate))).unwrap().is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| money.exchange_to(iso::EUR, &exchange))).unwrap().is_err());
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
    fn repeating_division_uses_native_decimal_precision_and_explicit_currency_rounding() {
        let ten = IsoMoney::from_decimal(dec!(10), iso::EUR);
        let native = Money::from_decimal(dec!(10), iso::EUR).div(dec!(3)).unwrap();
        assert_eq!(*divide_money(ten, dec!(3)).unwrap().amount(), *native.amount());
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

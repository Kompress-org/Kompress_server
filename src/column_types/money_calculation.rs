use common::proto::komp_ac::table_definition::MoneyRounding;
use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{Signed, ToPrimitive, Zero};
use rust_decimal::Decimal;
use rusty_money::iso;

use super::money::IsoMoney;

/// Currency-tagged exact intermediate; rounding happens only in `finish`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoneyCalculation {
    amount: BigRational,
    currency: &'static iso::Currency,
}

impl From<IsoMoney> for MoneyCalculation {
    fn from(money: IsoMoney) -> Self {
        Self {
            amount: rational(*money.amount()),
            currency: money.currency(),
        }
    }
}

impl MoneyCalculation {
    fn new(amount: BigRational, currency: &'static iso::Currency) -> Result<Self, String> {
        bounded(&amount)?;
        Ok(Self { amount, currency })
    }
    pub fn currency(&self) -> &'static iso::Currency {
        self.currency
    }
    pub fn is_zero(&self) -> bool {
        self.amount.is_zero()
    }
    pub fn is_positive(&self) -> bool {
        self.amount.is_positive()
    }
    pub fn is_negative(&self) -> bool {
        self.amount.is_negative()
    }
    pub fn abs(&self) -> Self {
        Self {
            amount: self.amount.abs(),
            currency: self.currency,
        }
    }
    pub fn add(self, other: Self) -> Result<Self, String> {
        self.same_currency(&other)?;
        Self::new(self.amount + other.amount, self.currency)
    }
    pub fn sub(self, other: Self) -> Result<Self, String> {
        self.same_currency(&other)?;
        Self::new(self.amount - other.amount, self.currency)
    }
    pub fn mul(self, scalar: Decimal) -> Result<Self, String> {
        Self::new(self.amount * rational(scalar), self.currency)
    }
    pub fn div(self, scalar: Decimal) -> Result<Self, String> {
        if scalar.is_zero() {
            return Err("Cannot divide money by zero".into());
        }
        Self::new(self.amount / rational(scalar), self.currency)
    }
    pub(crate) fn mul_ratio(self, scalar: &MoneyRatio) -> Result<Self, String> {
        Self::new(self.amount * &scalar.0, self.currency)
    }
    pub(crate) fn round_digits(self, digits: u32) -> Result<Self, String> {
        Self::new(rounded_fraction(&self.amount, digits)?, self.currency)
    }
    pub(crate) fn convert(
        money: IsoMoney,
        foreign: &'static iso::Currency,
        accounting: &'static iso::Currency,
        accounting_units: Decimal,
        foreign_units: Decimal,
    ) -> Result<Self, String> {
        if money.currency() != foreign
            || foreign == accounting
            || accounting_units <= Decimal::ZERO
            || foreign_units <= Decimal::ZERO
        {
            return Err("Invalid conversion currency pair or units".into());
        }
        Self::new(
            rational(*money.amount()) * rational(accounting_units) / rational(foreign_units),
            accounting,
        )
    }
    pub fn finish(&self, rounding: MoneyRounding) -> Result<IsoMoney, String> {
        let amount = match rounding {
            MoneyRounding::None => exact_decimal(&self.amount)?,
            MoneyRounding::HalfUp => {
                exact_decimal(&rounded_fraction(&self.amount, self.currency.exponent)?)?
            }
        };
        Ok(IsoMoney::from_decimal(amount, self.currency))
    }
    fn same_currency(&self, other: &Self) -> Result<(), String> {
        if self.currency != other.currency {
            return Err("Money currency mismatch".into());
        }
        Ok(())
    }
    pub fn compare(&self, other: &Self) -> Result<std::cmp::Ordering, String> {
        self.same_currency(other)?;
        Ok(self.amount.cmp(&other.amount))
    }
}

fn bounded(value: &BigRational) -> Result<(), String> {
    if value.numer().bits() > 4096 || value.denom().bits() > 4096 {
        return Err("Money calculation exceeds supported intermediate precision".into());
    }
    Ok(())
}

fn rounded_fraction(value: &BigRational, digits: u32) -> Result<BigRational, String> {
    if digits > 28 {
        return Err("Unsupported money rounding precision".into());
    }
    let factor = BigInt::from(10).pow(digits);
    let numerator = value.numer().abs() * &factor;
    let mut units = &numerator / value.denom();
    if (&numerator % value.denom()) * 2 >= *value.denom() {
        units += 1;
    }
    if value.is_negative() {
        units = -units;
    }
    Ok(BigRational::new(units, factor))
}

/// Exact dimensionless shares; never round a share before applying it to money.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct MoneyRatio(BigRational);

impl MoneyRatio {
    pub fn zero() -> Self {
        Self(BigRational::zero())
    }
    pub fn one() -> Self {
        Self(rational(Decimal::ONE))
    }
    pub fn from_decimal(value: Decimal) -> Self {
        Self(rational(value))
    }
    pub fn between(numerator: IsoMoney, denominator: IsoMoney) -> Result<Self, String> {
        if numerator.currency() != denominator.currency() || denominator.is_zero() {
            return Err("Invalid money ratio currencies or denominator".into());
        }
        Self::new(rational(*numerator.amount()) / rational(*denominator.amount()))
    }
    fn new(value: BigRational) -> Result<Self, String> {
        bounded(&value)?;
        Ok(Self(value))
    }
    pub fn add(&self, other: &Self) -> Result<Self, String> {
        Self::new(&self.0 + &other.0)
    }
    pub fn sub(&self, other: &Self) -> Result<Self, String> {
        Self::new(&self.0 - &other.0)
    }
    pub fn percent(value: Decimal) -> Self {
        Self(rational(value) / rational(Decimal::ONE_HUNDRED))
    }
    pub fn max_zero(self) -> Self {
        if self.0.is_negative() {
            Self::zero()
        } else {
            self
        }
    }
    pub fn sum<'a>(values: impl IntoIterator<Item = &'a Self>) -> Result<Self, String> {
        values
            .into_iter()
            .try_fold(Self::zero(), |total, value| total.add(value))
    }
}

impl std::fmt::Display for MoneyRatio {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match exact_decimal(&self.0) {
            Ok(value) => write!(formatter, "{}", value.normalize()),
            Err(_) => write!(formatter, "{}/{}", self.0.numer(), self.0.denom()),
        }
    }
}

impl std::str::FromStr for MoneyRatio {
    type Err = String;
    fn from_str(value: &str) -> Result<Self, String> {
        if value.len() > 2500 {
            return Err("Stored money ratio is too long".into());
        }
        if let Some((numerator, denominator)) = value.split_once('/') {
            let numerator = numerator
                .parse::<BigInt>()
                .map_err(|_| "Invalid ratio numerator")?;
            let denominator = denominator
                .parse::<BigInt>()
                .map_err(|_| "Invalid ratio denominator")?;
            if denominator <= BigInt::zero() {
                return Err("Invalid ratio denominator".into());
            }
            Self::new(BigRational::new(numerator, denominator))
        } else {
            super::money::parse_decimal_exact(value).map(Self::from_decimal)
        }
    }
}

pub(crate) fn allocate(total: IsoMoney, weights: &[MoneyRatio]) -> Result<Vec<IsoMoney>, String> {
    if weights.is_empty() || weights.len() > 1_000_000 {
        return Err("Invalid money allocation count".into());
    }
    if weights.iter().any(|weight| weight.0.is_negative()) {
        return Err("Allocation weights must be nonnegative".into());
    }
    let weight = MoneyRatio::sum(weights.iter())?;
    if weight.0.is_zero() {
        return Err("Allocation weights must have a positive total".into());
    }
    let factor = BigInt::from(10).pow(total.currency().exponent);
    let minor = rational(*total.amount()) * &factor;
    if !minor.is_integer() {
        return Err("Money allocation requires whole currency minor units".into());
    }
    let units = minor.to_integer().abs();
    let mut parts = weights
        .iter()
        .map(|part| {
            let value = BigRational::from_integer(units.clone()) * &part.0 / &weight.0;
            bounded(&value)?;
            Ok(value.to_integer())
        })
        .collect::<Result<Vec<_>, String>>()?;
    let allocated: BigInt = parts.iter().sum();
    let mut remaining = (units - allocated)
        .to_usize()
        .ok_or("Allocation remainder overflow")?;
    for (part, weight) in parts.iter_mut().zip(weights) {
        if remaining == 0 {
            break;
        }
        if !weight.0.is_zero() {
            *part += 1;
            remaining -= 1;
        }
    }
    if remaining != 0 {
        return Err("Money allocation did not conserve its total".into());
    }
    parts
        .into_iter()
        .map(|part| {
            let part = if total.is_negative() { -part } else { part };
            exact_decimal(&BigRational::new(part, factor.clone()))
                .map(|amount| IsoMoney::from_decimal(amount, total.currency()))
        })
        .collect()
}

pub(crate) fn rational(value: Decimal) -> BigRational {
    BigRational::new(
        BigInt::from(value.mantissa()),
        BigInt::from(10).pow(value.scale()),
    )
}

pub(crate) fn exact_decimal(value: &BigRational) -> Result<Decimal, String> {
    let mut numerator = value.numer().clone();
    for scale in 0..=28 {
        if (&numerator % value.denom()).is_zero() {
            return decimal_from_coefficient(numerator / value.denom(), scale);
        }
        numerator *= 10;
    }
    Err("Money result cannot be represented exactly without rounding".into())
}

fn decimal_from_coefficient(mut coefficient: BigInt, mut scale: u32) -> Result<Decimal, String> {
    while scale > 0 && (&coefficient % BigInt::from(10)).is_zero() {
        coefficient /= 10;
        scale -= 1;
    }
    if coefficient.abs() > BigInt::from(Decimal::MAX.mantissa()) {
        return Err("Money result exceeds Decimal range without rounding".into());
    }
    let coefficient = coefficient.to_i128().ok_or("Money coefficient overflow")?;
    Ok(Decimal::from_i128_with_scale(coefficient, scale))
}

pub(crate) fn exact_add(left: Decimal, right: Decimal) -> Option<Decimal> {
    exact_decimal(&(rational(left) + rational(right))).ok()
}

pub(crate) fn exact_sub(left: Decimal, right: Decimal) -> Option<Decimal> {
    exact_decimal(&(rational(left) - rational(right))).ok()
}

pub(crate) trait ExactDecimalArithmetic {
    fn exact_add(self, other: Decimal) -> Option<Decimal>;
    fn exact_sub(self, other: Decimal) -> Option<Decimal>;
}

impl ExactDecimalArithmetic for Decimal {
    fn exact_add(self, other: Decimal) -> Option<Decimal> {
        exact_add(self, other)
    }
    fn exact_sub(self, other: Decimal) -> Option<Decimal> {
        exact_sub(self, other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn money_arithmetic_rejects_scale_loss_and_underflow() {
        let maximum = IsoMoney::from_decimal(dec!(792281625142643375935439503.35), iso::EUR);
        let cent = IsoMoney::from_decimal(dec!(0.01), iso::EUR);
        assert!(maximum.add(cent).is_err());
        assert!(maximum.negated().sub(cent).is_err());
        let tiny = IsoMoney::from_decimal(dec!(0.0000000000000000000000000001), iso::EUR);
        assert!(tiny.mul(dec!(0.1)).is_err());
        assert!(tiny.div(dec!(10)).is_err());
    }

    #[test]
    fn intermediate_precision_and_overflow_can_cancel_exactly() {
        let ten = IsoMoney::from_decimal(dec!(10), iso::EUR);
        let thirds = MoneyCalculation::from(ten).div(dec!(3)).unwrap();
        assert!(thirds.finish(MoneyRounding::None).is_err());
        assert_eq!(
            thirds
                .mul(dec!(3))
                .unwrap()
                .finish(MoneyRounding::None)
                .unwrap(),
            ten
        );
        let maximum = IsoMoney::from_decimal(Decimal::MAX, iso::EUR);
        let large = MoneyCalculation::from(maximum).mul(dec!(10)).unwrap();
        assert!(large.finish(MoneyRounding::None).is_err());
        assert_eq!(
            large
                .div(dec!(10))
                .unwrap()
                .finish(MoneyRounding::None)
                .unwrap(),
            maximum
        );
        let tiny = IsoMoney::from_decimal(dec!(0.0000000000000000000000000001), iso::EUR);
        assert_eq!(
            MoneyCalculation::from(tiny)
                .div(dec!(10))
                .unwrap()
                .mul(dec!(10))
                .unwrap()
                .finish(MoneyRounding::None)
                .unwrap(),
            tiny
        );
    }

    #[test]
    fn money_rounds_the_exact_fraction_once_with_signed_half_up() {
        for sign in [Decimal::ONE, Decimal::NEGATIVE_ONE] {
            let result =
                MoneyCalculation::from(IsoMoney::from_decimal(dec!(0.03) * sign, iso::EUR))
                    .div(dec!(2.0000000000000000000000000001))
                    .unwrap();
            assert!(result.finish(MoneyRounding::None).is_err());
            assert_eq!(
                *result.finish(MoneyRounding::HalfUp).unwrap().amount(),
                dec!(0.01) * sign
            );
        }
        for (currency, input, expected) in [
            (iso::EUR, dec!(0.01), dec!(0.01)),
            (iso::JPY, dec!(1), dec!(1)),
            (iso::KWD, dec!(0.001), dec!(0.001)),
        ] {
            let half = MoneyCalculation::from(IsoMoney::from_decimal(input, currency))
                .div(dec!(2))
                .unwrap();
            assert_eq!(
                *half.finish(MoneyRounding::HalfUp).unwrap().amount(),
                expected
            );
        }
    }

    #[test]
    fn conversion_preserves_equivalent_quotes_and_final_representability() {
        for units in [
            Decimal::ONE,
            dec!(0.0000000000000000000000000001),
            Decimal::MAX,
        ] {
            let result = MoneyCalculation::convert(
                IsoMoney::from_decimal(dec!(0.01), iso::USD),
                iso::USD,
                iso::EUR,
                units,
                units,
            )
            .unwrap()
            .finish(MoneyRounding::None)
            .unwrap();
            assert_eq!(*result.amount(), dec!(0.01));
        }
        let converted = MoneyCalculation::convert(
            IsoMoney::from_decimal(dec!(2415.30), iso::CZK),
            iso::CZK,
            iso::EUR,
            Decimal::ONE,
            dec!(24.153),
        )
        .unwrap()
        .finish(MoneyRounding::None)
        .unwrap();
        assert_eq!(*converted.amount(), dec!(100));
        assert!(
            MoneyCalculation::convert(converted, iso::USD, iso::EUR, Decimal::ONE, Decimal::ONE)
                .is_err()
        );
        assert!(
            MoneyCalculation::convert(converted, iso::EUR, iso::USD, Decimal::ZERO, Decimal::ONE)
                .is_err()
        );
    }

    #[test]
    fn exact_shares_round_trip_and_allocation_conserves_minor_units() {
        let cent = IsoMoney::from_decimal(dec!(0.01), iso::EUR);
        let third =
            MoneyRatio::between(cent, IsoMoney::from_decimal(dec!(0.03), iso::EUR)).unwrap();
        assert_eq!(third.to_string(), "1/3");
        assert_eq!(third.to_string().parse::<MoneyRatio>().unwrap(), third);
        let weights = vec![third.clone(); 3];
        assert_eq!(MoneyRatio::sum(weights.iter()).unwrap(), MoneyRatio::one());
        for sign in [Decimal::ONE, Decimal::NEGATIVE_ONE] {
            let total = IsoMoney::from_decimal(dec!(0.02) * sign, iso::EUR);
            let parts = total.allocate_ratios(&weights).unwrap();
            assert_eq!(
                parts[0],
                IsoMoney::from_decimal(dec!(0.01) * sign, iso::EUR)
            );
            assert_eq!(parts[1], parts[0]);
            assert!(parts[2].is_zero());
            assert_eq!(
                parts
                    .into_iter()
                    .try_fold(
                        IsoMoney::from_decimal(Decimal::ZERO, iso::EUR),
                        |sum, part| sum.add(part)
                    )
                    .unwrap(),
                total
            );
        }
        for invalid in ["1/0", "1/-1", "invalid", "1e2"] {
            assert!(invalid.parse::<MoneyRatio>().is_err());
        }
    }

    #[test]
    fn allocation_accepts_exact_decimal_weights_without_u32_rescaling() {
        let total = IsoMoney::from_decimal(dec!(0.03), iso::EUR);
        let parts = total
            .allocate_decimal(&[Decimal::MAX, dec!(0.0000000000000000000000000001)])
            .unwrap();
        assert_eq!(parts[0], total);
        assert!(parts[1].is_zero());
        assert!(total.allocate_decimal(&[dec!(-1), dec!(2)]).is_err());
        assert!(
            IsoMoney::from_decimal(dec!(0.001), iso::EUR)
                .allocate(vec![1])
                .is_err()
        );
    }

    #[test]
    fn calculations_reject_currency_mismatch_and_bound_intermediate_growth() {
        let eur = IsoMoney::from_decimal(Decimal::ONE, iso::EUR);
        let usd = IsoMoney::from_decimal(Decimal::ONE, iso::USD);
        assert!(MoneyCalculation::from(eur).add(usd.into()).is_err());
        assert!(MoneyCalculation::from(eur).sub(usd.into()).is_err());
        assert!(MoneyCalculation::from(eur).compare(&usd.into()).is_err());
        assert!(MoneyCalculation::from(eur).div(Decimal::ZERO).is_err());
        let mut calculation = MoneyCalculation::from(eur);
        for _ in 0..100 {
            match calculation.mul(Decimal::MAX) {
                Ok(next) => calculation = next,
                Err(_) => return,
            }
        }
        panic!("Intermediate precision must be bounded");
    }
}

use common::proto::komp_ac::table_definition::MoneyRounding;
use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{Signed, ToPrimitive, Zero};
use rust_decimal::Decimal;
use rusty_money::iso;

use super::money::IsoMoney;

/// Currency-tagged calculation backed by rusty-money; `finish` selects currency rounding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoneyCalculation {
    money: IsoMoney,
}

impl From<IsoMoney> for MoneyCalculation {
    fn from(money: IsoMoney) -> Self {
        Self { money }
    }
}

impl MoneyCalculation {
    pub fn currency(&self) -> &'static iso::Currency {
        self.money.currency()
    }
    pub fn is_zero(&self) -> bool {
        self.money.is_zero()
    }
    pub fn is_positive(&self) -> bool {
        self.money.is_positive()
    }
    pub fn is_negative(&self) -> bool {
        self.money.is_negative()
    }
    pub fn abs(&self) -> Self {
        Self::from(self.money.abs())
    }
    pub fn add(self, other: Self) -> Result<Self, String> {
        self.money.add(other.money).map(Self::from)
    }
    pub fn sub(self, other: Self) -> Result<Self, String> {
        self.money.sub(other.money).map(Self::from)
    }
    pub fn mul(self, scalar: Decimal) -> Result<Self, String> {
        self.money.mul(scalar).map(Self::from)
    }
    pub fn div(self, scalar: Decimal) -> Result<Self, String> {
        self.money.div(scalar).map(Self::from)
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
        let rate = IsoMoney::from_decimal(accounting_units, accounting).div(foreign_units)?;
        if !rate.is_positive() {
            return Err("Exchange rate is below supported decimal precision".into());
        }
        let rate = super::money::IsoExchangeRate::new(foreign, accounting, *rate.amount())
            .map_err(|error| error.to_string())?;
        money.convert_with_rate(&rate).map(Self::from)
    }

    pub fn finish(&self, rounding: MoneyRounding) -> Result<IsoMoney, String> {
        Ok(super::money::round_money(self.money, rounding))
    }

    pub fn compare(&self, other: &Self) -> Result<std::cmp::Ordering, String> {
        self.money.compare(&other.money)
    }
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
    fn exact_numeric_helpers_and_native_money_keep_their_precision_contracts() {
        let maximum_cents = dec!(792281625142643375935439503.35);
        assert!(exact_add(maximum_cents, dec!(0.01)).is_none());
        assert!(exact_sub(-maximum_cents, dec!(0.01)).is_none());
        let amount = dec!(0.0000000000000000000000000001);
        let native = rusty_money::Money::from_decimal(amount, iso::EUR)
            .mul(dec!(0.1))
            .unwrap();
        assert_eq!(
            *IsoMoney::from_decimal(amount, iso::EUR)
                .mul(dec!(0.1))
                .unwrap()
                .amount(),
            *native.amount()
        );
    }

    #[test]
    fn money_conversion_preserves_equivalent_quotes_and_cancellation() {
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
        let result = MoneyCalculation::convert(
            IsoMoney::from_decimal(Decimal::MAX, iso::USD),
            iso::USD,
            iso::EUR,
            Decimal::MAX,
            Decimal::MAX,
        )
        .unwrap()
        .finish(MoneyRounding::None)
        .unwrap();
        assert_eq!(*result.amount(), Decimal::MAX);
    }

    #[test]
    fn money_rounds_the_native_quotient_at_the_explicit_boundary() {
        for sign in [Decimal::ONE, Decimal::NEGATIVE_ONE] {
            let result =
                MoneyCalculation::from(IsoMoney::from_decimal(dec!(0.03) * sign, iso::EUR))
                    .div(dec!(2.0000000000000000000000000001))
                    .unwrap();
            let native = rusty_money::Money::from_decimal(dec!(0.03) * sign, iso::EUR)
                .div(dec!(2.0000000000000000000000000001))
                .unwrap();
            assert_eq!(
                *result.finish(MoneyRounding::None).unwrap().amount(),
                *native.amount()
            );
            assert_eq!(
                *result.finish(MoneyRounding::HalfUp).unwrap().amount(),
                *native.round(2, rusty_money::Round::HalfUp).amount()
            );
        }
    }

    #[test]
    fn money_repeating_intermediates_follow_native_arithmetic() {
        let result = MoneyCalculation::from(IsoMoney::from_decimal(dec!(10), iso::EUR))
            .div(dec!(3))
            .unwrap()
            .mul(dec!(3))
            .unwrap();
        let native = rusty_money::Money::from_decimal(dec!(10), iso::EUR)
            .div(dec!(3))
            .unwrap()
            .mul(dec!(3))
            .unwrap();
        assert_eq!(
            *result.finish(MoneyRounding::None).unwrap().amount(),
            *native.amount()
        );
    }

    #[test]
    fn money_calculations_reject_mixed_currencies_and_invalid_conversion() {
        let eur = IsoMoney::from_decimal(Decimal::ONE, iso::EUR);
        let usd = IsoMoney::from_decimal(Decimal::ONE, iso::USD);
        assert!(MoneyCalculation::from(eur).add(usd.into()).is_err());
        assert!(MoneyCalculation::from(eur).sub(usd.into()).is_err());
        assert!(MoneyCalculation::from(eur).compare(&usd.into()).is_err());
        assert!(MoneyCalculation::from(eur).div(Decimal::ZERO).is_err());
        assert!(
            MoneyCalculation::convert(eur, iso::USD, iso::EUR, Decimal::ONE, Decimal::ONE).is_err()
        );
        assert!(
            MoneyCalculation::convert(usd, iso::USD, iso::EUR, Decimal::ZERO, Decimal::ONE)
                .is_err()
        );
        assert!(
            MoneyCalculation::convert(usd, iso::USD, iso::EUR, Decimal::ONE, Decimal::ZERO)
                .is_err()
        );
    }

    #[test]
    fn money_fraction_rounding_uses_currency_exponent_and_signed_half_up() {
        for (currency, input, expected) in [
            (iso::EUR, dec!(0.01), dec!(0.01)),
            (iso::EUR, dec!(-0.01), dec!(-0.01)),
            (iso::JPY, dec!(1), dec!(1)),
            (iso::KWD, dec!(0.001), dec!(0.001)),
        ] {
            let half = MoneyCalculation::from(IsoMoney::from_decimal(input, currency))
                .div(dec!(2))
                .unwrap();
            let rounded = half.finish(MoneyRounding::HalfUp).unwrap();
            assert_eq!(*rounded.amount(), expected);
            assert_eq!(rounded.currency(), currency);
        }
    }
}

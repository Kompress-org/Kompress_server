use common::proto::komp_ac::table_definition::MoneyRounding;
use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{Signed, ToPrimitive, Zero};
use rust_decimal::Decimal;
use rusty_money::iso;

use super::money::IsoMoney;

const MAX_CALCULATION_BITS: u64 = 4096;

/// Exact, currency-tagged intermediate value. Only `finish` produces a
/// storable decimal; it requires exact representability unless rounding is selected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoneyCalculation {
    amount: BigRational,
    currency: &'static iso::Currency,
}

impl From<IsoMoney> for MoneyCalculation {
    fn from(money: IsoMoney) -> Self {
        Self { amount: rational(*money.amount()), currency: money.currency() }
    }
}

impl MoneyCalculation {
    pub fn currency(&self) -> &'static iso::Currency { self.currency }
    pub fn is_zero(&self) -> bool { self.amount.is_zero() }
    pub fn abs(&self) -> Self {
        Self { amount: self.amount.abs(), currency: self.currency }
    }

    fn checked(self) -> Result<Self, String> {
        if self.amount.numer().bits() > MAX_CALCULATION_BITS || self.amount.denom().bits() > MAX_CALCULATION_BITS {
            return Err("Money calculation exceeds the exact arithmetic size limit".into());
        }
        Ok(self)
    }

    fn same_currency(&self, other: &Self) -> Result<(), String> {
        if self.currency != other.currency {
            return Err(crate::i18n::text_args("server-template-731540d4bec3", &[("v0", format!("{}", self.currency.iso_alpha_code)), ("v1", format!("{}", other.currency.iso_alpha_code))]));
        }
        Ok(())
    }

    pub fn add(self, other: Self) -> Result<Self, String> {
        self.same_currency(&other)?;
        Self { amount: self.amount + other.amount, currency: self.currency }.checked()
    }

    pub fn sub(self, other: Self) -> Result<Self, String> {
        self.same_currency(&other)?;
        Self { amount: self.amount - other.amount, currency: self.currency }.checked()
    }

    pub fn mul(self, scalar: Decimal) -> Result<Self, String> {
        Self { amount: self.amount * rational(scalar), currency: self.currency }.checked()
    }

    pub fn div(self, scalar: Decimal) -> Result<Self, String> {
        if scalar.is_zero() { return Err("Money division by zero".into()); }
        Self { amount: self.amount / rational(scalar), currency: self.currency }.checked()
    }

    pub(crate) fn convert(
        money: IsoMoney,
        foreign: &'static iso::Currency,
        accounting: &'static iso::Currency,
        accounting_units: Decimal,
        foreign_units: Decimal,
    ) -> Result<Self, String> {
        if money.currency() != foreign || foreign == accounting
            || accounting_units <= Decimal::ZERO || foreign_units <= Decimal::ZERO
        {
            return Err("Invalid conversion currency pair or units".into());
        }
        let result = Self::from(money).mul(accounting_units)?.div(foreign_units)?;
        Ok(Self { amount: result.amount, currency: accounting })
    }

    pub fn finish(&self, rounding: MoneyRounding) -> Result<IsoMoney, String> {
        let amount = match rounding {
            MoneyRounding::None => exact_decimal(&self.amount)?,
            MoneyRounding::HalfUp => {
                let scale = self.currency.exponent;
                let scaled = self.amount.abs() * BigInt::from(10).pow(scale);
                let mut coefficient = scaled.numer() / scaled.denom();
                if (scaled.numer() % scaled.denom()) * 2 >= *scaled.denom() {
                    coefficient += 1;
                }
                if self.amount.is_negative() { coefficient = -coefficient; }
                decimal_from_coefficient(coefficient, scale)?
            }
        };
        Ok(IsoMoney::from_decimal(amount, self.currency))
    }

    pub fn compare(&self, other: &Self) -> Result<std::cmp::Ordering, String> {
        self.same_currency(other)?;
        Ok(self.amount.cmp(&other.amount))
    }
}

pub(crate) fn rational(value: Decimal) -> BigRational {
    BigRational::new(BigInt::from(value.mantissa()), BigInt::from(10).pow(value.scale()))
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
    fn exact_add(self, other: Decimal) -> Option<Decimal> { exact_add(self, other) }
    fn exact_sub(self, other: Decimal) -> Option<Decimal> { exact_sub(self, other) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn money_precision_loss_is_an_error() {
        let maximum_cents = dec!(792281625142643375935439503.35);
        assert!(exact_add(maximum_cents, dec!(0.01)).is_none());
        assert!(exact_sub(-maximum_cents, dec!(0.01)).is_none());
        assert!(IsoMoney::from_decimal(dec!(0.0000000000000000000000000001), iso::EUR).mul(dec!(0.1)).is_err());
    }

    #[test]
    fn money_conversion_preserves_equivalent_quotes_and_cancellation() {
        for units in [Decimal::ONE, dec!(0.0000000000000000000000000001), Decimal::MAX] {
            let result = MoneyCalculation::convert(IsoMoney::from_decimal(dec!(0.01), iso::USD), iso::USD, iso::EUR, units, units)
                .unwrap().finish(MoneyRounding::None).unwrap();
            assert_eq!(*result.amount(), dec!(0.01));
        }
        let result = MoneyCalculation::convert(IsoMoney::from_decimal(Decimal::MAX, iso::USD), iso::USD, iso::EUR, Decimal::MAX, Decimal::MAX)
            .unwrap().finish(MoneyRounding::None).unwrap();
        assert_eq!(*result.amount(), Decimal::MAX);
    }

    #[test]
    fn money_rounds_the_exact_quotient_once() {
        for sign in [Decimal::ONE, Decimal::NEGATIVE_ONE] {
            let result = MoneyCalculation::from(IsoMoney::from_decimal(dec!(0.03) * sign, iso::EUR))
                .div(dec!(2.0000000000000000000000000001)).unwrap();
            assert!(result.finish(MoneyRounding::None).is_err());
            assert_eq!(*result.finish(MoneyRounding::HalfUp).unwrap().amount(), dec!(0.01) * sign);
        }
    }

    #[test]
    fn money_repeating_intermediates_cancel_exactly() {
        let result = MoneyCalculation::from(IsoMoney::from_decimal(dec!(10), iso::EUR))
            .div(dec!(3)).unwrap().mul(dec!(3)).unwrap();
        assert_eq!(*result.finish(MoneyRounding::None).unwrap().amount(), dec!(10));
    }

    #[test]
    fn money_calculations_reject_mixed_currencies_and_invalid_conversion() {
        let eur = IsoMoney::from_decimal(Decimal::ONE, iso::EUR);
        let usd = IsoMoney::from_decimal(Decimal::ONE, iso::USD);
        assert!(MoneyCalculation::from(eur).add(usd.into()).is_err());
        assert!(MoneyCalculation::from(eur).sub(usd.into()).is_err());
        assert!(MoneyCalculation::from(eur).compare(&usd.into()).is_err());
        assert!(MoneyCalculation::from(eur).div(Decimal::ZERO).is_err());
        assert!(MoneyCalculation::convert(eur, iso::USD, iso::EUR, Decimal::ONE, Decimal::ONE).is_err());
        assert!(MoneyCalculation::convert(usd, iso::USD, iso::EUR, Decimal::ZERO, Decimal::ONE).is_err());
        assert!(MoneyCalculation::convert(usd, iso::USD, iso::EUR, Decimal::ONE, Decimal::ZERO).is_err());
    }

    #[test]
    fn money_fraction_rounding_uses_currency_exponent_and_signed_half_up() {
        for (currency, input, expected) in [
            (iso::EUR, dec!(0.01), dec!(0.01)),
            (iso::EUR, dec!(-0.01), dec!(-0.01)),
            (iso::JPY, dec!(1), dec!(1)),
            (iso::KWD, dec!(0.001), dec!(0.001)),
        ] {
            let half = MoneyCalculation::from(IsoMoney::from_decimal(input, currency)).div(dec!(2)).unwrap();
            let rounded = half.finish(MoneyRounding::HalfUp).unwrap();
            assert_eq!(*rounded.amount(), expected);
            assert_eq!(rounded.currency(), currency);
        }
    }
}

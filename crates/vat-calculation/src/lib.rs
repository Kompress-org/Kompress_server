//! Group net line amounts by UNCL5305 category and rate, rounding tax once per group.
mod vat_category;
use num_bigint::{BigInt, Sign};
use rust_decimal::Decimal;
use rusty_money::{Money, iso};
use std::collections::BTreeMap;
pub use vat_category::VatCategory;

pub type Amount = Money<'static, iso::Currency>;

#[derive(Debug, Clone, Copy)]
pub struct Line {
    pub net: Amount,
    pub category: VatCategory,
    pub rate: Option<Decimal>,
}

#[derive(Debug, PartialEq)]
pub struct Group {
    pub category: VatCategory,
    pub rate: Option<Decimal>,
    pub base: Amount,
    pub vat: Amount,
}

#[derive(Debug, PartialEq)]
pub struct Summary {
    pub groups: Vec<Group>,
    pub net: Amount,
    pub vat: Amount,
    pub gross: Amount,
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum Error {
    #[error("inconsistent category and rate")]
    Rate {
        category: VatCategory,
        rate: Option<Decimal>,
    },
    #[error("currency mismatch")]
    Currency,
    #[error("fraction of a minor unit")]
    Precision,
    #[error("amount out of range")]
    Overflow,
}

// Work in signed minor units. Multiplying two Decimals directly can round
// before the midpoint comparison, even when the final tax fits.
fn tax(base: &BigInt, rate: Decimal) -> BigInt {
    let numerator = base * rate.mantissa();
    let denominator = BigInt::from(10).pow(rate.scale() + 2);
    let half = &denominator / 2;
    match numerator.sign() {
        Sign::Minus => (numerator - half) / denominator,
        _ => (numerator + half) / denominator,
    }
}

pub fn calculate(
    currency: &'static iso::Currency,
    lines: impl IntoIterator<Item = Line>,
) -> Result<Summary, Error> {
    let decimals = currency.exponent;
    let amount = |units: &BigInt| -> Result<Amount, Error> {
        let value = Decimal::try_from_i128_with_scale(
            i128::try_from(units).map_err(|_| Error::Overflow)?,
            decimals,
        )
        .map_err(|_| Error::Overflow)?;
        Ok(Amount::from_decimal(value, currency))
    };
    let mut bases = BTreeMap::<_, BigInt>::new();
    for Line {
        net,
        category,
        rate,
    } in lines
    {
        if net.currency() != currency {
            return Err(Error::Currency);
        }
        if !category.accepts_rate(rate) {
            return Err(Error::Rate { category, rate });
        }
        let value = net.amount().normalize();
        let shift = decimals
            .checked_sub(value.scale())
            .ok_or(Error::Precision)?;
        *bases
            .entry((category, rate.map(|r| r.normalize())))
            .or_default() += BigInt::from(value.mantissa()) * BigInt::from(10).pow(shift);
    }
    let mut groups = Vec::with_capacity(bases.len());
    let mut net = BigInt::ZERO;
    let mut vat = BigInt::ZERO;
    for ((category, rate), base) in bases {
        let due = tax(&base, rate.unwrap_or_default());
        net += &base;
        vat += &due;
        groups.push(Group {
            category,
            rate,
            base: amount(&base)?,
            vat: amount(&due)?,
        });
    }
    Ok(Summary {
        groups,
        net: amount(&net)?,
        vat: amount(&vat)?,
        gross: amount(&(net + vat))?,
    })
}

#[cfg(test)]
mod tests;

//! Group net line amounts by UNCL5305 category and rate, rounding tax once per group.
mod vat_category;
use bigdecimal::{BigDecimal, RoundingMode, num_bigint::BigInt};
use common::{iso_money::round_money, money::MoneyRounding};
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
    pub exact_tax: BigDecimal,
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

/// Keep the entire product for review, even if it exceeds Decimal's scale.
pub fn exact_tax(base: &Amount, rate: Option<Decimal>) -> BigDecimal {
    let rate = rate.unwrap_or_default();
    BigDecimal::new(
        BigInt::from(base.amount().mantissa()) * rate.mantissa(),
        i64::from(base.amount().scale() + rate.scale() + 2),
    ).normalized()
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
        let money = amount(&base)?;
        let exact_tax = exact_tax(&money, rate);
        // HalfUp only needs the first digit after the minor unit. Expand
        // negative scales to whole units before converting to Decimal.
        let scale = exact_tax.fractional_digit_count().clamp(0, i64::from(decimals + 1));
        let (mantissa, _) = exact_tax.with_scale_round(scale, RoundingMode::Down).into_bigint_and_scale();
        let value = Decimal::try_from_i128_with_scale(
            i128::try_from(mantissa).map_err(|_| Error::Overflow)?,
            scale as u32,
        )
        .map_err(|_| Error::Overflow)?;
        let rounded = round_money(Amount::from_decimal(value, currency), MoneyRounding::HalfUp);
        let due = BigInt::from(rounded.amount().mantissa())
            * BigInt::from(10).pow(decimals - rounded.amount().scale());
        net += &base;
        vat += &due;
        groups.push(Group {
            category,
            rate,
            base: money,
            exact_tax,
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

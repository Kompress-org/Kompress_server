//! Exact decimal arithmetic. Products keep the full precision of what was
//! entered and are rounded once, half up, to hundredths.

use num_bigint::BigInt;
use rust_decimal::Decimal;

const MAX_WHOLE_DIGITS: usize = 29;
const MAX_FRACTION_DIGITS: usize = 28;

/// `units / scale`, never negative.
pub(crate) struct Exact {
    pub(crate) units: BigInt,
    pub(crate) scale: BigInt,
}

impl Exact {
    /// Plain digits with an optional fraction, no wider than a [`Decimal`].
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let (whole, fraction) = text.split_once('.').unwrap_or((text, "0"));
        let digits = |part: &str, most: usize| {
            (1..=most).contains(&part.len()) && part.bytes().all(|byte| byte.is_ascii_digit())
        };
        if !digits(whole, MAX_WHOLE_DIGITS) || !digits(fraction, MAX_FRACTION_DIGITS) {
            return None;
        }
        let fraction = if text.contains('.') { fraction } else { "" };
        let units = format!("{whole}{fraction}").parse::<BigInt>().ok()?;
        (units < BigInt::from(1) << 96).then(|| Self {
            units,
            scale: BigInt::from(10).pow(fraction.len() as u32),
        })
    }

    pub(crate) fn is_zero(&self) -> bool {
        self.units == BigInt::ZERO
    }
}

/// `numerator / denominator` rounded half up; both are positive.
pub(crate) fn round(numerator: BigInt, denominator: BigInt) -> BigInt {
    (numerator * 2 + &denominator) / (denominator * 2)
}

/// An amount with at most two decimals, as hundredths.
pub(crate) fn hundredths(text: &str) -> Option<BigInt> {
    let amount = Exact::parse(text)?;
    (amount.scale <= BigInt::from(100)).then(|| amount.units * 100 / amount.scale)
}

/// `None` when the amount does not fit.
pub(crate) fn amount(hundredths: &BigInt) -> Option<Decimal> {
    Decimal::try_from_i128_with_scale(i128::try_from(hundredths).ok()?, 2).ok()
}

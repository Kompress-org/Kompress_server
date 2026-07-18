use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use rusty_money::iso;
use thiserror::Error;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FxRateSet {
    pub id: i64,
    pub source: String,
    pub base_currency: &'static iso::Currency,
    pub effective_date: NaiveDate,
    pub revision: i32,
    pub published_at: Option<DateTime<Utc>>,
    pub fetched_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FxRateComponent {
    pub currency: &'static iso::Currency,
    pub units_per_base: Decimal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedFxRate {
    pub from: &'static iso::Currency,
    pub to: &'static iso::Currency,
    pub rate: Decimal,
    pub effective_date: NaiveDate,
    pub source: String,
    pub rate_set_id: i64,
    pub revision: i32,
    pub base_currency: &'static iso::Currency,
    pub components: Vec<FxRateComponent>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConvertedMoney {
    pub amount: Decimal,
    pub currency: &'static iso::Currency,
    pub rate: ResolvedFxRate,
}

#[derive(Debug, Error)]
pub enum FxError {
    #[error("Unknown ISO-4217 currency: {0}")]
    UnknownCurrency(String),
    #[error("No exchange-rate snapshot from '{provider}' is available{date}")]
    RateSetUnavailable { provider: String, date: String },
    #[error("Rate set {rate_set_id} has no quote for {currency}")]
    QuoteUnavailable { rate_set_id: i64, currency: String },
    #[error("Exchange-rate quote for {currency} must be greater than zero")]
    InvalidQuote { currency: String },
    #[error("Currency mismatch: expected {expected}, got {actual}")]
    CurrencyMismatch { expected: String, actual: String },
    #[error("Cannot resolve {from} to {to}: exchange-rate division overflowed")]
    RateOverflow { from: String, to: String },
    #[error("Invalid decimal amount: {0}")]
    InvalidAmount(String),
    #[error("Exchange-rate database operation failed: {0}")]
    Database(String),
    #[error("rusty-money conversion failed: {0}")]
    Money(String),
}

pub fn currency(code: &str) -> Result<&'static iso::Currency, FxError> {
    let normalized = code.to_ascii_uppercase();
    iso::find(&normalized).ok_or(FxError::UnknownCurrency(code.to_string()))
}

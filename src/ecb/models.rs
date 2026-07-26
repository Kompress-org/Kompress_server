use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use thiserror::Error;

use crate::shared::money::IsoMoney;
use super::{CustomRateObservation, EcbCurrency};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedEcbObservation {
    pub rate_date: NaiveDate,
    pub currency: EcbCurrency,
    pub units_per_eur: Decimal,
    pub observation_hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedEcbPayload {
    pub source_payload_hash: String,
    pub observations: Vec<ParsedEcbObservation>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EcbRateObservation {
    pub id: i64,
    pub rate_date: NaiveDate,
    pub currency: EcbCurrency,
    pub units_per_eur: Decimal,
    pub fetched_at: DateTime<Utc>,
    pub source_payload_hash: String,
    pub observation_hash: String,
    pub import_batch_id: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EcbImportOutcome {
    Imported {
        batch_id: i64,
        requested_from: NaiveDate,
        requested_through: NaiveDate,
        observation_count: usize,
        inserted_observation_count: u64,
        correction_count: usize,
    },
    UpToDate {
        verified_through: NaiveDate,
    },
    SkippedBecauseAnotherImporterIsRunning,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EcbConversionContext {
    OrdinaryTransaction { transaction_date: NaiveDate },
    FinancialStatement { statement_date: NaiveDate },
    DecisiveDate { decisive_date: NaiveDate },
}

impl EcbConversionContext {
    pub fn anchor_date(self) -> NaiveDate {
        match self {
            Self::OrdinaryTransaction { transaction_date } => transaction_date,
            Self::FinancialStatement { statement_date } => statement_date,
            Self::DecisiveDate { decisive_date } => decisive_date,
        }
    }

    pub fn database_name(self) -> &'static str {
        match self {
            Self::OrdinaryTransaction { .. } => "ordinary_transaction",
            Self::FinancialStatement { .. } => "financial_statement",
            Self::DecisiveDate { .. } => "decisive_date",
        }
    }
}

/// Where the rate that produced a euro figure came from. Euro input needs no rate at
/// all; otherwise the profile's own entry wins over the ECB observation for the same
/// publication date.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConversionRate {
    AlreadyEur,
    Ecb(EcbRateObservation),
    Custom(CustomRateObservation),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EurConversion {
    pub(super) original_money: IsoMoney,
    pub(super) eur_money: IsoMoney,
    pub(super) context: EcbConversionContext,
    pub(super) rate: ConversionRate,
}

impl EurConversion {
    pub fn original_money(&self) -> IsoMoney {
        self.original_money
    }

    pub fn original_currency(&self) -> EcbCurrency {
        EcbCurrency::from_iso(self.original_money.currency())
    }

    pub fn eur_money(&self) -> IsoMoney {
        self.eur_money
    }

    pub fn context(&self) -> EcbConversionContext {
        self.context
    }

    pub fn rate(&self) -> &ConversionRate {
        &self.rate
    }

    pub fn rate_observation(&self) -> Option<&EcbRateObservation> {
        match &self.rate {
            ConversionRate::Ecb(observation) => Some(observation),
            _ => None,
        }
    }

    pub fn custom_rate(&self) -> Option<&CustomRateObservation> {
        match &self.rate {
            ConversionRate::Custom(custom) => Some(custom),
            _ => None,
        }
    }

    /// Publication date of the rate that was applied, whoever supplied it.
    pub fn rate_date(&self) -> Option<NaiveDate> {
        match &self.rate {
            ConversionRate::AlreadyEur => None,
            ConversionRate::Ecb(observation) => Some(observation.rate_date),
            ConversionRate::Custom(custom) => Some(custom.rate_date),
        }
    }

    /// The rate that was applied, quoted as foreign units per euro.
    pub fn units_per_eur(&self) -> Option<Decimal> {
        match &self.rate {
            ConversionRate::AlreadyEur => None,
            ConversionRate::Ecb(observation) => Some(observation.units_per_eur),
            ConversionRate::Custom(custom) => Some(custom.units_per_eur),
        }
    }

    pub fn determination_method(&self) -> &'static str {
        match &self.rate {
            ConversionRate::AlreadyEur => super::EUR_DETERMINATION_METHOD,
            ConversionRate::Ecb(_) => super::ECB_DETERMINATION_METHOD,
            ConversionRate::Custom(_) => super::CUSTOM_DETERMINATION_METHOD,
        }
    }

    pub fn rounding_method(&self) -> &'static str {
        super::NO_ROUNDING_METHOD
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostedValueReference {
    pub table_definition_id: i64,
    pub record_id: i64,
    pub row_revision: i64,
    pub column_physical_name: String,
}

#[derive(Debug, Error)]
pub enum EcbError {
    #[error("Invalid ECB date range: {from} through {through}")]
    InvalidDateRange { from: NaiveDate, through: NaiveDate },
    #[error("ECB payload is not valid UTF-8 CSV: {0}")]
    InvalidCsv(String),
    #[error("ECB payload row {row} is invalid: {reason}")]
    InvalidPayloadRow { row: usize, reason: String },
    #[error("ECB payload contains duplicate observation {currency} on {date}")]
    DuplicateObservation { date: NaiveDate, currency: String },
    #[error("ECB payload contains a fixture for TARGET closing day {0}")]
    UnexpectedFixtureDate(NaiveDate),
    #[error("ECB payload is missing the expected fixture for TARGET business day {0}")]
    MissingFixtureDate(NaiveDate),
    #[error(
        "ECB fixture for {date} contains only {actual} currencies; at least {minimum} are required"
    )]
    FixtureTooSmall {
        date: NaiveDate,
        actual: usize,
        minimum: usize,
    },
    #[error("ECB response exceeded the maximum accepted payload size")]
    PayloadTooLarge,
    #[error("ECB request failed: {0}")]
    Network(String),
    #[error("ECB database operation failed: {0}")]
    Database(String),
    #[error("ECB scheduling failed: {0}")]
    Scheduling(String),
    #[error(
        "ECB data are verified only through {verified_through:?}, but {required_through} is required"
    )]
    CoverageIncomplete {
        verified_through: Option<NaiveDate>,
        required_through: NaiveDate,
    },
    #[error("Currency {currency} has no ECB reference rate applicable to {date}")]
    UnsupportedCurrencyForDate { currency: String, date: NaiveDate },
    #[error("Custom {currency} rate for {date} is unusable: {reason}")]
    InvalidCustomRate {
        currency: String,
        date: NaiveDate,
        reason: String,
    },
    #[error(
        "No custom {currency} rate was entered for {date}, which this posting asked to use"
    )]
    CustomRateNotEntered { currency: String, date: NaiveDate },
    #[error("Profile '{profile}' does not exist")]
    UnknownProfile { profile: String },
    #[error(
        "Profile '{profile}' has no custom exchange rate table, so its rates cannot be consulted"
    )]
    CustomRateTableMissing { profile: String },
    #[error("Invalid currency code: {0}")]
    InvalidCurrency(String),
    #[error("ECB conversion arithmetic overflowed")]
    ArithmeticOverflow,
    #[error("Observation count does not fit the database representation")]
    ObservationCountOverflow,
    #[error("ECB import is invalid: {0}")]
    InvalidImport(String),
    #[error("ECB conversion evidence is invalid: {0}")]
    InvalidEvidence(String),
}

impl From<sqlx::Error> for EcbError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error.to_string())
    }
}

use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use thiserror::Error;

use super::{CustomRateObservation, EcbCurrency};
use crate::column_types::money::IsoMoney;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedEcbObservation {
    pub rate_date: Date,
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
    pub rate_date: Date,
    pub currency: EcbCurrency,
    pub units_per_eur: Decimal,
    pub fetched_at: Timestamp,
    pub source_payload_hash: String,
    pub observation_hash: String,
    pub import_batch_id: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EcbImportOutcome {
    Imported {
        batch_id: i64,
        requested_from: Date,
        requested_through: Date,
        observation_count: usize,
        inserted_observation_count: u64,
        correction_count: usize,
    },
    UpToDate {
        verified_through: Date,
    },
    SkippedBecauseAnotherImporterIsRunning,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EcbConversionContext {
    OrdinaryTransaction { transaction_date: Date },
    FinancialStatement { statement_date: Date },
    DecisiveDate { decisive_date: Date },
    SpecificPublicationDate {
        basis_date: Date,
        publication_date: Date,
    },
    ManualRate {
        basis_date: Date,
        rate_date: Date,
    },
}

impl EcbConversionContext {
    pub fn conversion_basis_date(self) -> Date {
        match self {
            Self::OrdinaryTransaction { transaction_date } => transaction_date,
            Self::FinancialStatement { statement_date } => statement_date,
            Self::DecisiveDate { decisive_date } => decisive_date,
            Self::SpecificPublicationDate { basis_date, .. } => basis_date,
            Self::ManualRate { basis_date, .. } => basis_date,
        }
    }

    pub fn database_name(self) -> &'static str {
        match self {
            Self::OrdinaryTransaction { .. } => "ordinary_transaction",
            Self::FinancialStatement { .. } => "financial_statement",
            Self::DecisiveDate { .. } => "decisive_date",
            Self::SpecificPublicationDate { .. } => "specific_publication_date",
            Self::ManualRate { .. } => "manual_rate",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManualRateObservation {
    pub rate_date: Date,
    pub units_per_eur: Decimal,
}

/// Where the rate that produced a euro figure came from. Euro input needs no rate; a
/// foreign amount records whichever conversion path the caller explicitly selected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConversionRate {
    AlreadyEur,
    Ecb(EcbRateObservation),
    Custom(CustomRateObservation),
    Manual(ManualRateObservation),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EurConversion {
    pub(super) original_money: IsoMoney,
    pub(super) eur_money: IsoMoney,
    pub(super) context: EcbConversionContext,
    pub(super) rate: ConversionRate,
    pub(super) selection_reason: String,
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

    pub fn manual_rate(&self) -> Option<&ManualRateObservation> {
        match &self.rate {
            ConversionRate::Manual(manual) => Some(manual),
            _ => None,
        }
    }

    pub fn selection_reason(&self) -> &str {
        &self.selection_reason
    }

    /// Publication date of the rate that was applied, whoever supplied it.
    pub fn rate_date(&self) -> Option<Date> {
        match &self.rate {
            ConversionRate::AlreadyEur => None,
            ConversionRate::Ecb(observation) => Some(observation.rate_date),
            ConversionRate::Custom(custom) => Some(custom.rate_date),
            ConversionRate::Manual(manual) => Some(manual.rate_date),
        }
    }

    /// The rate that was applied, quoted as foreign units per euro.
    pub fn units_per_eur(&self) -> Option<Decimal> {
        match &self.rate {
            ConversionRate::AlreadyEur => None,
            ConversionRate::Ecb(observation) => Some(observation.units_per_eur),
            ConversionRate::Custom(custom) => Some(custom.units_per_eur),
            ConversionRate::Manual(manual) => Some(manual.units_per_eur),
        }
    }

    pub fn determination_method(&self) -> &'static str {
        match &self.rate {
            ConversionRate::AlreadyEur => super::EUR_DETERMINATION_METHOD,
            ConversionRate::Ecb(_) => super::ECB_DETERMINATION_METHOD,
            ConversionRate::Custom(_) => super::CUSTOM_DETERMINATION_METHOD,
            ConversionRate::Manual(_) => super::MANUAL_DETERMINATION_METHOD,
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
    InvalidDateRange { from: Date, through: Date },
    #[error("ECB payload is not valid UTF-8 CSV: {0}")]
    InvalidCsv(String),
    #[error("ECB payload row {row} is invalid: {reason}")]
    InvalidPayloadRow { row: usize, reason: String },
    #[error("ECB payload contains duplicate observation {currency} on {date}")]
    DuplicateObservation { date: Date, currency: String },
    #[error("ECB payload contains a fixture for TARGET closing day {0}")]
    UnexpectedFixtureDate(Date),
    #[error("ECB payload is missing the expected fixture for TARGET business day {0}")]
    MissingFixtureDate(Date),
    #[error(
        "ECB fixture for {date} contains only {actual} currencies; at least {minimum} are required"
    )]
    FixtureTooSmall {
        date: Date,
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
        verified_through: Option<Date>,
        required_through: Date,
    },
    #[error("Currency {currency} has no ECB reference rate applicable to {date}")]
    UnsupportedCurrencyForDate { currency: String, date: Date },
    #[error("Custom {currency} rate for {date} is unusable: {reason}")]
    InvalidCustomRate {
        currency: String,
        date: Date,
        reason: String,
    },
    #[error("No custom {currency} rate was entered for {date}, which this posting asked to use")]
    CustomRateNotEntered { currency: String, date: Date },
    #[error("Profile '{profile}' does not exist")]
    UnknownProfile { profile: String },
    #[error(
        "Profile '{profile}' has no custom exchange rate table, so its rates cannot be consulted"
    )]
    CustomRateTableMissing { profile: String },
    #[error("Invalid currency code: {0}")]
    InvalidCurrency(String),
    #[error("Invalid exchange-rate selection: {0}")]
    InvalidRateSelection(String),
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

use jiff::{Timestamp, civil::Date};
use thiserror::Error;

use super::{CurrencyCode, DirectQuote};
use crate::column_types::money::IsoMoney;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DirectConversionContext {
    OrdinaryTransaction {
        transaction_date: Date,
    },
    FinancialStatement {
        statement_date: Date,
    },
    SpecificPublicationDate {
        basis_date: Date,
        publication_date: Date,
    },
    ManualRate {
        basis_date: Date,
        rate_date: Date,
    },
}

impl DirectConversionContext {
    pub fn conversion_basis_date(self) -> Date {
        match self {
            Self::OrdinaryTransaction { transaction_date } => transaction_date,
            Self::FinancialStatement { statement_date } => statement_date,
            Self::SpecificPublicationDate { basis_date, .. }
            | Self::ManualRate { basis_date, .. } => basis_date,
        }
    }

    pub fn database_name(self) -> &'static str {
        match self {
            Self::OrdinaryTransaction { .. } => "ordinary_transaction",
            Self::FinancialStatement { .. } => "financial_statement",
            Self::SpecificPublicationDate { .. } => "specific_publication_date",
            Self::ManualRate { .. } => "manual_rate",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfficialRateObservation {
    pub id: i64,
    pub source_id: String,
    pub rate_date: Date,
    pub quote: DirectQuote,
    pub fetched_at: Timestamp,
    pub source_record_key: String,
    pub source_payload_hash: String,
    pub observation_hash: String,
    pub import_batch_id: i64,
    pub source_endpoint: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManualRateObservation {
    pub rate_date: Date,
    pub quote: DirectQuote,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConversionRate {
    SameCurrency,
    Official(OfficialRateObservation),
    SavedCustom(super::CustomRateObservation),
    Manual(ManualRateObservation),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectConversion {
    pub(super) original_money: IsoMoney,
    pub(super) accounting_money: crate::column_types::money::MoneyCalculation,
    pub(super) rounding: common::proto::komp_ac::table_definition::MoneyRounding,
    pub(super) context: DirectConversionContext,
    pub(super) rate: ConversionRate,
    pub(super) selection_reason: String,
    pub(super) source_id: String,
}

impl DirectConversion {
    pub fn original_money(&self) -> IsoMoney {
        self.original_money
    }
    pub fn original_currency(&self) -> CurrencyCode {
        CurrencyCode::from_iso(self.original_money.currency())
    }
    pub fn accounting_money(&self) -> Result<IsoMoney, ExchangeRateError> {
        self.accounting_money.finish(self.rounding).map_err(ExchangeRateError::Arithmetic)
    }
    pub fn rounded(mut self, rounding: common::proto::komp_ac::table_definition::MoneyRounding) -> Result<Self, ExchangeRateError> {
        self.rounding = rounding;
        self.accounting_money()?;
        Ok(self)
    }
    pub(crate) fn rounding(&self) -> common::proto::komp_ac::table_definition::MoneyRounding { self.rounding }
    pub fn accounting_currency(&self) -> CurrencyCode {
        CurrencyCode::from_iso(self.accounting_money.currency())
    }
    pub fn context(&self) -> DirectConversionContext {
        self.context
    }
    pub fn rate(&self) -> &ConversionRate {
        &self.rate
    }
    pub fn source_id(&self) -> &str {
        &self.source_id
    }
    pub fn official_observation(&self) -> Option<&OfficialRateObservation> {
        match &self.rate {
            ConversionRate::Official(value) => Some(value),
            _ => None,
        }
    }
    pub fn custom_rate(&self) -> Option<&super::CustomRateObservation> {
        match &self.rate {
            ConversionRate::SavedCustom(value) => Some(value),
            _ => None,
        }
    }
    pub fn manual_rate(&self) -> Option<&ManualRateObservation> {
        match &self.rate {
            ConversionRate::Manual(value) => Some(value),
            _ => None,
        }
    }
    pub fn selection_reason(&self) -> &str {
        &self.selection_reason
    }
    pub fn rate_date(&self) -> Option<Date> {
        match &self.rate {
            ConversionRate::SameCurrency => None,
            ConversionRate::Official(value) => Some(value.rate_date),
            ConversionRate::SavedCustom(value) => Some(value.rate_date),
            ConversionRate::Manual(value) => Some(value.rate_date),
        }
    }
    pub fn quote(&self) -> Option<DirectQuote> {
        match &self.rate {
            ConversionRate::SameCurrency => None,
            ConversionRate::Official(value) => Some(value.quote),
            ConversionRate::SavedCustom(value) => Some(value.quote),
            ConversionRate::Manual(value) => Some(value.quote),
        }
    }
    pub fn determination_method(&self) -> &'static str {
        match self.rate {
            ConversionRate::SameCurrency => "same_currency",
            ConversionRate::Official(_) => "official",
            ConversionRate::SavedCustom(_) => "saved_custom",
            ConversionRate::Manual(_) => "manual",
        }
    }
    pub fn rounding_method(&self) -> &'static str {
        match self.rounding {
            common::proto::komp_ac::table_definition::MoneyRounding::None => "none",
            common::proto::komp_ac::table_definition::MoneyRounding::HalfUp => "half_up",
        }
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
pub enum ExchangeRateError {
    #[error("Invalid exchange-rate configuration: {0}")]
    InvalidConfiguration(String),
    #[error("Invalid provider date range: {from} through {through}")]
    InvalidDateRange { from: Date, through: Date },
    #[error("Official rate source data is invalid: {0}")]
    ProviderData(String),
    #[error("Provider request failed: {0}")]
    Network(String),
    #[error("Exchange-rate database operation failed: {0}")]
    Database(String),
    #[error("Exchange-rate scheduling failed: {0}")]
    Scheduling(String),
    #[error(
        "Rates are verified only through {verified_through:?}, but {required_through} is required"
    )]
    CoverageIncomplete {
        verified_through: Option<Date>,
        required_through: Date,
    },
    #[error("Currency {currency} has no official direct rate applicable to {date}")]
    UnsupportedCurrencyForDate { currency: String, date: Date },
    #[error("Custom {currency} rate for {date} is unusable: {reason}")]
    InvalidCustomRate {
        currency: String,
        date: Date,
        reason: String,
    },
    #[error("No custom {currency} rate was entered for {date}")]
    CustomRateNotEntered { currency: String, date: Date },
    #[error("Profile '{profile}' does not exist")]
    UnknownProfile { profile: String },
    #[error("Profile '{profile}' has no custom exchange-rate table")]
    CustomRateTableMissing { profile: String },
    #[error("Invalid currency code: {0}")]
    InvalidCurrency(String),
    #[error("Invalid exchange-rate selection: {0}")]
    InvalidRateSelection(String),
    #[error("Exchange-rate arithmetic failed: {0}")]
    Arithmetic(String),
    #[error("Conversion evidence is invalid: {0}")]
    InvalidEvidence(String),
}

impl From<sqlx::Error> for ExchangeRateError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error.to_string())
    }
}

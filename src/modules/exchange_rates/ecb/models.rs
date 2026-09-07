use jiff::civil::Date;
use rust_decimal::Decimal;

use crate::modules::exchange_rates::CurrencyCode;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedEcbObservation {
    pub rate_date: Date,
    pub currency: CurrencyCode,
    pub units_per_eur: Decimal,
    pub observation_hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedEcbPayload {
    pub source_payload: Vec<u8>,
    pub source_payload_hash: String,
    pub observations: Vec<ParsedEcbObservation>,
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

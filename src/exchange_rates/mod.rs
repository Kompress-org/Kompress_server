//! Provider-neutral direct exchange-rate contracts.
//!
//! A conversion consumes one foreign currency and produces the profile's
//! accounting currency from one bilateral observation. There is deliberately
//! no route graph, pivot, triangulation, or chained evidence model here.

mod currency;
pub mod ecb;
pub mod grpc;
pub mod settings;

use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use sqlx::PgConnection;

pub use currency::CurrencyCode;
pub use ecb::{
    ACTIVE_RATE_INDEX, ConversionRate, CustomRateObservation, DirectConversion,
    DirectConversionContext, ECB_DATA_ENDPOINT, EcbImportOutcome, EcbImporter, EcbPipelineStatus,
    EcbRateObservation, ExchangeRateError, ManualRateObservation, ParsedEcbObservation,
    PostedValueReference, ResolvedExchangeRateSelection, convert_to_eur,
    convert_to_eur_with_custom_rate, ecb_history_start, ecb_observation_on, ecb_pipeline_status,
    latest_verifiable_date, next_import_at, parse_ecb_csv, preview_direct_conversion,
    required_publication_date, resolve_exchange_rate_selection, save_conversion_evidence,
    save_conversion_evidence_in_transaction, sha256_hex, spawn_ecb_importer,
};
pub(crate) use ecb::{
    constrain_custom_rate_table, convert_to_eur_with_selection_on_connection,
    duplicate_custom_rate_status, validate_custom_rate_post_input, validate_custom_rate_put_input,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectRateRequest {
    pub foreign_currency: CurrencyCode,
    pub accounting_currency: CurrencyCode,
    pub context: DirectConversionContext,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectQuote {
    pub accounting_currency: CurrencyCode,
    pub accounting_units: Decimal,
    pub foreign_currency: CurrencyCode,
    pub foreign_units: Decimal,
}

impl DirectQuote {
    pub fn new(
        accounting_currency: CurrencyCode,
        accounting_units: Decimal,
        foreign_currency: CurrencyCode,
        foreign_units: Decimal,
    ) -> Result<Self, ExchangeRateError> {
        if accounting_currency == foreign_currency
            || accounting_units <= Decimal::ZERO
            || foreign_units <= Decimal::ZERO
        {
            return Err(ExchangeRateError::InvalidRateSelection(
                "a direct quote requires two currencies and positive units".to_string(),
            ));
        }
        Ok(Self {
            accounting_currency,
            accounting_units,
            foreign_currency,
            foreign_units,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectOfficialObservation {
    pub source_id: &'static str,
    pub observation_id: i64,
    pub quote: DirectQuote,
    pub rate_date: Date,
    pub fetched_at: Timestamp,
    pub source_payload_hash: String,
    pub observation_hash: String,
    pub import_batch_id: i64,
    pub source_endpoint: String,
}

#[tonic::async_trait]
pub trait DirectRateSource: Send + Sync {
    fn id(&self) -> &'static str;
    fn accounting_currency(&self) -> CurrencyCode;
    fn supports_foreign_currency(&self, currency: CurrencyCode) -> bool;
    async fn resolve_official(
        &self,
        connection: &mut PgConnection,
        request: DirectRateRequest,
    ) -> Result<DirectOfficialObservation, ExchangeRateError>;
    async fn validate_official(
        &self,
        connection: &mut PgConnection,
        observation: &DirectOfficialObservation,
        context: DirectConversionContext,
    ) -> Result<(), ExchangeRateError>;
}

pub fn source(source_id: &str) -> Option<&'static dyn DirectRateSource> {
    match source_id {
        ecb::ECB_SOURCE_ID => Some(&ecb::ECB_DIRECT_RATE_SOURCE),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn direct_quote_names_both_sides_without_a_route() {
        let quote = DirectQuote::new(
            CurrencyCode::eur(),
            dec!(1),
            CurrencyCode::from_user_input("CZK").unwrap(),
            dec!(24.153),
        )
        .unwrap();
        assert_eq!(quote.accounting_currency.code(), "EUR");
        assert_eq!(quote.accounting_units, dec!(1));
        assert_eq!(quote.foreign_currency.code(), "CZK");
        assert_eq!(quote.foreign_units, dec!(24.153));
    }

    #[test]
    fn ecb_is_registered_only_for_eur_accounting() {
        let provider = source("ecb").unwrap();
        assert_eq!(provider.accounting_currency(), CurrencyCode::eur());
        assert!(provider.supports_foreign_currency(CurrencyCode::from_user_input("CZK").unwrap()));
        assert!(source("unknown").is_none());
    }
}

use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::capability::ExchangeRatesCapability;
use crate::currency_conversion::{
    ConversionDetails, ConversionQuote, ConversionRequest, CurrencyConversion, ConversionContext, ConversionResult, ConversionRecord,
};

impl CurrencyConversion for ExchangeRatesCapability {
    async fn record(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        request: &ConversionRequest,
        context: &ConversionContext,
        result: &ConversionResult,
    ) -> Result<ConversionRecord, Status> {
        let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
            .bind(&request.profile_name).fetch_one(&mut **tx).await
            .map_err(|error| crate::error::internal(error.to_string()))?;
        super::storage::insert(tx, schema_id, request, context, result).await
    }

    async fn quote(
        &self,
        connection: &mut PgConnection,
        request: &ConversionRequest,
    ) -> Result<ConversionQuote, Status> {
        if request.original.currency() == request.target_currency && request.selection.is_some() {
            return Err(Status::invalid_argument(
                "exchange_rate_selection is allowed only when the amount requires currency conversion",
            ));
        }
        self.validate_currency(
            connection,
            &request.profile_name,
            request.original.currency(),
            true,
        )
        .await?;
        let selection = super::resolve_exchange_rate_selection(
            request
                .selection
                .as_ref()
                .map(|selection| serde_json::from_value(selection.clone())
                    .map_err(|error| Status::invalid_argument(format!("Invalid exchange-rate selection: {error}")))
                    .and_then(super::options::Selection::from_proto)
                    .map(|selection| selection.to_proto()))
                .transpose()?,
            request.basis_date,
        )
        .map_err(error)?;
        let date_rule = selection.date_rule();
        let source = selection.source();
        let conversion = super::convert_to_accounting_with_selection_on_connection(
            connection,
            &request.profile_name,
            request.original,
            selection,
        )
        .await
        .map_err(error)?
        .rounded(request.rounding)
        .map_err(error)?;
        let converted = conversion.accounting_money().map_err(error)?;
        if converted.currency() != request.target_currency {
            return Err(Status::failed_precondition(
                "The exchange_rates module converts into the profile's accounting currency",
            ));
        }
        let official = conversion.official_observation();
        let custom = conversion.custom_rate();
        Ok(ConversionQuote {
            converted,
            details: ConversionDetails {
                source_id: conversion.source_id().to_string(),
                method: conversion.determination_method().to_string(),
                context: conversion.context().database_name().to_string(),
                rate_date: conversion.rate_date(),
                target_units: conversion.quote().map(|quote| quote.accounting_units()),
                source_units: conversion.quote().map(|quote| quote.foreign_units()),
                reason: conversion.selection_reason().to_string(),
                evidence: serde_json::json!({
                    "version": 1,
                    "applied_date_rule": i32::from(date_rule),
                    "applied_source": i32::from(source),
                    "official_observation_id": official.map(|value| value.id),
                    "observation_hash": official.map(|value| &value.observation_hash),
                    "source_payload_hash": official.map(|value| &value.source_payload_hash),
                    "rate_fetched_at": official.map(|value| value.fetched_at.to_string()),
                    "import_batch_id": official.map(|value| value.import_batch_id),
                    "source_endpoint": official.map(|value| &value.source_endpoint),
                    "custom_rate_table_definition_id": custom.map(|value| value.table_definition_id),
                    "custom_rate_record_id": custom.map(|value| value.record_id),
                    "custom_rate_row_revision": custom.map(|value| value.row_revision),
                    "custom_rate_note": custom.map(|value| &value.note),
                }),
            },
        })
    }

    async fn validate_currency(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        currency: &'static rusty_money::iso::Currency,
        require_coverage: bool,
    ) -> Result<(), Status> {
        super::settings::require_enabled_currency(
            connection,
            profile_name,
            super::CurrencyCode::from_iso(currency),
            require_coverage,
        )
        .await
    }

    async fn validate_source(&self, source_id: &str) -> Result<(), Status> {
        if super::source(source_id).is_none() {
            return Err(Status::invalid_argument("Unknown exchange-rate source"));
        }
        Ok(())
    }
}

fn error(error: super::ExchangeRateError) -> Status {
    use super::ExchangeRateError;
    match error {
        ExchangeRateError::InvalidCurrency(_)
        | ExchangeRateError::InvalidDateRange { .. }
        | ExchangeRateError::InvalidRateSelection(_) => Status::invalid_argument(error.to_string()),
        ExchangeRateError::UnknownProfile { .. } => Status::not_found(error.to_string()),
        ExchangeRateError::ModuleDisabled
        | ExchangeRateError::CoverageIncomplete { .. }
        | ExchangeRateError::UnsupportedCurrencyForDate { .. }
        | ExchangeRateError::InvalidCustomRate { .. }
        | ExchangeRateError::CustomRateNotEntered { .. }
        | ExchangeRateError::CustomRateTableMissing { .. } => {
            Status::failed_precondition(error.to_string())
        }
        ExchangeRateError::Arithmetic(_) => Status::out_of_range(error.to_string()),
        _ => crate::error::internal(error.to_string()),
    }
}

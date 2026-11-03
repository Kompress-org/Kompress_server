use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::capability::ExchangeRatesCapability;
use crate::currency_conversion::{
    ConversionContext, ConversionDetails, ConversionQuote, ConversionRecord, ConversionRequest,
    ConversionResult, CurrencyConversion, CurrencyConversionOptions,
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
            .bind(&request.profile_name)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(error.to_string()))?;
        super::storage::insert(tx, schema_id, request, context, result).await
    }

    async fn quote(
        &self,
        connection: &mut PgConnection,
        request: &ConversionRequest,
    ) -> Result<ConversionQuote, Status> {
        if request.original.currency() == request.target_currency && request.options.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-99478c35ba90",
            ));
        }
        self.validate_currency(
            connection,
            &request.profile_name,
            request.original.currency(),
            true,
        )
        .await?;
        self.validate_currency(
            connection,
            &request.profile_name,
            request.target_currency,
            true,
        )
        .await?;
        let selection = super::resolve_exchange_rate_selection(
            super::options::selection_for_request(request)?,
            request.basis_date,
        )
        .map_err(error)?;
        let date_rule = selection.date_rule();
        let source = selection.source();
        let conversion = super::convert_with_selection_on_connection(
            connection,
            &request.profile_name,
            request.original,
            super::CurrencyCode::from_iso(request.target_currency),
            selection,
        )
        .await
        .map_err(|cause| {
            let missing_rate = matches!(cause,
                super::ExchangeRateError::UnsupportedCurrencyForDate { .. }
                | super::ExchangeRateError::CoverageIncomplete { .. }
                | super::ExchangeRateError::CustomRateNotEntered { .. });
            let status = error(cause);
            if missing_rate && request.options.is_none()
                && request.purpose == crate::currency_conversion::ConversionPurpose::RowValue
            {
                crate::column_types::conversion::rate_selection_required(status)
            } else {
                status
            }
        })?
        .rounded(request.rounding);
        let converted = conversion.converted_money();
        if converted.currency() != request.target_currency {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-93894b8ed106",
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
                // Converted = original * target_units / source_units, in either direction.
                target_units: conversion.quote().map(|quote| {
                    if quote.accounting_currency().as_iso() == request.target_currency {
                        quote.accounting_units()
                    } else {
                        quote.foreign_units()
                    }
                }),
                source_units: conversion.quote().map(|quote| {
                    if quote.accounting_currency().as_iso() == request.target_currency {
                        quote.foreign_units()
                    } else {
                        quote.accounting_units()
                    }
                }),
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

    async fn recorded_options(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        evidence_id: i64,
    ) -> Result<Option<CurrencyConversionOptions>, Status> {
        super::storage::recorded_options(connection, profile_name, evidence_id).await
    }

    async fn validate_currency(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        currency: &'static rusty_money::iso::Currency,
        require_coverage: bool,
    ) -> Result<(), Status> {
        super::settings_read::require_enabled_currency(
            connection,
            profile_name,
            super::CurrencyCode::from_iso(currency),
            require_coverage,
        )
        .await
    }

    async fn validate_source(&self, source_id: &str) -> Result<(), Status> {
        if super::source(source_id).is_none() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-29ec6b3679c1",
            ));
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
        ExchangeRateError::Arithmetic(error) => crate::error::money(error),
        ExchangeRateError::Internal(status) => status,
        _ => crate::error::from_error(&error),
    }
}

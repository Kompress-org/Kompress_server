use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::capability::ExchangeRatesCapability;
use crate::currency_conversion::{
    ConversionContext, ConversionDetails, ConversionQuote, ConversionRecord, ConversionRequest,
    ConversionResult, CurrencyConversion,
};

impl ExchangeRatesCapability {
    pub(crate) async fn record_rate(
        &self,
        connection: &mut PgConnection,
        profile: &str,
        accounting: &'static rusty_money::iso::Currency,
        foreign: &'static rusty_money::iso::Currency,
        basis: jiff::civil::Date,
        publication: Option<jiff::civil::Date>,
    ) -> Result<Option<(jiff::civil::Date, rust_decimal::Decimal)>, Status> {
        use super::{CurrencyCode, DirectConversionContext, ExchangeRateError};
        let accounting = CurrencyCode::from_iso(accounting);
        let foreign = CurrencyCode::from_iso(foreign);
        let source = match super::settings_read::resolve_profile_source(
            connection, profile, accounting, foreign, None,
        ).await {
            Ok((source, _)) => source,
            Err(ExchangeRateError::InvalidRateSelection(_)) => return Ok(None),
            Err(cause) => return Err(error(cause)),
        };
        let context = match publication {
            Some(publication_date) => DirectConversionContext::SpecificPublicationDate {
                basis_date: publication_date, publication_date,
            },
            None => DirectConversionContext::OrdinaryTransaction { transaction_date: basis },
        };
        let observation = match super::super::rates::conversion::official_rate(
            connection, &source, accounting, foreign, context,
        ).await {
            Ok(rate) => rate,
            Err(ExchangeRateError::UnsupportedCurrencyForDate { .. }
                | ExchangeRateError::CoverageIncomplete { .. }
                | ExchangeRateError::InvalidDateRange { .. }) => return Ok(None),
            Err(cause) => return Err(error(cause)),
        };
        let quote = observation.quote;
        let rate = quote.foreign_units().checked_div(quote.accounting_units())
            .ok_or_else(|| crate::error::internal("Invalid exchange rate units"))?;
        Ok(Some((observation.rate_date, rate)))
    }
}

impl CurrencyConversion for ExchangeRatesCapability {
    async fn record(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        request: &ConversionRequest,
        context: &ConversionContext,
        result: &ConversionResult,
    ) -> Result<ConversionRecord, Status> {
        let schema_id = crate::catalog::repo::profiles::id_by_name(&mut **tx, &request.profile_name)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(|error| crate::error::internal(error.to_string()))?;
        super::storage::insert(tx, schema_id, request, context, result).await
    }

    async fn quote(
        &self,
        connection: &mut PgConnection,
        request: &ConversionRequest,
    ) -> Result<ConversionQuote, Status> {
        quote(connection, request, false).await?.ok_or_else(|| {
            crate::error::internal("A required exchange-rate quote is missing")
        })
    }

    async fn quote_row(
        &self,
        connection: &mut PgConnection,
        request: &ConversionRequest,
    ) -> Result<Option<ConversionQuote>, Status> {
        quote(connection, request, true).await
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

async fn quote(
    connection: &mut PgConnection,
    request: &ConversionRequest,
    waiting_allowed: bool,
) -> Result<Option<ConversionQuote>, Status> {
    if request.original.currency() == request.target_currency && request.options.is_some() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-99478c35ba90",
        ));
    }
    let selection = super::resolve_exchange_rate_selection(
        super::options::selection_for_request(request)?,
        request.basis_date,
    )
    .map_err(error)?;
    ExchangeRatesCapability.validate_currency(
        connection,
        &request.profile_name,
        request.original.currency(),
        !waiting_allowed && selection.custom_rate_record_id.is_none(),
    )
    .await?;
    ExchangeRatesCapability.validate_currency(
        connection,
        &request.profile_name,
        request.target_currency,
        !waiting_allowed && selection.custom_rate_record_id.is_none(),
    )
    .await?;
    let date_rule = selection.date_rule();
    let source = selection.source();
    let conversion = super::convert_with_selection_on_connection(
        connection,
        &request.profile_name,
        request.original,
        super::CurrencyCode::from_iso(request.target_currency),
        selection,
    )
    .await;
    let conversion = match conversion {
        Ok(conversion) => conversion,
        Err(super::ExchangeRateError::UnsupportedCurrencyForDate { .. }
            | super::ExchangeRateError::CoverageIncomplete { .. }
            | super::ExchangeRateError::CustomRateNotEntered { .. }) if waiting_allowed => return Ok(None),
        Err(cause) => return Err(error(cause)),
    }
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
    Ok(Some(ConversionQuote {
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
    }))
}

/// The message key and arguments of an exchange-rate error the user can act on.
pub(in crate::modules::exchange_rates) fn message(
    error: &super::ExchangeRateError,
) -> Option<(&'static str, Vec<(&'static str, String)>)> {
    use super::ExchangeRateError;
    Some(match error {
        ExchangeRateError::InvalidCurrency(detail) => {
            ("server-template-096e824e6b1b", vec![("detail0", detail.clone())])
        }
        ExchangeRateError::InvalidDateRange { from, through } => (
            "server-template-d12ce0b8f7f3",
            vec![("v0", from.to_string()), ("v1", through.to_string())],
        ),
        ExchangeRateError::InvalidRateSelection(detail) => {
            ("server-final-b2a876fbf1eb", vec![("detail0", detail.clone())])
        }
        ExchangeRateError::UnknownProfile { profile } => {
            ("server-template-0193c743366f", vec![("v0", profile.clone())])
        }
        ExchangeRateError::ModuleDisabled => ("server-final-879da0eef430", Vec::new()),
        ExchangeRateError::UnsupportedCurrencyForDate { currency, date } => (
            "server-final-90088b4cc444",
            vec![("v0", currency.clone()), ("v1", date.to_string())],
        ),
        ExchangeRateError::InvalidCustomRate { currency, date, reason } => (
            "server-final-b7904611dfaa",
            vec![
                ("v0", currency.clone()),
                ("v1", date.to_string()),
                ("detail2", reason.clone()),
            ],
        ),
        ExchangeRateError::CustomRateNotEntered { currency, date } => (
            "server-final-2bbf5537c043",
            vec![("v0", currency.clone()), ("v1", date.to_string())],
        ),
        ExchangeRateError::CustomRateTableMissing { profile } => {
            ("server-final-df576ddee3a6", vec![("v0", profile.clone())])
        }
        _ => return None,
    })
}

pub(super) fn error(error: super::ExchangeRateError) -> Status {
    use super::ExchangeRateError;
    if let Some((key, args)) = message(&error) {
        let code = match error {
            ExchangeRateError::InvalidCurrency(_)
            | ExchangeRateError::InvalidDateRange { .. }
            | ExchangeRateError::InvalidRateSelection(_) => tonic::Code::InvalidArgument,
            ExchangeRateError::UnknownProfile { .. } => tonic::Code::NotFound,
            _ => tonic::Code::FailedPrecondition,
        };
        return crate::i18n::status_args(code, key, &args);
    }
    match error {
        ExchangeRateError::Arithmetic(error) => crate::error::money(error),
        ExchangeRateError::Internal(status) => status,
        _ => crate::error::from_error(&error),
    }
}

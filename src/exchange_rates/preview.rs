use common::proto::komp_ac::exchange_rates::{
    PreviewDirectConversionRequest, PreviewDirectConversionResponse,
};
use jiff::civil::Date;
use sqlx::PgPool;
use tonic::Status;

use super::{
    ExchangeRateError, convert_to_accounting_with_selection_on_connection,
    resolve_exchange_rate_selection,
};
use crate::column_types::money::{money_from_decimal, parse_decimal_exact};

pub async fn preview_direct_conversion(
    pool: &PgPool,
    request: PreviewDirectConversionRequest,
) -> Result<PreviewDirectConversionResponse, Status> {
    if request.original_amount != request.original_amount.trim() {
        return Err(Status::invalid_argument(
            "original_amount cannot have leading or trailing whitespace",
        ));
    }
    let amount = parse_decimal_exact(&request.original_amount)
        .map_err(|_| Status::invalid_argument("original_amount must be an exact decimal string"))?;
    if request.conversion_basis_date != request.conversion_basis_date.trim() {
        return Err(Status::invalid_argument(
            "conversion_basis_date cannot have leading or trailing whitespace",
        ));
    }
    let conversion_basis_date_text = request.conversion_basis_date.as_str();
    let conversion_basis_date = Date::strptime("%Y-%m-%d", conversion_basis_date_text)
        .ok()
        .filter(|date| date.to_string() == conversion_basis_date_text)
        .ok_or_else(|| Status::invalid_argument("conversion_basis_date must use YYYY-MM-DD"))?;
    if request.profile_name.trim().is_empty() {
        return Err(Status::invalid_argument("profile_name is required"));
    }
    let original_money =
        money_from_decimal(amount, &request.original_currency).map_err(Status::invalid_argument)?;
    let settings =
        crate::exchange_rates::settings::get_profile_settings(pool, &request.profile_name).await?;
    if request.exchange_rate_selection.is_some()
        && original_money.currency().iso_alpha_code == settings.accounting_currency
    {
        return Err(Status::invalid_argument(
            "exchange_rate_selection is allowed only when the amount requires currency conversion",
        ));
    }
    let currency = super::CurrencyCode::from_iso(original_money.currency());
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    if currency.code() != settings.accounting_currency {
        crate::exchange_rates::settings::require_enabled_currency(
            &mut connection,
            &request.profile_name,
            currency,
            true,
        )
        .await?;
    }
    let selection =
        resolve_exchange_rate_selection(request.exchange_rate_selection, conversion_basis_date)
            .map_err(conversion_error_to_status)?;
    let applied_date_rule = selection.date_rule() as i32;
    let applied_source = selection.source() as i32;
    let conversion = convert_to_accounting_with_selection_on_connection(
        &mut connection,
        &request.profile_name,
        original_money,
        selection,
    )
    .await
    .map_err(conversion_error_to_status)?;
    let (
        official_observation_id,
        observation_hash,
        source_payload_hash,
        rate_fetched_at,
        import_batch_id,
        source_endpoint,
    ) = if let Some(observation) = conversion.official_observation() {
        (
            Some(observation.id),
            Some(observation.observation_hash.clone()),
            Some(observation.source_payload_hash.clone()),
            Some(observation.fetched_at.to_string()),
            Some(observation.import_batch_id),
            Some(observation.source_endpoint.clone()),
        )
    } else {
        (None, None, None, None, None, None)
    };
    let custom = conversion.custom_rate();

    Ok(PreviewDirectConversionResponse {
        original_amount: conversion.original_money().amount().to_string(),
        original_currency: conversion.original_currency().code().to_string(),
        converted_amount: conversion.accounting_money().map_err(conversion_error_to_status)?.amount().to_string(),
        accounting_currency: conversion.accounting_currency().code().to_string(),
        conversion_basis_date: conversion_basis_date.to_string(),
        determination_method: conversion.determination_method().to_string(),
        rounding_method: conversion.rounding_method().to_string(),
        rate_date: conversion.rate_date().map(|date| date.to_string()),
        accounting_units: conversion
            .quote()
            .map(|quote| quote.accounting_units().to_string()),
        foreign_currency: conversion
            .quote()
            .map(|quote| quote.foreign_currency().code().to_string()),
        foreign_units: conversion
            .quote()
            .map(|quote| quote.foreign_units().to_string()),
        source_id: conversion.source_id().to_string(),
        official_observation_id,
        observation_hash,
        source_payload_hash,
        rate_fetched_at,
        import_batch_id,
        source_endpoint,
        custom_rate_table_definition_id: custom.map(|custom| custom.table_definition_id),
        custom_rate_record_id: custom.map(|custom| custom.record_id),
        custom_rate_row_revision: custom.map(|custom| custom.row_revision),
        custom_rate_note: custom.map(|custom| custom.note.clone()),
        applied_date_rule,
        applied_source,
        selection_reason: conversion.selection_reason().to_string(),
    })
}

fn conversion_error_to_status(error: ExchangeRateError) -> Status {
    match error {
        ExchangeRateError::InvalidCurrency(_)
        | ExchangeRateError::InvalidDateRange { .. }
        | ExchangeRateError::InvalidRateSelection(_) => Status::invalid_argument(error.to_string()),
        ExchangeRateError::UnknownProfile { .. } => Status::not_found(error.to_string()),
        ExchangeRateError::CoverageIncomplete { .. }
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

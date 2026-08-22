use common::proto::komp_ac::ecb::{PreviewEcbConversionRequest, PreviewEcbConversionResponse};
use jiff::civil::Date;
use sqlx::{PgPool, Row};
use tonic::Status;

use super::{EcbCurrency, EcbError, convert_to_native_currency_with_selection, resolve_exchange_rate_selection};
use crate::column_types::money::{money_from_decimal, parse_decimal_exact};

pub async fn preview_ecb_conversion(
    pool: &PgPool,
    request: PreviewEcbConversionRequest,
) -> Result<PreviewEcbConversionResponse, Status> {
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
    let native_currency = profile_native_currency(pool, &request.profile_name).await?;
    if request.exchange_rate_selection.is_some()
        && EcbCurrency::from_iso(original_money.currency()) == native_currency
    {
        return Err(Status::invalid_argument(
            "exchange_rate_selection is allowed only when the amount requires currency conversion",
        ));
    }
    let selection = resolve_exchange_rate_selection(
        request.exchange_rate_selection,
        conversion_basis_date,
    )
    .map_err(conversion_error_to_status)?;
    let applied_date_rule = selection.date_rule() as i32;
    let applied_source = selection.source() as i32;
    let conversion = convert_to_native_currency_with_selection(
        pool,
        &request.profile_name,
        original_money,
        native_currency,
        selection,
    )
    .await
    .map_err(conversion_error_to_status)?;

    // The final hop is whichever one actually produced converted_amount: the
    // euro-to-native leg when the profile's books are not in EUR, otherwise the
    // original-currency-to-euro leg, or neither when no conversion was needed at all.
    let (
        determination_method,
        rate_date,
        units_per_eur,
        rate_observation_id,
        custom_rate_table_definition_id,
        custom_rate_record_id,
        custom_rate_row_revision,
        custom_rate_note,
        selection_reason,
    ) = if let Some(from_eur) = conversion.from_eur() {
        (
            from_eur.determination_method().to_string(),
            from_eur.rate_date(),
            from_eur.units_per_eur(),
            from_eur.rate_observation().map(|observation| observation.id),
            from_eur.custom_rate().map(|custom| custom.table_definition_id),
            from_eur.custom_rate().map(|custom| custom.record_id),
            from_eur.custom_rate().map(|custom| custom.row_revision),
            from_eur.custom_rate().map(|custom| custom.note.clone()),
            from_eur.selection_reason().to_string(),
        )
    } else if let Some(to_eur) = conversion.to_eur() {
        (
            to_eur.determination_method().to_string(),
            to_eur.rate_date(),
            to_eur.units_per_eur(),
            to_eur.rate_observation().map(|observation| observation.id),
            to_eur.custom_rate().map(|custom| custom.table_definition_id),
            to_eur.custom_rate().map(|custom| custom.record_id),
            to_eur.custom_rate().map(|custom| custom.row_revision),
            to_eur.custom_rate().map(|custom| custom.note.clone()),
            to_eur.selection_reason().to_string(),
        )
    } else {
        (
            "already_native_currency".to_string(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            String::new(),
        )
    };
    let (observation_hash, source_payload_hash, rate_fetched_at, import_batch_id, source_endpoint) =
        if let Some(observation_id) = rate_observation_id {
            let row = sqlx::query(
                r#"SELECT observation.observation_hash, observation.source_payload_hash,
                          observation.fetched_at, observation.import_batch_id, batch.endpoint
                   FROM ecb_reference_rate_observations observation
                   JOIN ecb_import_batches batch ON batch.id = observation.import_batch_id
                   WHERE observation.id = $1"#,
            )
            .bind(observation_id)
            .fetch_one(pool)
            .await
            .map_err(|error| crate::error::internal(format!("ECB source lookup failed: {error}")))?;
            (
                Some(row.try_get::<String, _>("observation_hash").map_err(row_error)?),
                Some(
                    row.try_get::<String, _>("source_payload_hash")
                        .map_err(row_error)?,
                ),
                Some(
                    row.try_get::<jiff_sqlx::Timestamp, _>("fetched_at")
                        .map_err(row_error)?
                        .to_jiff()
                        .to_string(),
                ),
                Some(row.try_get::<i64, _>("import_batch_id").map_err(row_error)?),
                Some(row.try_get::<String, _>("endpoint").map_err(row_error)?),
            )
        } else {
            (None, None, None, None, None)
        };

    Ok(PreviewEcbConversionResponse {
        original_amount: conversion.original_money().amount().to_string(),
        original_currency: conversion.original_currency().code().to_string(),
        converted_amount: conversion.native_money().amount().to_string(),
        conversion_basis_date: conversion_basis_date.to_string(),
        determination_method,
        rounding_method: super::NO_ROUNDING_METHOD.to_string(),
        rate_date: rate_date.map(|date| date.to_string()),
        units_per_eur: units_per_eur.map(|rate| rate.to_string()),
        rate_observation_id,
        observation_hash,
        source_payload_hash,
        rate_fetched_at,
        import_batch_id,
        source_endpoint,
        custom_rate_table_definition_id,
        custom_rate_record_id,
        custom_rate_row_revision,
        custom_rate_note,
        applied_date_rule,
        applied_source,
        selection_reason,
        converted_currency: conversion.native_money().currency().iso_alpha_code.to_string(),
        via_two_hop_conversion: conversion.to_eur().is_some() && conversion.from_eur().is_some(),
    })
}

/// The currency a profile keeps its books in, so a preview reflects what posting
/// would actually do for that profile. A profile whose accounting has not been
/// provisioned yet has no recorded currency; previewing then defaults to EUR, the
/// same currency every profile was limited to before native currencies other than
/// EUR were supported.
async fn profile_native_currency(pool: &PgPool, profile_name: &str) -> Result<EcbCurrency, Status> {
    let accounting_currency = sqlx::query_scalar::<_, Option<String>>(
        r#"SELECT accounting_currency FROM schemas WHERE name = $1"#,
    )
    .bind(profile_name)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to resolve profile: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' was not found")))?;
    match accounting_currency {
        Some(currency) => EcbCurrency::from_stored_code(&currency).map_err(|_| {
            crate::error::internal(format!(
                "Profile '{profile_name}' has an invalid stored accounting currency"
            ))
        }),
        None => Ok(EcbCurrency::eur()),
    }
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("ECB source lookup failed: {error}"))
}

fn conversion_error_to_status(error: EcbError) -> Status {
    match error {
        EcbError::InvalidCurrency(_)
        | EcbError::InvalidDateRange { .. }
        | EcbError::InvalidRateSelection(_) => {
            Status::invalid_argument(error.to_string())
        }
        EcbError::UnknownProfile { .. } => Status::not_found(error.to_string()),
        EcbError::CoverageIncomplete { .. }
        | EcbError::UnsupportedCurrencyForDate { .. }
        | EcbError::InvalidCustomRate { .. }
        | EcbError::CustomRateNotEntered { .. }
        | EcbError::CustomRateTableMissing { .. } => Status::failed_precondition(error.to_string()),
        EcbError::ArithmeticOverflow => Status::out_of_range(error.to_string()),
        _ => crate::error::internal(error.to_string()),
    }
}

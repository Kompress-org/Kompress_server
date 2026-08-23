use common::proto::komp_ac::ecb::{PreviewEcbConversionRequest, PreviewEcbConversionResponse};
use jiff::civil::Date;
use sqlx::PgPool;
use tonic::Status;

use super::{
    EcbCurrency, EcbError, convert_to_native_currency_with_selection, native_currency_rate_source,
    resolve_exchange_rate_selection,
};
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
    let (native_currency, native_source) = native_currency_rate_source(
        pool,
        &request.profile_name,
        conversion_basis_date,
    )
    .await
    .map_err(conversion_error_to_status)?;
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
        native_source,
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
        units_per_pivot,
        rate_observation_id,
        custom_rate_table_definition_id,
        custom_rate_record_id,
        custom_rate_row_revision,
        custom_rate_note,
        selection_reason,
    ) = if let Some(from_eur) = conversion.from_pivot() {
        (
            from_eur.determination_method().to_string(),
            from_eur.rate_date(),
            from_eur.units_per_pivot(),
            from_eur
                .rate_observation()
                .map(|observation| observation.observation_id),
            from_eur.custom_rate().map(|custom| custom.table_definition_id),
            from_eur.custom_rate().map(|custom| custom.record_id),
            from_eur.custom_rate().map(|custom| custom.row_revision),
            from_eur.custom_rate().map(|custom| custom.note.clone()),
            from_eur.selection_reason().to_string(),
        )
    } else if let Some(to_eur) = conversion.into_pivot() {
        (
            to_eur.determination_method().to_string(),
            to_eur.rate_date(),
            to_eur.units_per_pivot(),
            to_eur
                .rate_observation()
                .map(|observation| observation.observation_id),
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
    let official_observation = conversion
        .from_pivot()
        .and_then(|hop| hop.rate_observation())
        .or_else(|| {
            conversion
                .into_pivot()
                .and_then(|hop| hop.rate_observation())
        });
    let observation_hash = official_observation.map(|value| value.observation_hash.clone());
    let source_payload_hash =
        official_observation.map(|value| value.source_payload_hash.clone());
    let rate_fetched_at = official_observation.map(|value| value.fetched_at.to_string());
    let import_batch_id = official_observation.and_then(|value| value.import_batch_id);
    let source_endpoint = official_observation.map(|value| value.source_endpoint.clone());

    Ok(PreviewEcbConversionResponse {
        original_amount: conversion.original_money().amount().to_string(),
        original_currency: conversion.original_currency().code().to_string(),
        converted_amount: conversion.native_money().amount().to_string(),
        conversion_basis_date: conversion_basis_date.to_string(),
        determination_method,
        rounding_method: super::NO_ROUNDING_METHOD.to_string(),
        rate_date: rate_date.map(|date| date.to_string()),
        units_per_pivot: units_per_pivot.map(|rate| rate.to_string()),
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
        via_two_hop_conversion: conversion.into_pivot().is_some() && conversion.from_pivot().is_some(),
    })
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
        | EcbError::CustomRateTableMissing { .. }
        | EcbError::RateSourcePolicyMissing { .. } => Status::failed_precondition(error.to_string()),
        EcbError::NoRateSourceForCurrency { .. } => Status::invalid_argument(error.to_string()),
        EcbError::ArithmeticOverflow => Status::out_of_range(error.to_string()),
        _ => crate::error::internal(error.to_string()),
    }
}

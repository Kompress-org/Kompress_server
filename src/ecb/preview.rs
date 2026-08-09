use common::proto::komp_ac::ecb::{
    EcbConversionContext as ProtoConversionContext, PreviewEcbConversionRequest,
    PreviewEcbConversionResponse,
};
use jiff::civil::Date;
use sqlx::PgPool;
use tonic::Status;

use super::{EcbConversionContext, EcbError, convert_to_eur, convert_to_eur_with_custom_rate};
use crate::shared::money::{money_from_decimal, parse_decimal_exact};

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
    let proto_context = ProtoConversionContext::try_from(request.conversion_context)
        .map_err(|_| Status::invalid_argument("conversion_context is invalid"))?;
    let context = match proto_context {
        ProtoConversionContext::OrdinaryTransaction => EcbConversionContext::OrdinaryTransaction {
            transaction_date: conversion_basis_date,
        },
        ProtoConversionContext::FinancialStatement => EcbConversionContext::FinancialStatement {
            statement_date: conversion_basis_date,
        },
        ProtoConversionContext::DecisiveDate => EcbConversionContext::DecisiveDate {
            decisive_date: conversion_basis_date,
        },
        ProtoConversionContext::Unspecified => {
            return Err(Status::invalid_argument("conversion_context is required"));
        }
    };

    if request.use_custom_rate && request.profile_name.trim().is_empty() {
        return Err(Status::invalid_argument(
            "profile_name is required so the profile's custom rates are consulted",
        ));
    }
    let original_money =
        money_from_decimal(amount, &request.original_currency).map_err(Status::invalid_argument)?;
    let conversion = if request.use_custom_rate {
        convert_to_eur_with_custom_rate(pool, &request.profile_name, original_money, context).await
    } else {
        convert_to_eur(pool, original_money, context).await
    }
    .map_err(conversion_error_to_status)?;
    // rate_date and units_per_eur describe whichever rate was applied. The blocks below
    // add only the provenance particular to one source or the other.
    let (
        rate_observation_id,
        observation_hash,
        source_payload_hash,
        rate_fetched_at,
        import_batch_id,
        source_endpoint,
    ) = if let Some(observation) = conversion.rate_observation() {
        let source_endpoint = sqlx::query_scalar::<_, String>(
            "SELECT endpoint FROM ecb_import_batches WHERE id = $1",
        )
        .bind(observation.import_batch_id)
        .fetch_one(pool)
        .await
        .map_err(|error| crate::shared::error::internal(format!("ECB source lookup failed: {error}")))?;
        (
            Some(observation.id),
            Some(observation.observation_hash.clone()),
            Some(observation.source_payload_hash.clone()),
            Some(observation.fetched_at.to_string()),
            Some(observation.import_batch_id),
            Some(source_endpoint),
        )
    } else {
        (None, None, None, None, None, None)
    };
    let custom = conversion.custom_rate();

    Ok(PreviewEcbConversionResponse {
        original_amount: conversion.original_money().amount().to_string(),
        original_currency: conversion.original_currency().code().to_string(),
        eur_amount: conversion.eur_money().amount().to_string(),
        conversion_context: proto_context as i32,
        conversion_basis_date: conversion_basis_date.to_string(),
        determination_method: conversion.determination_method().to_string(),
        rounding_method: conversion.rounding_method().to_string(),
        rate_date: conversion.rate_date().map(|date| date.to_string()),
        units_per_eur: conversion.units_per_eur().map(|rate| rate.to_string()),
        rate_observation_id,
        observation_hash,
        source_payload_hash,
        rate_fetched_at,
        import_batch_id,
        source_endpoint,
        custom_rate_table_definition_id: custom.map(|custom| custom.table_definition_id),
        custom_rate_record_id: custom.map(|custom| custom.record_id),
        custom_rate_row_revision: custom.map(|custom| custom.row_revision),
        custom_rate_note: custom.map(|custom| custom.note.clone()),
    })
}

fn conversion_error_to_status(error: EcbError) -> Status {
    match error {
        EcbError::InvalidCurrency(_) | EcbError::InvalidDateRange { .. } => {
            Status::invalid_argument(error.to_string())
        }
        EcbError::UnknownProfile { .. } => Status::not_found(error.to_string()),
        EcbError::CoverageIncomplete { .. }
        | EcbError::UnsupportedCurrencyForDate { .. }
        | EcbError::InvalidCustomRate { .. }
        | EcbError::CustomRateNotEntered { .. }
        | EcbError::CustomRateTableMissing { .. } => Status::failed_precondition(error.to_string()),
        EcbError::ArithmeticOverflow => Status::out_of_range(error.to_string()),
        _ => crate::shared::error::internal(error.to_string()),
    }
}

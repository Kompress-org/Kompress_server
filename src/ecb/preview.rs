use std::str::FromStr;

use chrono::NaiveDate;
use common::proto::komp_ac::ecb::{
    EcbConversionContext as ProtoConversionContext, PreviewEcbConversionRequest,
    PreviewEcbConversionResponse,
};
use rust_decimal::Decimal;
use sqlx::PgPool;
use tonic::Status;

use crate::shared::money::money_from_decimal;
use super::{EcbConversionContext, EcbError, convert_to_eur};

pub async fn preview_ecb_conversion(
    pool: &PgPool,
    request: PreviewEcbConversionRequest,
) -> Result<PreviewEcbConversionResponse, Status> {
    if request.original_amount != request.original_amount.trim() {
        return Err(Status::invalid_argument(
            "original_amount cannot have leading or trailing whitespace",
        ));
    }
    let amount = Decimal::from_str(&request.original_amount)
        .map_err(|_| Status::invalid_argument("original_amount must be an exact decimal string"))?;
    if request.anchor_date != request.anchor_date.trim() {
        return Err(Status::invalid_argument(
            "anchor_date cannot have leading or trailing whitespace",
        ));
    }
    let anchor_date_text = request.anchor_date.as_str();
    let anchor_date = NaiveDate::parse_from_str(anchor_date_text, "%Y-%m-%d")
        .ok()
        .filter(|date| date.to_string() == anchor_date_text)
        .ok_or_else(|| Status::invalid_argument("anchor_date must use YYYY-MM-DD"))?;
    let proto_context = ProtoConversionContext::try_from(request.conversion_context)
        .map_err(|_| Status::invalid_argument("conversion_context is invalid"))?;
    let context = match proto_context {
        ProtoConversionContext::OrdinaryTransaction => EcbConversionContext::OrdinaryTransaction {
            transaction_date: anchor_date,
        },
        ProtoConversionContext::FinancialStatement => EcbConversionContext::FinancialStatement {
            statement_date: anchor_date,
        },
        ProtoConversionContext::DecisiveDate => EcbConversionContext::DecisiveDate {
            decisive_date: anchor_date,
        },
        ProtoConversionContext::Unspecified => {
            return Err(Status::invalid_argument("conversion_context is required"));
        }
    };

    let original_money = money_from_decimal(amount, &request.original_currency)
        .map_err(Status::invalid_argument)?;
    let conversion = convert_to_eur(pool, original_money, context)
        .await
        .map_err(conversion_error_to_status)?;
    let (
        rate_date,
        units_per_eur,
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
        .map_err(|error| Status::internal(format!("ECB source lookup failed: {error}")))?;
        (
            Some(observation.rate_date.to_string()),
            Some(observation.units_per_eur.to_string()),
            Some(observation.id),
            Some(observation.observation_hash.clone()),
            Some(observation.source_payload_hash.clone()),
            Some(observation.fetched_at.to_rfc3339()),
            Some(observation.import_batch_id),
            Some(source_endpoint),
        )
    } else {
        (None, None, None, None, None, None, None, None)
    };

    Ok(PreviewEcbConversionResponse {
        original_amount: conversion.original_money().amount().to_string(),
        original_currency: conversion.original_currency().code().to_string(),
        eur_amount: conversion.eur_money().amount().to_string(),
        conversion_context: proto_context as i32,
        anchor_date: anchor_date.to_string(),
        determination_method: conversion.determination_method().to_string(),
        rounding_method: conversion.rounding_method().to_string(),
        rate_date,
        units_per_eur,
        rate_observation_id,
        observation_hash,
        source_payload_hash,
        rate_fetched_at,
        import_batch_id,
        source_endpoint,
    })
}

fn conversion_error_to_status(error: EcbError) -> Status {
    match error {
        EcbError::InvalidCurrency(_) | EcbError::InvalidDateRange { .. } => {
            Status::invalid_argument(error.to_string())
        }
        EcbError::CoverageIncomplete { .. } | EcbError::UnsupportedCurrencyForDate { .. } => {
            Status::failed_precondition(error.to_string())
        }
        EcbError::ArithmeticOverflow => Status::out_of_range(error.to_string()),
        _ => Status::internal(error.to_string()),
    }
}

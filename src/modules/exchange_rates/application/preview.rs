use common::proto::komp_ac::exchange_rates::{
    PreviewDirectConversionRequest, PreviewDirectConversionResponse,
};
use sqlx::PgPool;
use tonic::Status;

use crate::column_types::money::{format_decimal, money_from_decimal, parse_decimal_exact};
use crate::currency_conversion::ConversionRequest;
use common::proto::komp_ac::exchange_rates::{ExchangeRateDateRule, ExchangeRateSource};
use common::proto::komp_ac::table_definition::MoneyRounding;

pub async fn preview_direct_conversion(
    pool: &PgPool,
    request: PreviewDirectConversionRequest,
) -> Result<PreviewDirectConversionResponse, Status> {
    crate::capabilities::runtime::selection::require_enabled(
        pool,
        &request.profile_name,
        "exchange_rates",
    )
    .await?;
    if request.original_amount != request.original_amount.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-e5a1af8b52eb",
        ));
    }
    let amount = parse_decimal_exact(&request.original_amount)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-906b3a101446"))?;
    if request.conversion_basis_date != request.conversion_basis_date.trim() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9cae2521bb19",
        ));
    }
    let conversion_basis_date_text = request.conversion_basis_date.as_str();
    let conversion_basis_date =
        crate::column_types::temporal::parse_civil_date(conversion_basis_date_text, "Date")
            .ok()
            .filter(|date| date.to_string() == conversion_basis_date_text)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-980de706fa22")
            })?;
    if request.profile_name.trim().is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-64a87b5c1606",
        ));
    }
    let original_money =
        money_from_decimal(amount, &request.original_currency).map_err(Status::invalid_argument)?;
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    let accounting_currency = sqlx::query_scalar::<_, Option<String>>(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
    )
    .bind(&request.profile_name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-999930725d06"))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-62867ef06f8c"))?;
    let options = request
        .exchange_rate_selection
        .map(super::conversion_options)
        .transpose()?;
    let conversion = crate::currency_conversion::preview(
        &mut tx,
        &ConversionRequest {
            profile_name: request.profile_name,
            original: original_money,
            target_currency: crate::column_types::money::require_iso_currency_code(
                &accounting_currency,
            )
            .map_err(Status::invalid_argument)?,
            basis_date: conversion_basis_date,
            rounding: MoneyRounding::None,
            purpose: crate::currency_conversion::ConversionPurpose::Posting,
            options,
        },
    )
    .await?;
    let details = &conversion.details;
    let evidence = &details.evidence;
    Ok(PreviewDirectConversionResponse {
        original_amount: format_decimal(original_money.amount()),
        original_currency: original_money.currency().iso_alpha_code.to_string(),
        converted_amount: format_decimal(conversion.converted.amount()),
        accounting_currency,
        conversion_basis_date: conversion_basis_date.to_string(),
        determination_method: details.method.clone(),
        rounding_method: MoneyRounding::None.into(),
        rate_date: details.rate_date.map(|date| date.to_string()),
        accounting_units: details.target_units.map(|value| value.to_string()),
        foreign_currency: details
            .source_units
            .map(|_| original_money.currency().iso_alpha_code.to_string()),
        foreign_units: details.source_units.map(|value| value.to_string()),
        source_id: details.source_id.clone(),
        official_observation_id: evidence["official_observation_id"].as_i64(),
        observation_hash: evidence_text(evidence, "observation_hash"),
        source_payload_hash: evidence_text(evidence, "source_payload_hash"),
        rate_fetched_at: evidence_text(evidence, "rate_fetched_at"),
        import_batch_id: evidence["import_batch_id"].as_i64(),
        source_endpoint: evidence_text(evidence, "source_endpoint"),
        custom_rate_table_definition_id: evidence["custom_rate_table_definition_id"].as_i64(),
        custom_rate_record_id: evidence["custom_rate_record_id"].as_i64(),
        custom_rate_row_revision: evidence["custom_rate_row_revision"].as_i64(),
        custom_rate_note: evidence_text(evidence, "custom_rate_note"),
        applied_date_rule: evidence["applied_date_rule"]
            .as_i64()
            .unwrap_or(i64::from(ExchangeRateDateRule::Unspecified as i32))
            as i32,
        applied_source: evidence["applied_source"]
            .as_i64()
            .unwrap_or(i64::from(ExchangeRateSource::Unspecified as i32))
            as i32,
        selection_reason: details.reason.clone(),
        module_id: conversion.module_id.to_string(),
        provider_evidence_json: evidence.to_string(),
    })
}

pub(super) fn evidence_text(evidence: &serde_json::Value, key: &str) -> Option<String> {
    evidence[key].as_str().map(str::to_string)
}

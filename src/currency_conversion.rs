//! The application conversion contract. Providers own rate rules and storage;
//! this service selects a module and records committed uses in the caller's transaction.

use common::proto::kompress::table_definition::MoneyRounding;
use jiff::civil::Date;
use rust_decimal::Decimal;
use rusty_money::iso;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::column_types::money::IsoMoney;
pub use common::proto::kompress::common::CurrencyConversionOptions;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ClosingRatePolicy {
    /// A rate published by the configured source.
    Published,
    /// A rate saved in the provider's configuration or records.
    Saved,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ConversionPurpose {
    Posting,
    /// Fill a table's converted money column when a row is saved.
    RowValue,
    /// Value the original money at the request's basis date using this policy.
    ClosingValuation {
        policy: ClosingRatePolicy,
        source_id: Option<String>,
        reason: String,
    },
}

/// A row can accept a quote before it carries any money.
#[derive(Clone, Debug)]
pub(crate) struct RateRequest {
    pub profile_name: String,
    pub original_currency: &'static iso::Currency,
    pub target_currency: &'static iso::Currency,
    pub basis_date: Date,
    pub options: Option<CurrencyConversionOptions>,
}

#[derive(Clone, Debug)]
pub struct ConversionRequest {
    pub profile_name: String,
    pub original: IsoMoney,
    pub target_currency: &'static iso::Currency,
    pub basis_date: Date,
    /// How the money column that receives the result stores it. A provider
    /// returns the exact amount and never applies this itself.
    pub rounding: MoneyRounding,
    pub purpose: ConversionPurpose,
    pub options: Option<CurrencyConversionOptions>,
}

impl ConversionRequest {
    pub(crate) fn stored_amount(&self, exact: IsoMoney) -> IsoMoney {
        crate::column_types::money::round_money(exact, self.rounding)
    }
}

/// Provider-owned explanation. Labels are for display and auditing, never dispatch.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConversionDetails {
    pub source_id: String,
    pub method: String,
    pub context: String,
    pub rate_date: Option<Date>,
    pub target_units: Option<Decimal>,
    pub source_units: Option<Decimal>,
    pub reason: String,
    pub evidence: serde_json::Value,
}

/// The exact amount at the provider's rate, before any rounding.
#[derive(Clone, Debug)]
pub struct ConversionQuote {
    pub converted: IsoMoney,
    pub details: ConversionDetails,
}

#[trait_variant::make(Send)]
pub(crate) trait CurrencyConversion: Sync {
    async fn record(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        request: &ConversionRequest,
        context: &ConversionContext,
        result: &ConversionResult,
    ) -> Result<ConversionRecord, Status>;
    async fn quote(
        &self,
        connection: &mut PgConnection,
        request: &ConversionRequest,
    ) -> Result<ConversionQuote, Status>;
    async fn quote_row(
        &self,
        connection: &mut PgConnection,
        request: &RateRequest,
    ) -> Result<Option<ConversionDetails>, Status>;
    async fn validate_currency(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        currency: &'static iso::Currency,
        require_coverage: bool,
    ) -> Result<(), Status>;
    async fn validate_source(&self, source_id: &str) -> Result<(), Status>;
}

#[derive(Clone, Debug)]
pub struct ConversionResult {
    pub accepted_rate_id: Option<i64>,
    pub original: IsoMoney,
    pub converted: IsoMoney,
    pub module_id: &'static str,
    pub details: ConversionDetails,
}

#[derive(Clone, Debug)]
pub struct ConversionReceipt {
    pub conversion: ConversionResult,
    pub evidence_id: i64,
    pub table_definition_id: i64,
}

#[derive(Clone, Debug)]
pub struct ConversionRecord {
    pub table_definition_id: i64,
    pub record_id: i64,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct RecordReference {
    pub table_definition_id: i64,
    pub record_id: i64,
    pub row_revision: i64,
    pub column_physical_name: String,
}

#[derive(serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ConversionTarget {
    Record(RecordReference),
    Operation { name: String, reference: String },
}

pub struct ConversionContext {
    pub actor: Uuid,
    pub target: ConversionTarget,
}

pub async fn preview(
    tx: &mut Transaction<'_, Postgres>,
    request: &ConversionRequest,
) -> Result<ConversionResult, Status> {
    let selected = crate::capabilities::for_profile_on(&mut **tx, &request.profile_name).await?;
    let (module_id, provider) = selected.currency_conversion()?;
    quote_with_provider(&mut **tx, request, module_id, &provider).await
}

pub(crate) async fn quote_row(
    tx: &mut Transaction<'_, Postgres>,
    request: &RateRequest,
) -> Result<Option<ConversionDetails>, Status> {
    let selected = crate::capabilities::for_profile_on(&mut **tx, &request.profile_name).await?;
    let (_, provider) = selected.currency_conversion()?;
    provider.quote_row(&mut **tx, request).await
}

async fn quote_with_provider(
    connection: &mut PgConnection,
    request: &ConversionRequest,
    module_id: &'static str,
    provider: &impl CurrencyConversion,
) -> Result<ConversionResult, Status> {
    if request
        .options
        .as_ref()
        .is_some_and(|options| options.module_id != module_id)
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-6dbee4dab302",
            &[("v0", format!("{}", module_id))],
        ));
    }
    let quote = provider.quote(connection, request).await?;
    checked_quote(request, module_id, quote)
}

fn checked_quote(
    request: &ConversionRequest,
    module_id: &'static str,
    quote: ConversionQuote,
) -> Result<ConversionResult, Status> {
    if quote.converted.currency() != request.target_currency {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-f9bef06768ea",
        ));
    }
    if quote.details.target_units.is_some() != quote.details.source_units.is_some()
        || quote
            .details
            .target_units
            .is_some_and(|value| value <= Decimal::ZERO)
        || quote
            .details
            .source_units
            .is_some_and(|value| value <= Decimal::ZERO)
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-6d4523117770",
        ));
    }
    Ok(ConversionResult {
        accepted_rate_id: None,
        original: request.original,
        converted: request.stored_amount(quote.converted),
        module_id,
        details: quote.details,
    })
}

/// A successful call always records who used which provider and explanation.
/// The caller must commit or roll back this transaction with its business operation.
pub async fn convert(
    tx: &mut Transaction<'_, Postgres>,
    request: &ConversionRequest,
    context: ConversionContext,
) -> Result<ConversionReceipt, Status> {
    let selected = crate::capabilities::for_profile_on(&mut **tx, &request.profile_name).await?;
    let (module_id, provider) = selected.currency_conversion()?;
    convert_with_provider(tx, request, context, module_id, &provider).await
}

async fn convert_with_provider(
    tx: &mut Transaction<'_, Postgres>,
    request: &ConversionRequest,
    context: ConversionContext,
    module_id: &'static str,
    provider: &impl CurrencyConversion,
) -> Result<ConversionReceipt, Status> {
    let schema_id = validate_target(tx, request, &context).await?;
    let result = quote_with_provider(&mut **tx, request, module_id, provider).await?;
    record_result(tx, request, context, provider, schema_id, result).await
}

/// Row settlement has already selected a rate for every amount in the group.
/// Record that exact quote even if a newer publication has since arrived.
pub(crate) async fn record_row_quote(
    tx: &mut Transaction<'_, Postgres>,
    request: &ConversionRequest,
    context: ConversionContext,
    quote: ConversionQuote,
    accepted_rate_id: i64,
) -> Result<ConversionReceipt, Status> {
    let selected = crate::capabilities::for_profile_on(&mut **tx, &request.profile_name).await?;
    let (module_id, provider) = selected.currency_conversion()?;
    if request.options.as_ref().is_some_and(|options| options.module_id != module_id) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition, "server-template-6dbee4dab302", &[("v0", module_id.to_string())],
        ));
    }
    let schema_id = validate_target(tx, request, &context).await?;
    let mut result = checked_quote(request, module_id, quote)?;
    result.accepted_rate_id = Some(accepted_rate_id);
    record_result(tx, request, context, &provider, schema_id, result).await
}

async fn validate_target(
    tx: &mut Transaction<'_, Postgres>,
    request: &ConversionRequest,
    context: &ConversionContext,
) -> Result<i64, Status> {
    let schema_id = crate::catalog::repo::profiles::id_by_name(&mut **tx, &request.profile_name)
        .await
        .map_err(db)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-47ad1b62bddf"))?;
    match &context.target {
        ConversionTarget::Record(target) => {
            if target.record_id <= 0
                || target.row_revision <= 0
                || target.column_physical_name.trim().is_empty()
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-5f3dcd2fae19",
                ));
            }
            let exists = sqlx::query_scalar!(
                r#"SELECT EXISTS (
                    SELECT 1
                    FROM table_definitions definition
                    JOIN table_definition_columns column_definition
                        ON column_definition.table_definition_id = definition.id
                    WHERE definition.id = $1 AND definition.schema_id = $2
                        AND definition.deleted = FALSE
                        AND column_definition.physical_name = $3
                ) AS "exists!""#,
                target.table_definition_id,
                schema_id,
                &target.column_physical_name,
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(db)?;
            if !exists {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-18a973c4c2c0",
                ));
            }
        }
        ConversionTarget::Operation { name, reference } => {
            if name.trim().is_empty() || reference.trim().is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-e1ce28f24160",
                ));
            }
        }
    };
    Ok(schema_id)
}

async fn record_result(
    tx: &mut Transaction<'_, Postgres>,
    request: &ConversionRequest,
    context: ConversionContext,
    provider: &impl CurrencyConversion,
    schema_id: i64,
    result: ConversionResult,
) -> Result<ConversionReceipt, Status> {
    let record = provider.record(tx, request, &context, &result).await?;
    if record.record_id <= 0 || record.table_definition_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-3c3774e0f3f3",
        ));
    }
    Ok(ConversionReceipt {
        conversion: result,
        evidence_id: record.record_id,
        table_definition_id: record.table_definition_id,
    })
}

pub async fn validate_currency(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    currency: &'static iso::Currency,
    require_coverage: bool,
) -> Result<(), Status> {
    let selected = crate::capabilities::for_profile_on(&mut **tx, profile_name).await?;
    selected
        .currency_conversion()?
        .1
        .validate_currency(&mut **tx, profile_name, currency, require_coverage)
        .await
}

pub async fn validate_source(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_id: &str,
) -> Result<(), Status> {
    let selected = crate::capabilities::for_profile_on(&mut **tx, profile_name).await?;
    selected
        .currency_conversion()?
        .1
        .validate_source(source_id)
        .await
}

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Conversion record: {error}"))
}

#[cfg(test)]
mod tests;

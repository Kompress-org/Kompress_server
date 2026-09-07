//! The application conversion contract. Providers own rate rules and storage;
//! this service selects a module and records committed uses in the caller's transaction.

use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use common::proto::komp_ac::table_definition::MoneyRounding;
use jiff::civil::Date;
use rust_decimal::Decimal;
use rusty_money::iso;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::column_types::money::IsoMoney;

mod evidence;
mod preview;
pub(crate) mod storage;
pub use evidence::list_conversion_evidence;
pub use preview::preview_direct_conversion;

#[derive(Clone, Debug)]
pub struct Selection {
    pub date_rule: ExchangeRateDateRule,
    pub source: ExchangeRateSource,
    pub specific_rate_date: Option<Date>,
    pub manual_foreign_units: Option<Decimal>,
    pub source_id: Option<String>,
    pub reason: String,
}

impl Selection {
    pub fn from_proto(value: ExchangeRateSelection) -> Result<Self, Status> {
        let date_rule = ExchangeRateDateRule::try_from(value.date_rule)
            .map_err(|_| Status::invalid_argument("Invalid conversion date rule"))?;
        let source = ExchangeRateSource::try_from(value.source)
            .map_err(|_| Status::invalid_argument("Invalid conversion source"))?;
        if date_rule == ExchangeRateDateRule::Unspecified
            || source == ExchangeRateSource::Unspecified
        {
            return Err(Status::invalid_argument(
                "Conversion date rule and source are required",
            ));
        }
        let specific_rate_date = value
            .specific_rate_date
            .map(|value| {
                Date::strptime("%Y-%m-%d", &value)
                    .ok()
                    .filter(|date| date.to_string() == value)
                    .ok_or_else(|| {
                        Status::invalid_argument("specific_rate_date must use YYYY-MM-DD")
                    })
            })
            .transpose()?;
        let manual_foreign_units = value
            .manual_foreign_units
            .map(|value| {
                crate::column_types::money::parse_decimal_exact(&value)
                    .map_err(Status::invalid_argument)
            })
            .transpose()?;
        Ok(Self {
            date_rule,
            source,
            specific_rate_date,
            manual_foreign_units,
            source_id: value.rate_source_id,
            reason: value.reason,
        })
    }

    pub(crate) fn to_proto(&self) -> ExchangeRateSelection {
        ExchangeRateSelection {
            date_rule: self.date_rule.into(),
            source: self.source.into(),
            specific_rate_date: self.specific_rate_date.map(|date| date.to_string()),
            manual_foreign_units: self.manual_foreign_units.map(|value| value.to_string()),
            rate_source_id: self.source_id.clone(),
            reason: self.reason.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ConversionRequest {
    pub profile_name: String,
    pub original: IsoMoney,
    pub target_currency: &'static iso::Currency,
    pub basis_date: Date,
    pub rounding: MoneyRounding,
    pub selection: Option<Selection>,
}

/// Provider-owned explanation. Labels are for display and auditing, never dispatch.
#[derive(Clone, Debug)]
pub struct ConversionDetails {
    pub source_id: String,
    pub date_rule: Option<ExchangeRateDateRule>,
    pub source: Option<ExchangeRateSource>,
    pub method: String,
    pub context: String,
    pub rate_date: Option<Date>,
    pub target_units: Option<Decimal>,
    pub source_units: Option<Decimal>,
    pub reason: String,
    pub evidence: serde_json::Value,
}

#[derive(Clone, Debug)]
pub struct ConversionQuote {
    pub converted: IsoMoney,
    pub details: ConversionDetails,
}

pub(crate) trait CurrencyConversion: Sync {
    fn quote(
        &self,
        connection: &mut PgConnection,
        request: &ConversionRequest,
    ) -> impl std::future::Future<Output = Result<ConversionQuote, Status>> + Send;
    fn validate_currency(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        currency: &'static iso::Currency,
        require_coverage: bool,
    ) -> impl std::future::Future<Output = Result<(), Status>> + Send;
    fn validate_source(
        &self,
        source_id: &str,
    ) -> impl std::future::Future<Output = Result<(), Status>> + Send;
}

#[derive(Clone, Debug)]
pub struct ConversionResult {
    pub converted: IsoMoney,
    pub module_id: &'static str,
    pub details: ConversionDetails,
}

#[derive(Clone, Debug)]
pub struct ConversionReceipt {
    pub conversion: ConversionResult,
    pub evidence_id: i64,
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

async fn quote_with_provider(
    connection: &mut PgConnection,
    request: &ConversionRequest,
    module_id: &'static str,
    provider: &impl CurrencyConversion,
) -> Result<ConversionResult, Status> {
    let quote = provider.quote(connection, request).await?;
    if quote.converted.currency() != request.target_currency {
        return Err(Status::failed_precondition(
            "Conversion module returned the wrong currency",
        ));
    }
    if crate::column_types::money::round_money(quote.converted, request.rounding) != quote.converted
    {
        return Err(Status::failed_precondition(
            "Conversion module did not apply the requested rounding",
        ));
    }
    if quote.details.method.trim().is_empty()
        || quote.details.context.trim().is_empty()
        || !quote.details.evidence["version"]
            .as_u64()
            .is_some_and(|version| version > 0)
    {
        return Err(Status::failed_precondition(
            "Conversion module returned an invalid explanation",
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
        return Err(Status::failed_precondition(
            "Conversion module returned an invalid quote",
        ));
    }
    Ok(ConversionResult {
        converted: quote.converted,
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
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&request.profile_name)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db)?
        .ok_or_else(|| Status::not_found("Conversion profile does not exist"))?;
    match &context.target {
        ConversionTarget::Record(target) => {
            if target.record_id <= 0
                || target.row_revision <= 0
                || target.column_physical_name.trim().is_empty()
            {
                return Err(Status::invalid_argument(
                    "Invalid conversion record reference",
                ));
            }
            let exists = sqlx::query_scalar::<_, bool>(
                r#"SELECT EXISTS (
                    SELECT 1
                    FROM table_definitions definition
                    JOIN table_definition_columns column_definition
                        ON column_definition.table_definition_id = definition.id
                    WHERE definition.id = $1 AND definition.schema_id = $2
                        AND definition.deleted = FALSE
                        AND column_definition.physical_name = $3
                )"#,
            )
            .bind(target.table_definition_id)
            .bind(schema_id)
            .bind(&target.column_physical_name)
            .fetch_one(&mut **tx)
            .await
            .map_err(db)?;
            if !exists {
                return Err(Status::invalid_argument(
                    "Conversion target is not a column in this profile",
                ));
            }
        }
        ConversionTarget::Operation { name, reference } => {
            if name.trim().is_empty() || reference.trim().is_empty() {
                return Err(Status::invalid_argument(
                    "Conversion operation name and reference are required",
                ));
            }
        }
    };
    let result = quote_with_provider(&mut **tx, request, module_id, provider).await?;
    let id = storage::insert(tx, schema_id, request, &context, &result).await?;
    Ok(ConversionReceipt {
        conversion: result,
        evidence_id: id,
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

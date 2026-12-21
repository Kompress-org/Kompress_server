use common::proto::kompress::exchange_rates::{
    ConversionEvidence, ListConversionEvidenceRequest, ListConversionEvidenceResponse,
};
use sqlx::PgPool;
use sqlx::Row;
use tonic::Status;

use crate::column_types::money::format_decimal;
use crate::currency_conversion::{ConversionDetails, ConversionQuote, ConversionRequest};
use crate::column_types::stored_money::read_money;

const DEFAULT_EVIDENCE_LIMIT: i32 = 100;
const MAX_EVIDENCE_LIMIT: i32 = 500;

const EVIDENCE_COLUMNS: &str = r#"evidence.id, evidence.original_amount, evidence.original_currency,
            evidence.converted_amount AS accounting_amount,
            evidence.converted_currency AS accounting_currency,
            evidence.selected_by_user_id, evidence.rate_source AS source_id,
            evidence.created_at AS evidence_created_at,
            metadata.module_id, metadata.basis_date AS conversion_basis_date,
            metadata.rate_date, metadata.target_units AS accounting_units,
            metadata.source_units AS foreign_units, metadata.context AS conversion_context,
            metadata.method AS determination_method, metadata.rounding AS rounding_method,
            metadata.reason AS selection_reason, metadata.provider_evidence::JSONB,
            (metadata.usage::JSONB ->> 'row_revision')::BIGINT AS row_revision"#;

#[derive(Clone, Debug)]
pub(crate) struct AcceptedQuote {
    pub id: i64,
    pub original_currency: String,
    pub target_currency: String,
    pub basis: jiff::civil::Date,
    pub details: ConversionDetails,
    pub selection: serde_json::Value,
}

impl AcceptedQuote {
    pub(crate) fn to_proto(&self) -> common::proto::kompress::exchange_rates::AcceptedRate {
        let details = &self.details;
        common::proto::kompress::exchange_rates::AcceptedRate {
            original_currency: self.original_currency.clone(),
            target_currency: self.target_currency.clone(),
            conversion_basis_date: self.basis.to_string(),
            rate_date: details.rate_date.map(|date| date.to_string()).unwrap_or_default(),
            source_id: details.source_id.clone(),
            target_units: details.target_units.map(|value| format_decimal(&value)).unwrap_or_default(),
            source_units: details.source_units.map(|value| format_decimal(&value)).unwrap_or_default(),
            official_observation_id: details.evidence["official_observation_id"].as_i64(),
            custom_rate_table_definition_id: details.evidence["custom_rate_table_definition_id"].as_i64(),
            custom_rate_record_id: details.evidence["custom_rate_record_id"].as_i64(),
            custom_rate_version: details.evidence["custom_rate_version"].as_i64(),
        }
    }

    pub(crate) fn require_pair(&self, original: &str, target: &str) -> Result<(), Status> {
        if self.original_currency != original || self.target_currency != target {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-link-review-required"));
        }
        Ok(())
    }
}

/// Only a server-read live, owner, or history link can supply this ID.
pub(crate) async fn accepted_quote(
    conn: &mut sqlx::PgConnection, profile: &str, id: i64,
) -> Result<AcceptedQuote, Status> {
    let (_, metadata) = super::storage::source(&mut *conn, profile, super::storage::METADATA)
        .await?.ok_or_else(|| crate::error::internal("Conversion metadata table is missing"))?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT usage ->> 'original_currency' AS original_currency, usage ->> 'target_currency' AS target_currency,
                usage ->> 'source_id' AS source_id, basis_date AS conversion_basis_date, rate_date,
                target_units AS accounting_units, source_units AS foreign_units, context AS conversion_context,
                method AS determination_method, reason AS selection_reason, provider_evidence, requested_selection
         FROM {} metadata WHERE id = $1 AND schema_id = $2 AND module_id = 'exchange_rates'
           AND usage ->> 'kind' = 'accepted_rate'",
        metadata.physical_relation(),
    )))
    .bind(id).bind(metadata.schema_id)
    .fetch_optional(conn).await.map_err(row_read_error)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-link-review-required"))?;
    let basis = row.try_get::<jiff_sqlx::Date, _>("conversion_basis_date").map_err(row_read_error)?.to_jiff();
    let details = ConversionDetails {
        source_id: row.try_get("source_id").map_err(row_read_error)?,
        method: row.try_get("determination_method").map_err(row_read_error)?,
        context: row.try_get("conversion_context").map_err(row_read_error)?,
        rate_date: row.try_get::<Option<jiff_sqlx::Date>, _>("rate_date").map_err(row_read_error)?.map(|date| date.to_jiff()),
        target_units: crate::column_types::stored_decimal::read_optional(&row, "accounting_units").map_err(row_read_error)?,
        source_units: crate::column_types::stored_decimal::read_optional(&row, "foreign_units").map_err(row_read_error)?,
        reason: row.try_get("selection_reason").map_err(row_read_error)?,
        evidence: row.try_get("provider_evidence").map_err(row_read_error)?,
    };
    Ok(AcceptedQuote {
        id, basis, details,
        original_currency: row.try_get("original_currency").map_err(row_read_error)?,
        target_currency: row.try_get("target_currency").map_err(row_read_error)?,
        selection: row.try_get("requested_selection").map_err(row_read_error)?,
    })
}

pub(crate) fn apply_rate(
    request: &ConversionRequest, details: &ConversionDetails,
) -> Result<ConversionQuote, Status> {
    let (Some(target_units), Some(source_units)) = (details.target_units, details.source_units) else {
        return Err(crate::error::internal("The selected rate has no units"));
    };
    // Units in the evidence are oriented to this conversion, including reverse quotes.
    let converted = super::DirectQuote::new(
        super::CurrencyCode::from_iso(request.target_currency), target_units,
        super::CurrencyCode::from_iso(request.original.currency()), source_units,
    ).and_then(|quote| quote.convert(request.original)).map_err(super::service::error)?;
    Ok(ConversionQuote { converted, details: details.clone() })
}

pub(crate) async fn review_evidence(
    conn: &mut sqlx::PgConnection, profile: &str, id: i64,
) -> Result<(ConversionEvidence, serde_json::Value), Status> {
    let (_, conversions) = super::storage::source(&mut *conn, profile, super::storage::CONVERSIONS)
        .await?.ok_or_else(|| crate::error::internal("Conversions table is missing"))?;
    let (_, metadata) = super::storage::source(&mut *conn, profile, super::storage::METADATA)
        .await?.ok_or_else(|| crate::error::internal("Conversion metadata table is missing"))?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {EVIDENCE_COLUMNS}, metadata.requested_selection::JSONB AS selection
         FROM {} evidence JOIN {} metadata ON metadata.id = evidence.metadata_id
         WHERE evidence.id = $1", conversions.read_sql(), metadata.read_sql(),
    ))).bind(id).fetch_one(conn).await.map_err(row_read_error)?;
    let selection = row.try_get("selection").map_err(row_read_error)?;
    Ok((row_to_evidence(row)?, selection))
}

pub async fn list_conversion_evidence(
    db_pool: &PgPool,
    request: ListConversionEvidenceRequest,
) -> Result<ListConversionEvidenceResponse, Status> {
    crate::capabilities::runtime::selection::require_enabled(
        db_pool,
        &request.profile_name,
        "exchange_rates",
    )
    .await?;
    if request.record_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-62deb0301e6e",
        ));
    }
    if request.column_name.trim().is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f2dddd061a2a",
        ));
    }
    if request.before_evidence_id.is_some_and(|id| id <= 0)
        || request.evidence_id.is_some_and(|id| id <= 0 || request.before_evidence_id.is_some())
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-e1b3a05491cc",
        ));
    }
    let limit = match request.limit {
        0 => DEFAULT_EVIDENCE_LIMIT,
        1..=MAX_EVIDENCE_LIMIT => request.limit,
        _ => {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-e9fb99116b09",
                &[("v0", format!("{}", MAX_EVIDENCE_LIMIT))],
            ));
        }
    };

    let table_definition_id = sqlx::query_scalar!(
        r#"SELECT definition.id
           FROM table_definitions definition
           JOIN schemas schema ON schema.id = definition.schema_id
           WHERE definition.deleted = FALSE AND schema.name = $1
             AND definition.canonical_table_name = $2"#,
        &request.profile_name,
        common::alias::canonical_table_name(&request.table_name),
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;

    let physical_column_name = crate::table_validation::repo::resolve_column_alias(
        db_pool,
        table_definition_id,
        &request.column_name,
    )
    .await
    .map_err(|error| crate::error::internal(format!("Column mapping failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-78845169dedc"))?;
    let Some((_, conversions)) =
        super::storage::source(db_pool, &request.profile_name, super::storage::CONVERSIONS).await?
    else {
        return Ok(ListConversionEvidenceResponse::default());
    };
    let (_, metadata) =
        super::storage::source(db_pool, &request.profile_name, super::storage::METADATA)
            .await?
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-073f1d742542")
            })?;
    let conversions = conversions.read_sql();
    let metadata = metadata.read_sql();
    let predicate = r#"metadata.usage::JSONB ->> 'kind' = 'record'
        AND (metadata.usage::JSONB ->> 'table_definition_id')::BIGINT = $1
        AND (metadata.usage::JSONB ->> 'record_id')::BIGINT = $2
        AND metadata.usage::JSONB ->> 'column_physical_name' = $3"#;
    let has_exchange = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        r#"SELECT EXISTS (
            SELECT 1
            FROM {conversions} evidence
            JOIN {metadata} metadata
                ON metadata.id = evidence.metadata_id
            WHERE {predicate}
        )"#,
    )))
    .bind(table_definition_id)
    .bind(request.record_id)
    .bind(&physical_column_name)
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Conversion-evidence lookup failed: {error}"))
    })?;

    let fetch_limit = i64::from(limit) + 1;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT {EVIDENCE_COLUMNS}
        FROM {conversions} evidence
        JOIN {metadata} metadata
            ON metadata.id = evidence.metadata_id
        WHERE {predicate}
            AND ($4::BIGINT IS NULL OR evidence.id < $4)
            AND ($6::BIGINT IS NULL OR evidence.id = $6)
        ORDER BY evidence.id DESC
        LIMIT $5"#,
    )))
    .bind(table_definition_id)
    .bind(request.record_id)
    .bind(physical_column_name)
    .bind(request.before_evidence_id)
    .bind(fetch_limit)
    .bind(request.evidence_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Conversion-evidence history failed: {error}"))
    })?;

    let has_more = rows.len() > limit as usize;
    let evidence = rows
        .into_iter()
        .take(limit as usize)
        .map(row_to_evidence)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(ListConversionEvidenceResponse {
        has_exchange,
        evidence,
        has_more,
    })
}

fn row_to_evidence(row: sqlx::postgres::PgRow) -> Result<ConversionEvidence, Status> {
    let rate_date = row
        .try_get::<Option<jiff_sqlx::Date>, _>("rate_date")
        .map_err(row_read_error)?
        .map(|date| date.to_jiff().to_string());
    let provider_evidence: serde_json::Value =
        row.try_get("provider_evidence").map_err(row_read_error)?;
    let rate_fetched_at = super::preview::evidence_text(&provider_evidence, "rate_fetched_at");
    let evidence_created_at = row
        .try_get::<jiff_sqlx::Timestamp, _>("evidence_created_at")
        .map_err(row_read_error)?
        .to_jiff()
        .to_string();

    let original_currency: String = row.try_get("original_currency").map_err(row_read_error)?;
    let original_money = read_money(&row, "original_amount", &original_currency)?;
    let accounting_currency: String = row.try_get("accounting_currency").map_err(row_read_error)?;
    let accounting_money = read_money(&row, "accounting_amount", &accounting_currency)?;

    let rounding_method = crate::column_types::money::read_rounding(&row, "rounding_method")
        .map_err(row_read_error)?;
    Ok(ConversionEvidence {
        module_id: row.try_get("module_id").map_err(row_read_error)?,
        provider_evidence_json: provider_evidence.to_string(),
        evidence_id: row.try_get("id").map_err(row_read_error)?,
        row_revision: row.try_get("row_revision").map_err(row_read_error)?,
        original: Some(common::iso_money::money_to_proto(&original_money)),
        converted: Some(common::iso_money::money_to_proto(&accounting_money)),
        accounting_units: crate::column_types::stored_decimal::read_optional(
            &row,
            "accounting_units",
        )
        .map_err(row_read_error)?
        .map(|value| format_decimal(&value))
        .unwrap_or_default(),
        foreign_currency: row.try_get("original_currency").map_err(row_read_error)?,
        foreign_units: crate::column_types::stored_decimal::read_optional(&row, "foreign_units")
            .map_err(row_read_error)?
            .map(|value| format_decimal(&value))
            .unwrap_or_default(),
        conversion_context: row.try_get("conversion_context").map_err(row_read_error)?,
        conversion_basis_date: row
            .try_get::<jiff_sqlx::Date, _>("conversion_basis_date")
            .map_err(row_read_error)?
            .to_jiff()
            .to_string(),
        determination_method: row
            .try_get("determination_method")
            .map_err(row_read_error)?,
        rounding_method: rounding_method.into(),
        rate_date,
        source_id: row.try_get("source_id").map_err(row_read_error)?,
        official_observation_id: provider_evidence["official_observation_id"].as_i64(),
        observation_hash: super::preview::evidence_text(&provider_evidence, "observation_hash"),
        source_payload_hash: super::preview::evidence_text(
            &provider_evidence,
            "source_payload_hash",
        ),
        rate_fetched_at,
        import_batch_id: provider_evidence["import_batch_id"].as_i64(),
        source_endpoint: super::preview::evidence_text(&provider_evidence, "source_endpoint"),
        evidence_created_at,
        custom_rate_table_definition_id: provider_evidence["custom_rate_table_definition_id"]
            .as_i64(),
        custom_rate_record_id: provider_evidence["custom_rate_record_id"].as_i64(),
        custom_rate_row_revision: provider_evidence["custom_rate_row_revision"].as_i64(),
        custom_rate_version: provider_evidence["custom_rate_version"].as_i64(),
        custom_rate_note: super::preview::evidence_text(&provider_evidence, "custom_rate_note"),
        selection_reason: row.try_get("selection_reason").map_err(row_read_error)?,
        selected_by_user_id: row
            .try_get::<Option<String>, _>("selected_by_user_id")
            .map_err(row_read_error)?,
    })
}

fn row_read_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid stored conversion evidence: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    #[test]
    fn a_rate_returns_the_exact_amount_and_only_the_receiving_column_rounds() {
        let request = ConversionRequest {
            profile_name: "books".into(),
            original: crate::column_types::money::IsoMoney::from_decimal(Decimal::from(70), rusty_money::iso::CZK),
            target_currency: rusty_money::iso::EUR,
            basis_date: jiff::civil::date(2026, 12, 21),
            rounding: common::proto::kompress::table_definition::MoneyRounding::HalfUp,
            purpose: crate::currency_conversion::ConversionPurpose::RowValue,
            options: None,
        };
        let details = ConversionDetails {
            target_units: Some(Decimal::ONE), source_units: Some(Decimal::from(30)), ..Default::default()
        };
        let exact = apply_rate(&request, &details).unwrap().converted;
        assert_eq!(*exact.amount(), Decimal::from(70) / Decimal::from(30));
        assert_eq!(*request.stored_amount(exact).amount(), Decimal::new(233, 2));
    }
}

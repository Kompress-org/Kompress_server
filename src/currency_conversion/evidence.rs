use common::proto::komp_ac::exchange_rates::{
    ConversionEvidence, ListConversionEvidenceRequest, ListConversionEvidenceResponse,
};
use sqlx::{PgPool, Row};
use tonic::Status;

use crate::column_types::stored_money::read_money;

const DEFAULT_EVIDENCE_LIMIT: i32 = 100;
const MAX_EVIDENCE_LIMIT: i32 = 500;

pub async fn list_conversion_evidence(
    db_pool: &PgPool,
    request: ListConversionEvidenceRequest,
) -> Result<ListConversionEvidenceResponse, Status> {
    if request.record_id <= 0 {
        return Err(Status::invalid_argument(
            "record_id must be greater than zero",
        ));
    }
    if request.column_name.trim().is_empty() {
        return Err(Status::invalid_argument("column_name is required"));
    }
    if request
        .before_evidence_id
        .is_some_and(|evidence_id| evidence_id <= 0)
    {
        return Err(Status::invalid_argument(
            "before_evidence_id must be greater than zero",
        ));
    }
    let limit = match request.limit {
        0 => DEFAULT_EVIDENCE_LIMIT,
        1..=MAX_EVIDENCE_LIMIT => request.limit,
        _ => {
            return Err(Status::invalid_argument(format!(
                "limit must be between 1 and {MAX_EVIDENCE_LIMIT}, or zero for the default"
            )));
        }
    };

    let table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"SELECT definition.id
           FROM table_definitions definition
           JOIN schemas schema ON schema.id = definition.schema_id
           WHERE schema.name = $1
             AND definition.canonical_table_name = $2
             AND definition.deleted = FALSE"#,
    )
    .bind(&request.profile_name)
    .bind(common::alias::canonical_table_name(&request.table_name))
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    let physical_column_name = crate::table_validation::repo::resolve_column_alias(
        db_pool,
        table_definition_id,
        &request.column_name,
    )
    .await
    .map_err(|error| crate::error::internal(format!("Column mapping failed: {error}")))?
    .ok_or_else(|| Status::not_found("Column not found"))?;
    let has_exchange = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM currency_conversion_records
               WHERE table_definition_id = $1
                 AND record_id = $2
                 AND column_physical_name = $3
           )"#,
    )
    .bind(table_definition_id)
    .bind(request.record_id)
    .bind(&physical_column_name)
    .fetch_one(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Conversion-evidence lookup failed: {error}"))
    })?;

    let fetch_limit = i64::from(limit) + 1;
    let rows = sqlx::query(
        r#"SELECT evidence.*, evidence.created_at AS evidence_created_at
           FROM currency_conversion_records evidence
           WHERE evidence.table_definition_id = $1
             AND evidence.record_id = $2
             AND evidence.column_physical_name = $3
             AND ($4::BIGINT IS NULL OR evidence.id < $4)
           ORDER BY evidence.id DESC
           LIMIT $5"#,
    )
    .bind(table_definition_id)
    .bind(request.record_id)
    .bind(physical_column_name)
    .bind(request.before_evidence_id)
    .bind(fetch_limit)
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
    let provider_evidence: serde_json::Value = row.try_get("provider_evidence").map_err(row_read_error)?;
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
        original_amount: original_money.amount().to_string(),
        original_currency,
        converted_amount: accounting_money.amount().to_string(),
        accounting_currency,
        accounting_units: crate::column_types::stored_decimal::read_optional(&row, "accounting_units")
            .map_err(row_read_error)?
            .map(|value| value.to_string()).unwrap_or_default(),
        foreign_currency: row.try_get("original_currency").map_err(row_read_error)?,
        foreign_units: crate::column_types::stored_decimal::read_optional(&row, "foreign_units")
            .map_err(row_read_error)?
            .map(|value| value.to_string()).unwrap_or_default(),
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
        source_payload_hash: super::preview::evidence_text(&provider_evidence, "source_payload_hash"),
        rate_fetched_at,
        import_batch_id: provider_evidence["import_batch_id"].as_i64(),
        source_endpoint: super::preview::evidence_text(&provider_evidence, "source_endpoint"),
        evidence_created_at,
        custom_rate_table_definition_id: provider_evidence["custom_rate_table_definition_id"].as_i64(),
        custom_rate_record_id: provider_evidence["custom_rate_record_id"].as_i64(),
        custom_rate_row_revision: provider_evidence["custom_rate_row_revision"].as_i64(),
        custom_rate_note: super::preview::evidence_text(&provider_evidence, "custom_rate_note"),
        selection_reason: row.try_get("selection_reason").map_err(row_read_error)?,
        selected_by_user_id: row
            .try_get::<Option<uuid::Uuid>, _>("selected_by_user_id")
            .map_err(row_read_error)?
            .map(|user_id| user_id.to_string()),
    })
}

fn row_read_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid stored conversion evidence: {error}"))
}

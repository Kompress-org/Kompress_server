// src/tables_data/operations/get_conversion_evidence.rs

use common::proto::komp_ac::exchange_rates::{
    ConversionEvidence, ListConversionEvidenceRequest, ListConversionEvidenceResponse,
};
use sqlx::{PgPool, Row};
use tonic::Status;

use crate::accounting::JOURNAL_LINES_TABLE_NAME;
use crate::column_types::money::money_from_decimal;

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

    let (table_definition_id, is_journal_lines) = sqlx::query_as::<_, (i64, bool)>(
        r#"SELECT definition.id,
                  definition.table_kind = 'system' AND definition.table_name = $3
           FROM table_definitions definition
           JOIN schemas schema ON schema.id = definition.schema_id
           WHERE schema.name = $1
             AND definition.canonical_table_name = $2
             AND definition.deleted = FALSE"#,
    )
    .bind(&request.profile_name)
    .bind(common::alias::canonical_table_name(&request.table_name))
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    let resolved_physical = crate::table_validation::repo::resolve_column_alias(
        db_pool,
        table_definition_id,
        &request.column_name,
    )
    .await
    .map_err(|error| crate::error::internal(format!("Money-column mapping failed: {error}")))?
    .ok_or_else(|| Status::not_found("Money column not found"))?;
    let physical_column_name = sqlx::query_scalar::<_, String>(
        r#"SELECT physical_name
           FROM table_definition_columns
           WHERE table_definition_id = $1
             AND physical_name = $2
             AND (
                 LOWER(field_type) = 'money'
                 OR ($3 AND physical_name = 'amount')
             )"#,
    )
    .bind(table_definition_id)
    .bind(resolved_physical)
    .bind(is_journal_lines)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Money-column lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Money column not found"))?;

    let has_exchange = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM exchange_rate_conversion_evidence
               WHERE table_definition_id = $1
                 AND record_id = $2
                 AND column_physical_name = $3
                 AND determination_method IN ('official', 'saved_custom', 'manual')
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
        r#"SELECT evidence.id,
                  evidence.row_revision,
                  evidence.original_amount,
                  evidence.original_currency,
                  evidence.accounting_amount,
                  evidence.accounting_currency,
                  evidence.accounting_units,
                  evidence.foreign_currency,
                  evidence.foreign_units,
                  evidence.source_id,
                  evidence.conversion_context,
                  evidence.conversion_basis_date,
                  evidence.determination_method,
                  evidence.rounding_method,
                  evidence.rate_date,
                  evidence.official_observation_id,
                  evidence.custom_rate_table_definition_id,
                  evidence.custom_rate_record_id,
                  evidence.custom_rate_row_revision,
                  evidence.custom_rate_note,
                  evidence.selection_reason,
                  evidence.selected_by_user_id,
                  evidence.created_at AS evidence_created_at,
                  observation.observation_hash,
                  observation.source_payload_hash,
                  observation.fetched_at AS rate_fetched_at,
                  observation.import_batch_id,
                  batch.endpoint AS source_endpoint
           FROM exchange_rate_conversion_evidence evidence
           LEFT JOIN official_direct_rate_observations observation
             ON observation.id = evidence.official_observation_id
           LEFT JOIN exchange_rate_import_batches batch
             ON batch.id = observation.import_batch_id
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
    let rate_fetched_at = row
        .try_get::<Option<jiff_sqlx::Timestamp>, _>("rate_fetched_at")
        .map_err(row_read_error)?
        .map(|timestamp| timestamp.to_jiff().to_string());
    let evidence_created_at = row
        .try_get::<jiff_sqlx::Timestamp, _>("evidence_created_at")
        .map_err(row_read_error)?
        .to_jiff()
        .to_string();

    let original_currency: String = row.try_get("original_currency").map_err(row_read_error)?;
    let original_money = money_from_decimal(
        crate::column_types::stored_decimal::read(&row, "original_amount")
            .map_err(row_read_error)?,
        &original_currency,
    )
    .map_err(crate::error::internal)?;
    let accounting_currency: String = row.try_get("accounting_currency").map_err(row_read_error)?;
    let accounting_money = money_from_decimal(
        crate::column_types::stored_decimal::read(&row, "accounting_amount")
            .map_err(row_read_error)?,
        &accounting_currency,
    )
    .map_err(crate::error::internal)?;

    let rounding_method: String = row.try_get("rounding_method").map_err(row_read_error)?;
    crate::column_types::money::stored_rounding(&rounding_method)?;
    Ok(ConversionEvidence {
        evidence_id: row.try_get("id").map_err(row_read_error)?,
        row_revision: row.try_get("row_revision").map_err(row_read_error)?,
        original_amount: original_money.amount().to_string(),
        original_currency,
        converted_amount: accounting_money.amount().to_string(),
        accounting_currency,
        accounting_units: crate::column_types::stored_decimal::read(&row, "accounting_units")
            .map_err(row_read_error)?
            .to_string(),
        foreign_currency: row.try_get("foreign_currency").map_err(row_read_error)?,
        foreign_units: crate::column_types::stored_decimal::read(&row, "foreign_units")
            .map_err(row_read_error)?
            .to_string(),
        conversion_context: row.try_get("conversion_context").map_err(row_read_error)?,
        conversion_basis_date: row
            .try_get::<jiff_sqlx::Date, _>("conversion_basis_date")
            .map_err(row_read_error)?
            .to_jiff()
            .to_string(),
        determination_method: row
            .try_get("determination_method")
            .map_err(row_read_error)?,
        rounding_method,
        rate_date,
        source_id: row.try_get("source_id").map_err(row_read_error)?,
        official_observation_id: row
            .try_get("official_observation_id")
            .map_err(row_read_error)?,
        observation_hash: row.try_get("observation_hash").map_err(row_read_error)?,
        source_payload_hash: row.try_get("source_payload_hash").map_err(row_read_error)?,
        rate_fetched_at,
        import_batch_id: row.try_get("import_batch_id").map_err(row_read_error)?,
        source_endpoint: row.try_get("source_endpoint").map_err(row_read_error)?,
        evidence_created_at,
        custom_rate_table_definition_id: row
            .try_get("custom_rate_table_definition_id")
            .map_err(row_read_error)?,
        custom_rate_record_id: row
            .try_get("custom_rate_record_id")
            .map_err(row_read_error)?,
        custom_rate_row_revision: row
            .try_get("custom_rate_row_revision")
            .map_err(row_read_error)?,
        custom_rate_note: row.try_get("custom_rate_note").map_err(row_read_error)?,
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

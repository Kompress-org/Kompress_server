use common::proto::komp_ac::ecb::{
    EcbConversionEvidence, ListEcbConversionEvidenceRequest, ListEcbConversionEvidenceResponse,
};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};
use tonic::Status;

use crate::column_types::money::money_from_decimal;
use crate::accounting::JOURNAL_LINES_TABLE_NAME;

const DEFAULT_EVIDENCE_LIMIT: i32 = 100;
const MAX_EVIDENCE_LIMIT: i32 = 500;

pub async fn list_ecb_conversion_evidence(
    db_pool: &PgPool,
    request: ListEcbConversionEvidenceRequest,
) -> Result<ListEcbConversionEvidenceResponse, Status> {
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
             AND definition.table_name = $2
             AND definition.deleted = FALSE"#,
    )
    .bind(&request.profile_name)
    .bind(&request.table_name)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    let physical_column_name = sqlx::query_scalar::<_, String>(
        r#"SELECT physical_name
           FROM table_definition_columns
           WHERE table_definition_id = $1
             AND display_name = $2
             AND (
                 LOWER(field_type) = 'money'
                 OR ($3 AND physical_name = 'amount')
             )"#,
    )
    .bind(table_definition_id)
    .bind(&request.column_name)
    .bind(is_journal_lines)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Money-column lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Money column not found"))?;

    let has_exchange = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM ecb_conversion_evidence
               WHERE table_definition_id = $1
                 AND record_id = $2
                 AND column_physical_name = $3
                 AND determination_method IN ('official_reference_rate', 'custom_rate', 'manual_rate')
           )"#,
    )
    .bind(table_definition_id)
    .bind(request.record_id)
    .bind(&physical_column_name)
    .fetch_one(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Conversion-evidence lookup failed: {error}")))?;

    let fetch_limit = i64::from(limit) + 1;
    let rows = sqlx::query(
        r#"SELECT evidence.id,
                  evidence.row_revision,
                  evidence.original_amount,
                  evidence.original_currency,
                  evidence.converted_amount,
                  evidence.converted_currency,
                  evidence.pivot_currency,
                  evidence.policy_source_id,
                  evidence.observation_source_id,
                  evidence.derived_from_evidence_id,
                  evidence.conversion_context,
                  evidence.conversion_basis_date,
                  evidence.determination_method,
                  evidence.rounding_method,
                  evidence.rate_date,
                  evidence.units_per_pivot,
                  evidence.rate_observation_id,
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
           FROM ecb_conversion_evidence evidence
           LEFT JOIN ecb_reference_rate_observations observation
             ON observation.id = evidence.rate_observation_id
           LEFT JOIN ecb_import_batches batch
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
    .map_err(|error| crate::error::internal(format!("Conversion-evidence history failed: {error}")))?;

    let has_more = rows.len() > limit as usize;
    let evidence = rows
        .into_iter()
        .take(limit as usize)
        .map(row_to_evidence)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(ListEcbConversionEvidenceResponse {
        has_exchange,
        evidence,
        has_more,
    })
}

fn row_to_evidence(row: sqlx::postgres::PgRow) -> Result<EcbConversionEvidence, Status> {
    let rate_date = row
        .try_get::<Option<jiff_sqlx::Date>, _>("rate_date")
        .map_err(row_read_error)?
        .map(|date| date.to_jiff().to_string());
    let units_per_pivot = row
        .try_get::<Option<Decimal>, _>("units_per_pivot")
        .map_err(row_read_error)?
        .map(|rate| rate.to_string());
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
        row.try_get::<Decimal, _>("original_amount")
            .map_err(row_read_error)?,
        &original_currency,
    )
    .map_err(crate::error::internal)?;
    let converted_currency: String = row.try_get("converted_currency").map_err(row_read_error)?;
    let converted_money = money_from_decimal(
        row.try_get::<Decimal, _>("converted_amount")
            .map_err(row_read_error)?,
        &converted_currency,
    )
    .map_err(crate::error::internal)?;

    Ok(EcbConversionEvidence {
        evidence_id: row.try_get("id").map_err(row_read_error)?,
        row_revision: row.try_get("row_revision").map_err(row_read_error)?,
        original_amount: original_money.amount().to_string(),
        original_currency,
        converted_amount: converted_money.amount().to_string(),
        converted_currency,
        pivot_currency: row.try_get("pivot_currency").map_err(row_read_error)?,
        policy_source_id: row.try_get("policy_source_id").map_err(row_read_error)?,
        observation_source_id: row
            .try_get("observation_source_id")
            .map_err(row_read_error)?,
        derived_from_evidence_id: row
            .try_get("derived_from_evidence_id")
            .map_err(row_read_error)?,
        conversion_context: row.try_get("conversion_context").map_err(row_read_error)?,
        conversion_basis_date: row
            .try_get::<jiff_sqlx::Date, _>("conversion_basis_date")
            .map_err(row_read_error)?
            .to_jiff()
            .to_string(),
        determination_method: row
            .try_get("determination_method")
            .map_err(row_read_error)?,
        rounding_method: row.try_get("rounding_method").map_err(row_read_error)?,
        rate_date,
        units_per_pivot,
        rate_observation_id: row.try_get("rate_observation_id").map_err(row_read_error)?,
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

use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use jiff_sqlx::ToSqlx;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

use super::{ConversionContext, ConversionRequest, ConversionResult};
use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, create_managed_table,
};

pub(crate) const CONVERSIONS: &str = "currency_conversions";
pub(crate) const METADATA: &str = "currency_conversion_metadata";

pub(crate) const SYSTEM_TABLES: &[crate::capabilities::SystemTablePolicy] = &[
    crate::capabilities::SystemTablePolicy {
        name: CONVERSIONS,
        user_maintained: false,
        write_error: Some("Conversions are recorded by the conversion service"),
        delete_error: Some("Recorded conversions cannot be deleted"),
    },
    crate::capabilities::SystemTablePolicy {
        name: METADATA,
        user_maintained: false,
        write_error: Some("Conversion metadata is recorded by the conversion service"),
        delete_error: Some("Conversion metadata cannot be deleted"),
    },
];

const CONVERSION_COLUMNS: &[(&str, &str)] = &[
    ("original_amount", "NUMERIC"),
    ("original_currency", "TEXT"),
    ("converted_amount", "NUMERIC"),
    ("converted_currency", "TEXT"),
    ("selected_by_user_id", "TEXT"),
    ("rate_source", "TEXT"),
    ("metadata_id", "link(currency_conversion_metadata)"),
];

const METADATA_COLUMNS: &[(&str, &str)] = &[
    ("module_id", "TEXT"),
    ("basis_date", "DATE"),
    ("rate_date", "DATE"),
    ("target_units", "NUMERIC"),
    ("source_units", "NUMERIC"),
    ("context", "TEXT"),
    ("method", "TEXT"),
    ("rounding", "TEXT"),
    ("reason", "TEXT"),
    ("usage", "TEXT"),
    ("requested_selection", "TEXT"),
    ("provider_evidence", "TEXT"),
];

pub(crate) fn is_table(name: &str) -> bool {
    matches!(name, CONVERSIONS | METADATA)
}

pub(crate) fn qualified(profile: &str, table: &str) -> String {
    format!(
        "\"{}\".\"{}\"",
        profile.replace('"', "\"\""),
        table.replace('"', "\"\"")
    )
}

pub(crate) async fn ensure(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile: &str,
) -> Result<i64, Status> {
    if let Some(id) = existing(tx, schema_id, CONVERSIONS).await? {
        return Ok(id);
    }
    sqlx::query("LOCK TABLE table_definitions IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    if let Some(id) = existing(tx, schema_id, CONVERSIONS).await? {
        return Ok(id);
    }
    let metadata_id = match existing(tx, schema_id, METADATA).await? {
        Some(id) => id,
        None => {
            create_managed_table(
                tx,
                &definition(schema_id, profile, METADATA, METADATA_COLUMNS, None),
            )
            .await?
            .table_definition_id
        }
    };
    let created = create_managed_table(
        tx,
        &definition(
            schema_id,
            profile,
            CONVERSIONS,
            CONVERSION_COLUMNS,
            Some(metadata_id),
        ),
    )
    .await?;
    Ok(created.table_definition_id)
}

async fn existing(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    name: &str,
) -> Result<Option<i64>, Status> {
    let row = sqlx::query_as::<_, (i64, ManagedTableKind, bool)>(
        r#"SELECT id, table_kind, deleted
        FROM table_definitions
        WHERE schema_id = $1 AND canonical_table_name = $2"#,
    )
    .bind(schema_id)
    .bind(name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)?;
    match row {
        Some((id, ManagedTableKind::System, false)) => Ok(Some(id)),
        Some(_) => Err(Status::failed_precondition(format!(
            "'{name}' is reserved for the conversion service"
        ))),
        None => Ok(None),
    }
}

fn definition(
    schema_id: i64,
    profile: &str,
    name: &str,
    columns: &[(&str, &str)],
    metadata_id: Option<i64>,
) -> ManagedTableDefinition {
    ManagedTableDefinition {
        schema_id,
        global: false,
        profile_name: profile.to_string(),
        table_name: name.to_string(),
        stored_columns: columns
            .iter()
            .map(|(name, field_type)| ColumnDefinition {
                name: (*name).into(),
                field_type: (*field_type).into(),
                ..Default::default()
            })
            .collect(),
        columns: columns
            .iter()
            .enumerate()
            .map(|(ordinal, (name, field_type))| ManagedColumnDefinition {
                ordinal: (ordinal + 1) as i32,
                display_name: (*name).into(),
                physical_name: (*name).into(),
                field_type: (*field_type).into(),
                rounding: MoneyRounding::None,
                currency: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                generated_from_display_name: None,
                generated_role: None,
            })
            .collect(),
        indexes: Vec::new(),
        links: metadata_id
            .into_iter()
            .map(|id| (id, "metadata_id".into()))
            .collect(),
        row_display_columns: if name == CONVERSIONS {
            vec![
                "original_amount".into(),
                "original_currency".into(),
                "converted_amount".into(),
                "converted_currency".into(),
            ]
        } else {
            vec!["module_id".into(), "method".into(), "reason".into()]
        },
        table_kind: ManagedTableKind::System,
    }
}

pub(super) async fn insert(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    request: &ConversionRequest,
    context: &ConversionContext,
    result: &ConversionResult,
) -> Result<i64, Status> {
    ensure(tx, schema_id, &request.profile_name).await?;
    let details = &result.details;
    let usage = serde_json::to_string(&context.target).map_err(json_error)?;
    let selection = request
        .selection
        .as_ref()
        .map(|value| serde_json::to_string(&value.to_proto()))
        .transpose()
        .map_err(json_error)?;
    let metadata_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (
            module_id, basis_date, rate_date, target_units, source_units,
            context, method, rounding, reason, usage, requested_selection, provider_evidence
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        RETURNING id"#,
        qualified(&request.profile_name, METADATA),
    )))
    .bind(result.module_id)
    .bind(request.basis_date.to_sqlx())
    .bind(details.rate_date.map(|date| date.to_sqlx()))
    .bind(details.target_units)
    .bind(details.source_units)
    .bind(&details.context)
    .bind(&details.method)
    .bind(request.rounding.as_storage_str())
    .bind(&details.reason)
    .bind(usage)
    .bind(selection)
    .bind(details.evidence.to_string())
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    let id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (
            original_amount, original_currency, converted_amount, converted_currency,
            selected_by_user_id, rate_source, metadata_id, metadata_id_version
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, 1)
        RETURNING id"#,
        qualified(&request.profile_name, CONVERSIONS),
    )))
    .bind(*request.original.amount())
    .bind(request.original.currency().iso_alpha_code)
    .bind(*result.converted.amount())
    .bind(result.converted.currency().iso_alpha_code)
    .bind(context.actor.to_string())
    .bind(&details.source_id)
    .bind(metadata_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    for (table, row_id) in [(METADATA, metadata_id), (CONVERSIONS, id)] {
        crate::search::enqueue_search_index_job(
            tx,
            &request.profile_name,
            table,
            row_id,
            crate::search::SearchIndexOperation::Upsert,
        )
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    }
    Ok(id)
}

pub(crate) async fn exists(pool: &PgPool, profile: &str) -> Result<bool, Status> {
    sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
            SELECT 1
            FROM table_definitions definition
            JOIN schemas schema
                ON schema.id = definition.schema_id
            WHERE schema.name = $1 AND definition.table_name = $2
                AND definition.table_kind = 'system' AND definition.deleted = FALSE
        )"#,
    )
    .bind(profile)
    .bind(CONVERSIONS)
    .fetch_one(pool)
    .await
    .map_err(db)
}

pub(crate) async fn has_history(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile: &str,
) -> Result<bool, Status> {
    if existing(tx, schema_id, CONVERSIONS).await?.is_none() {
        return Ok(false);
    }
    sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {})",
        qualified(profile, CONVERSIONS),
    )))
    .fetch_one(&mut **tx)
    .await
    .map_err(db)
}

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Conversion storage: {error}"))
}
fn json_error(error: serde_json::Error) -> Status {
    crate::error::internal(format!("Conversion metadata: {error}"))
}

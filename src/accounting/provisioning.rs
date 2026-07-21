use serde_json::json;
use sqlx::{Postgres, Transaction};
use tonic::Status;

const JOURNAL_COLUMNS: [(&str, &str); 9] = [
    ("journal_name", "TEXT"),
    ("currency", "TEXT"),
    ("description", "TEXT"),
    ("total_debit", "DECIMAL(38,9)"),
    ("total_credit", "DECIMAL(38,9)"),
    ("active_line_count", "BIGINT"),
    ("balance", "DECIMAL(38,9)"),
    ("locked", "BOOLEAN"),
    ("locked_at", "INSTANT"),
];

pub async fn provision_journal_system_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), Status> {
    let stored_profile_name = sqlx::query_scalar::<_, String>(
        "SELECT name FROM schemas WHERE id = $1 FOR UPDATE",
    )
    .bind(schema_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to lock profile metadata: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Profile ID {schema_id} was not found")))?;
    if stored_profile_name != profile_name {
        return Err(Status::failed_precondition(format!(
            "Profile ID {schema_id} is named '{stored_profile_name}', not '{profile_name}'"
        )));
    }

    let existing_table_kind = sqlx::query_scalar::<_, String>(
        r#"SELECT table_kind
           FROM table_definitions
           WHERE schema_id = $1 AND table_name = 'journal_entries'"#,
    )
    .bind(schema_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to inspect journal system-table metadata: {error}"
        ))
    })?;
    if existing_table_kind.as_deref().is_some_and(|kind| kind != "system") {
        return Err(Status::failed_precondition(format!(
            "Profile '{profile_name}' already contains a non-system journal_entries table"
        )));
    }

    let source_schema = sqlx::query_scalar::<_, String>("SELECT current_schema()")
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to resolve accounting schema: {error}")))?;
    let profile_schema = quote_identifier(profile_name);
    let source_schema = quote_identifier(&source_schema);

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA IF NOT EXISTS {profile_schema}"
    )))
    .execute(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to create profile schema: {error}")))?;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"CREATE OR REPLACE VIEW {profile_schema}.journal_entries AS
           SELECT id,
                  FALSE AS deleted,
                  1::BIGINT AS row_revision,
                  journal_name,
                  currency,
                  description,
                  total_debit,
                  total_credit,
                  active_line_count,
                  balance,
                  locked_at IS NOT NULL AS locked,
                  locked_at,
                  created_at
           FROM {source_schema}.journal_entries
           WHERE schema_id = {schema_id}"#
    )))
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to create journal system view for profile '{profile_name}': {error}"
        ))
    })?;

    if existing_table_kind.is_some() {
        return Ok(());
    }

    let columns = JOURNAL_COLUMNS
        .iter()
        .map(|(name, field_type)| {
            json!({
                "name": name,
                "field_type": field_type,
                "rounding": 0,
                "recompute_on_dependency_change": false,
            })
        })
        .collect::<Vec<_>>();
    let table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO table_definitions (
               schema_id, table_name, columns, indexes, table_kind, row_display_column
           )
           VALUES ($1, 'journal_entries', $2, '[]'::JSONB, 'system', 'journal_name')
           RETURNING id"#,
    )
    .bind(schema_id)
    .bind(json!(columns))
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!(
            "Failed to create journal system-table metadata: {error}"
        ))
    })?;

    for (index, (name, field_type)) in JOURNAL_COLUMNS.iter().enumerate() {
        let ordinal = i32::try_from(index + 1)
            .map_err(|_| Status::internal("Journal system-table ordinal overflow"))?;
        sqlx::query(
            r#"INSERT INTO table_definition_columns (
                   table_definition_id, ordinal, physical_name, display_name,
                   field_type, rounding
               )
               VALUES ($1, $2, $3, $3, $4, 'none')"#,
        )
        .bind(table_definition_id)
        .bind(ordinal)
        .bind(name)
        .bind(field_type)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            Status::internal(format!(
                "Failed to create journal system-table column '{name}': {error}"
            ))
        })?;
    }

    Ok(())
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

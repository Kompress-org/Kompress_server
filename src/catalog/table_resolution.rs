use sqlx::{PgExecutor, Row};
use tonic::Status;

pub const GLOBAL_SCHEMA_NAME: &str = "__global";

#[derive(Clone, Debug)]
pub struct ResolvedTable {
    pub schema_id: i64,
    pub schema_name: String,
    pub table_definition_id: i64,
    pub table_name: String,
    pub is_global: bool,
}

/// Resolves a table as the selected profile sees it. Local tables win only
/// because creation rejects local/global name collisions; the ordering keeps
/// corrupt legacy metadata deterministic rather than making requests random.
pub async fn resolve_visible_table(
    executor: impl PgExecutor<'_>,
    profile_name: &str,
    table_name: &str,
) -> Result<ResolvedTable, Status> {
    let row = sqlx::query(
        r#"SELECT schema_meta.id AS schema_id, schema_meta.name AS schema_name,
                  definition.id AS table_definition_id, definition.table_name,
                  definition.is_global
           FROM table_definitions definition
           JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
           WHERE definition.table_name = $2
             AND definition.deleted = FALSE
             AND (schema_meta.name = $1 OR definition.is_global = TRUE)
           ORDER BY definition.is_global ASC
           LIMIT 1"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Table resolution failed: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    Ok(ResolvedTable {
        schema_id: row.try_get("schema_id").map_err(row_error)?,
        schema_name: row.try_get("schema_name").map_err(row_error)?,
        table_definition_id: row.try_get("table_definition_id").map_err(row_error)?,
        table_name: row.try_get("table_name").map_err(row_error)?,
        is_global: row.try_get("is_global").map_err(row_error)?,
    })
}

pub async fn require_profile(executor: impl PgExecutor<'_>, profile_name: &str) -> Result<i64, Status> {
    sqlx::query_scalar::<_, i64>(
        "SELECT id FROM schemas WHERE name = $1 AND name <> '__global'",
    )
    .bind(profile_name)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found("Profile not found"))
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid resolved table metadata: {error}"))
}

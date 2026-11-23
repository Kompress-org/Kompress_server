//! Live table definitions (`deleted = FALSE`), queried directly against
//! `table_definitions` so compile-time SQLx checks retain real `NOT NULL` metadata.
//!
//! Table names are canonicalized here, so callers pass names as given.

use common::alias::canonical_table_name;
use sqlx::PgExecutor;

/// A table as a profile sees it: its own table, or a global one.
#[derive(Clone, Debug)]
pub struct VisibleTable {
    pub schema_id: i64,
    pub schema_name: String,
    pub table_definition_id: i64,
    pub table_name: String,
    pub is_global: bool,
}

#[derive(Clone, Debug)]
pub struct TableRef {
    pub id: i64,
    pub table_name: String,
}

/// A table with the name of the profile that owns it.
#[derive(Clone, Debug)]
pub struct QualifiedName {
    pub schema_name: String,
    pub table_name: String,
}

/// The profile's own table wins over a global table of the same name.
pub async fn find_visible(
    executor: impl PgExecutor<'_>,
    profile_name: &str,
    table_name: &str,
) -> sqlx::Result<Option<VisibleTable>> {
    let canonical = canonical_table_name(table_name);
    sqlx::query_as!(
        VisibleTable,
        "SELECT schema_meta.id AS schema_id, schema_meta.name AS schema_name,
                definition.id AS table_definition_id, definition.table_name,
                definition.is_global
         FROM table_definitions definition
         JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
         WHERE definition.deleted = FALSE
           AND definition.canonical_table_name = $2
           AND (schema_meta.name = $1 OR definition.is_global = TRUE)
         ORDER BY definition.is_global ASC
         LIMIT 1",
        profile_name,
        canonical,
    )
    .fetch_optional(executor)
    .await
}

/// The table the profile owns under this name.
pub async fn id_in_schema(
    executor: impl PgExecutor<'_>,
    schema_id: i64,
    table_name: &str,
) -> sqlx::Result<Option<i64>> {
    let canonical = canonical_table_name(table_name);
    sqlx::query_scalar!(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND canonical_table_name = $2 AND deleted = FALSE",
        schema_id,
        canonical,
    )
    .fetch_optional(executor)
    .await
}

/// Like [`id_in_schema`], ignoring a global table.
pub async fn local_id_in_schema(
    executor: impl PgExecutor<'_>,
    schema_id: i64,
    table_name: &str,
) -> sqlx::Result<Option<i64>> {
    let canonical = canonical_table_name(table_name);
    sqlx::query_scalar!(
        "SELECT id FROM table_definitions
         WHERE schema_id = $1 AND canonical_table_name = $2 AND is_global = FALSE AND deleted = FALSE",
        schema_id,
        canonical,
    )
    .fetch_optional(executor)
    .await
}

/// Every table the profile owns, in id order.
pub async fn ids_in_schema(
    executor: impl PgExecutor<'_>,
    schema_id: i64,
) -> sqlx::Result<Vec<i64>> {
    sqlx::query_scalar!(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE ORDER BY id",
        schema_id,
    )
    .fetch_all(executor)
    .await
}

/// Every table the profile owns, in name order.
pub async fn list_in_schema(
    executor: impl PgExecutor<'_>,
    schema_id: i64,
) -> sqlx::Result<Vec<TableRef>> {
    sqlx::query_as!(
        TableRef,
        "SELECT id, table_name FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE ORDER BY table_name",
        schema_id,
    )
    .fetch_all(executor)
    .await
}

pub async fn name_by_id(executor: impl PgExecutor<'_>, id: i64) -> sqlx::Result<Option<String>> {
    sqlx::query_scalar!(
        "SELECT table_name FROM table_definitions WHERE id = $1 AND deleted = FALSE",
        id,
    )
    .fetch_optional(executor)
    .await
}

pub async fn qualified_name_by_id(
    executor: impl PgExecutor<'_>,
    id: i64,
) -> sqlx::Result<Option<QualifiedName>> {
    sqlx::query_as!(
        QualifiedName,
        "SELECT profile.name AS schema_name, definition.table_name
         FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE definition.id = $1 AND definition.deleted = FALSE",
        id,
    )
    .fetch_optional(executor)
    .await
}

pub async fn schema_id_by_id(executor: impl PgExecutor<'_>, id: i64) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar!(
        "SELECT schema_id FROM table_definitions WHERE id = $1 AND deleted = FALSE",
        id,
    )
    .fetch_optional(executor)
    .await
}

/// The stored column declarations, undecoded.
pub async fn columns_by_id(
    executor: impl PgExecutor<'_>,
    id: i64,
) -> sqlx::Result<Option<serde_json::Value>> {
    sqlx::query_scalar!(
        "SELECT columns FROM table_definitions WHERE id = $1 AND deleted = FALSE",
        id,
    )
    .fetch_optional(executor)
    .await
}

pub async fn row_revision_by_id(
    executor: impl PgExecutor<'_>,
    id: i64,
) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar!(
        "SELECT row_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE",
        id,
    )
    .fetch_optional(executor)
    .await
}

/// Locks the definition row for the rest of the transaction.
pub async fn row_revision_by_id_for_update(
    executor: impl PgExecutor<'_>,
    id: i64,
) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar!(
        "SELECT row_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE",
        id,
    )
    .fetch_optional(executor)
    .await
}

/// Holds off definition changes until the transaction ends. A missing table
/// is not an error.
pub async fn lock_for_share(executor: impl PgExecutor<'_>, id: i64) -> sqlx::Result<()> {
    let _ = sqlx::query!(
        "SELECT 1 AS one FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR SHARE",
        id,
    )
    .fetch_optional(executor)
    .await?;
    Ok(())
}

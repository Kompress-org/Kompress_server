use crate::table_definition::managed_table::ManagedTableKind;
use sqlx::{PgExecutor, PgPool};
use tonic::Status;

pub fn is_user_maintained_system_table(table_name: &str) -> bool {
    crate::capabilities::registry().system_table_policy(table_name)
        .is_some_and(|policy| policy.user_maintained)
}

pub fn validate_user_maintained_system_table_write<'a>(
    table_name: &str,
    _columns: impl Iterator<Item = &'a str>,
    _inserting: bool,
) -> Result<(), Status> {
    if let Some(message) = crate::capabilities::registry().system_table_policy(table_name)
        .and_then(|policy| policy.write_error)
    {
        return Err(Status::failed_precondition(message));
    }
    Ok(())
}

fn system_table_write_error() -> Status {
    Status::failed_precondition(
        "System tables can only be modified through their dedicated backend APIs",
    )
}

pub async fn reject_system_table_by_name(
    db_pool: &PgPool,
    schema_id: i64,
    table_name: &str,
) -> Result<(), Status> {
    let table_kind = sqlx::query_scalar::<_, ManagedTableKind>(
        "SELECT table_kind FROM table_definitions WHERE schema_id = $1 AND canonical_table_name = $2",
    )
    .bind(schema_id)
    .bind(common::alias::canonical_table_name(table_name))
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Table kind lookup failed: {}", error)))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    if table_kind == ManagedTableKind::System {
        return Err(system_table_write_error());
    }
    Ok(())
}

pub async fn reject_system_table_by_id(
    db_pool: &PgPool,
    table_definition_id: i64,
) -> Result<(), Status> {
    let table_kind =
        sqlx::query_scalar::<_, ManagedTableKind>("SELECT table_kind FROM table_definitions WHERE id = $1")
            .bind(table_definition_id)
            .fetch_optional(db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Table kind lookup failed: {}", error)))?
            .ok_or_else(|| Status::not_found("Table definition not found"))?;

    if table_kind == ManagedTableKind::System {
        return Err(system_table_write_error());
    }
    Ok(())
}

pub async fn require_catalog_processing(
    db_pool: &PgPool,
    table_definition_id: i64,
) -> Result<(), Status> {
    let source = super::table_source::load(db_pool, table_definition_id).await?;
    if source.catalog_managed() {
        return Ok(());
    }
    reject_system_table_by_id(db_pool, table_definition_id).await
}

/// Guard for the row-level data API. It differs from the structural guards above by
/// letting a profile write the system tables it is meant to maintain itself.
pub async fn reject_system_table_rows_by_name(
    db_pool: &PgPool,
    schema_id: i64,
    table_name: &str,
) -> Result<(), Status> {
    let (kind, storage) = sqlx::query_as::<_, (ManagedTableKind, Option<serde_json::Value>)>(
        "SELECT definition.table_kind, binding.storage FROM table_definitions definition
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.canonical_table_name = $2 AND definition.deleted = FALSE",
    ).bind(schema_id).bind(common::alias::canonical_table_name(table_name))
        .fetch_optional(db_pool).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Table not found"))?;
    if let Some(storage) = storage {
        let storage: crate::catalog::module_tables::table_spec::StorageSpec = serde_json::from_value(storage).map_err(crate::error::internal)?;
        return if storage.catalog_managed() { Ok(()) } else { Err(system_table_write_error()) };
    }
    if kind == ManagedTableKind::System && !is_user_maintained_system_table(table_name) {
        return Err(system_table_write_error());
    }
    Ok(())
}

pub async fn reject_system_table_rows_by_id(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<(), Status> {
    let table = sqlx::query_as::<_, (ManagedTableKind, String, Option<serde_json::Value>)>(
        "SELECT definition.table_kind, definition.table_name, binding.storage
         FROM table_definitions definition LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.id = $1 AND definition.deleted = FALSE",
    )
    .bind(table_definition_id)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Table kind lookup failed: {}", error)))?
    .ok_or_else(|| Status::not_found("Table definition not found"))?;

    if let Some(message) = crate::capabilities::registry().system_table_policy(&table.1)
        .and_then(|policy| policy.delete_error)
    {
        return Err(Status::failed_precondition(message));
    }
    if let Some(storage) = table.2 {
        let storage: crate::catalog::module_tables::table_spec::StorageSpec = serde_json::from_value(storage).map_err(crate::error::internal)?;
        return if storage.deletion == crate::catalog::module_tables::table_spec::DeletionPolicy::ManagedSoftDelete {
            Ok(())
        } else { Err(system_table_write_error()) };
    }
    if table.0 == ManagedTableKind::System && !is_user_maintained_system_table(&table.1) {
        return Err(system_table_write_error());
    }
    Ok(())
}

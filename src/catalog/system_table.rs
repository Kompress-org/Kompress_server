use crate::table_definition::managed_table::ManagedTableKind;
use sqlx::PgPool;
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

/// Guard for the row-level data API. It differs from the structural guards above by
/// letting a profile write the system tables it is meant to maintain itself.
pub async fn reject_system_table_rows_by_name(
    db_pool: &PgPool,
    schema_id: i64,
    table_name: &str,
) -> Result<(), Status> {
    if is_user_maintained_system_table(table_name) {
        let registered: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_storage_bindings binding JOIN table_definitions definition ON definition.id = binding.table_definition_id
             WHERE definition.schema_id = $1 AND definition.canonical_table_name = $2)",
        ).bind(schema_id).bind(common::alias::canonical_table_name(table_name))
            .fetch_one(db_pool).await.map_err(crate::error::internal)?;
        if registered { return Err(system_table_write_error()); }
        return Ok(());
    }
    reject_system_table_by_name(db_pool, schema_id, table_name).await
}

pub async fn reject_system_table_rows_by_id(
    db_pool: &PgPool,
    table_definition_id: i64,
) -> Result<(), Status> {
    let table = sqlx::query_as::<_, (ManagedTableKind, String)>(
        "SELECT table_kind, table_name FROM table_definitions WHERE id = $1",
    )
    .bind(table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Table kind lookup failed: {}", error)))?
    .ok_or_else(|| Status::not_found("Table definition not found"))?;

    if let Some(message) = crate::capabilities::registry().system_table_policy(&table.1)
        .and_then(|policy| policy.delete_error)
    {
        return Err(Status::failed_precondition(message));
    }
    let registered: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = $1)")
        .bind(table_definition_id).fetch_one(db_pool).await.map_err(crate::error::internal)?;
    if registered { return Err(system_table_write_error()); }
    if table.0 == ManagedTableKind::System && !is_user_maintained_system_table(&table.1) {
        return Err(system_table_write_error());
    }
    Ok(())
}

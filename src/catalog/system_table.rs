use crate::table_definition::managed_table::ManagedTableKind;
use sqlx::PgPool;
use tonic::Status;

use crate::accounting::LEDGER_ACCOUNTS_TABLE_NAME;

/// A system table whose rows represent user-defined identities while its structure
/// remains backend-owned.
const USER_MAINTAINED_SYSTEM_TABLES: [&str; 2] = [LEDGER_ACCOUNTS_TABLE_NAME, crate::accounting::periods::revaluation_setup::TABLE];

pub fn is_user_maintained_system_table(table_name: &str) -> bool {
    let canonical = common::alias::canonical_table_name(table_name);
    USER_MAINTAINED_SYSTEM_TABLES.contains(&canonical.as_str())
}

pub fn validate_user_maintained_system_table_write<'a>(
    table_name: &str,
    _columns: impl Iterator<Item = &'a str>,
    _inserting: bool,
) -> Result<(), Status> {
    if common::alias::canonical_table_name(table_name) != LEDGER_ACCOUNTS_TABLE_NAME {
        return Ok(());
    }
    Err(Status::failed_precondition(
        "Accounts can only be created from parsed segments through the accounting API",
    ))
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

    if table.1 == LEDGER_ACCOUNTS_TABLE_NAME {
        return Err(Status::failed_precondition(
            "Account rows cannot be deleted",
        ));
    }
    if table.0 == ManagedTableKind::System && !is_user_maintained_system_table(&table.1) {
        return Err(system_table_write_error());
    }
    Ok(())
}

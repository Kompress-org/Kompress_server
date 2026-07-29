use sqlx::PgPool;
use tonic::Status;

use crate::accounting::{ACCOUNTS_TABLE_NAME, CUSTOM_EXCHANGE_RATES_TABLE_NAME};

const SYSTEM_TABLE_KIND: &str = "system";

/// System tables whose *rows* are the user's own data even though their structure stays
/// backend-owned. Their shape is still fixed, so they remain undeletable and
/// unalterable like any other system table.
const USER_MAINTAINED_SYSTEM_TABLES: [&str; 2] =
    [ACCOUNTS_TABLE_NAME, CUSTOM_EXCHANGE_RATES_TABLE_NAME];

pub fn is_user_maintained_system_table(table_name: &str) -> bool {
    USER_MAINTAINED_SYSTEM_TABLES.contains(&table_name)
}

pub fn validate_user_maintained_system_table_write<'a>(
    table_name: &str,
    columns: impl Iterator<Item = &'a str>,
    inserting: bool,
) -> Result<(), Status> {
    if table_name != ACCOUNTS_TABLE_NAME {
        return Ok(());
    }
    let columns = columns.collect::<Vec<_>>();
    if inserting {
        if columns.len() == 1 && columns[0] == "account" {
            return Ok(());
        }
        return Err(Status::invalid_argument(
            "Account creation accepts only the account column",
        ));
    }
    Err(Status::failed_precondition(
        "Account identity and balances cannot be edited",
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
    let table_kind = sqlx::query_scalar::<_, String>(
        "SELECT table_kind FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
    )
    .bind(schema_id)
    .bind(table_name)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Table kind lookup failed: {}", error)))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    if table_kind == SYSTEM_TABLE_KIND {
        return Err(system_table_write_error());
    }
    Ok(())
}

pub async fn reject_system_table_by_id(
    db_pool: &PgPool,
    table_definition_id: i64,
) -> Result<(), Status> {
    let table_kind =
        sqlx::query_scalar::<_, String>("SELECT table_kind FROM table_definitions WHERE id = $1")
            .bind(table_definition_id)
            .fetch_optional(db_pool)
            .await
            .map_err(|error| Status::internal(format!("Table kind lookup failed: {}", error)))?
            .ok_or_else(|| Status::not_found("Table definition not found"))?;

    if table_kind == SYSTEM_TABLE_KIND {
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
    let table = sqlx::query_as::<_, (String, String)>(
        "SELECT table_kind, table_name FROM table_definitions WHERE id = $1",
    )
    .bind(table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Table kind lookup failed: {}", error)))?
    .ok_or_else(|| Status::not_found("Table definition not found"))?;

    if table.1 == ACCOUNTS_TABLE_NAME {
        return Err(Status::failed_precondition(
            "Account rows cannot be deleted",
        ));
    }
    if table.0 == SYSTEM_TABLE_KIND && !is_user_maintained_system_table(&table.1) {
        return Err(system_table_write_error());
    }
    Ok(())
}

use sqlx::PgPool;
use tonic::Status;

const SYSTEM_TABLE_KIND: &str = "system";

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
    let table_kind = sqlx::query_scalar::<_, String>(
        "SELECT table_kind FROM table_definitions WHERE id = $1",
    )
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

// src/table_definition/operations/delete_table.rs
use crate::catalog::table_data_state::{reject_if_table_has_rows, table_has_rows_in_tx};
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use common::proto::komp_ac::table_definition::{DeleteTableRequest, DeleteTableResponse};
use sqlx::{PgPool, Row};
use tonic::Status;

pub async fn delete_table(
    db_pool: &PgPool,
    request: DeleteTableRequest,
    allow_profile_deletion: bool,
) -> Result<DeleteTableResponse, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }
    let table_name = validate_table_identifier(&request.table_name, "Table name")?;

    let mut transaction = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to start transaction: {}", e)))?;

    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        &mut *transaction,
        &profile_name,
        &table_name,
    )
    .await?;
    let schema_id = resolved.schema_id;
    let schema_name = resolved.schema_name;
    let table_name = resolved.table_name;

    // Get table definition and validate existence
    let table_def = sqlx::query(
        "SELECT id, table_kind FROM table_definitions
        WHERE id = $1",
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup failed: {}", e)))?;

    let table_def_id: i64 = match table_def {
        Some(t) => {
            let table_kind: String = t
                .try_get("table_kind")
                .map_err(|e| crate::error::internal(format!("Failed to read table kind: {}", e)))?;
            if table_kind == "system" {
                return Err(Status::failed_precondition(
                    "System tables can only be modified through their dedicated backend APIs",
                ));
            }
            t.try_get("id")
                .map_err(|e| crate::error::internal(format!("Failed to read table id: {}", e)))?
        }
        None => return Err(Status::not_found("Table not found in profile")),
    };

    let is_account_catalog = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM profile_account_definitions WHERE table_definition_id = $1)",
    )
    .bind(table_def_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Account catalogue lookup failed: {error}")))?;
    if is_account_catalog {
        return Err(Status::failed_precondition(
            "The profile's ACCOUNT table cannot be deleted while accounting is enabled",
        ));
    }

    reject_if_table_has_rows(
        table_has_rows_in_tx(&mut transaction, &schema_name, &table_name).await?,
        "Deleting tables",
        &schema_name,
        &table_name,
    )?;

    // Drop the actual PostgreSQL table with CASCADE (schema-qualified)
    // SQL INJECTION safe, this has sanitized both schema name and table name, no need for further checking
    let drop_table_sql = format!(
        r#"DROP TABLE IF EXISTS "{}"."{}" CASCADE"#,
        schema_name, table_name
    );
    sqlx::query(sqlx::AssertSqlSafe(drop_table_sql))
        .execute(&mut *transaction)
        .await
        .map_err(|e| crate::error::internal(format!("Table drop failed: {}", e)))?;

    // Delete from table_definitions
    sqlx::query!("DELETE FROM table_definitions WHERE id = $1", table_def_id)
        .execute(&mut *transaction)
        .await
        .map_err(|e| crate::error::internal(format!("Definition deletion failed: {}", e)))?;

    // Check and clean up schema if empty
    let remaining =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM table_definitions WHERE schema_id = $1")
            .bind(schema_id)
            .fetch_one(&mut *transaction)
            .await
            .map_err(|e| crate::error::internal(format!("Count query failed: {}", e)))?;

    if remaining == 0 && allow_profile_deletion {
        // Drop the PostgreSQL schema if empty
        let drop_schema_sql = format!(r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#, schema_name);
        sqlx::query(sqlx::AssertSqlSafe(drop_schema_sql))
            .execute(&mut *transaction)
            .await
            .map_err(|e| crate::error::internal(format!("Schema drop failed: {}", e)))?;

        // Delete the schema record
        sqlx::query!("DELETE FROM schemas WHERE id = $1", schema_id)
            .execute(&mut *transaction)
            .await
            .map_err(|e| crate::error::internal(format!("Schema cleanup failed: {}", e)))?;
    }

    transaction
        .commit()
        .await
        .map_err(|e| crate::error::internal(format!("Transaction commit failed: {}", e)))?;

    Ok(DeleteTableResponse {
        success: true,
        message: format!(
            "Table '{}' and its definition were successfully removed",
            table_name
        ),
    })
}

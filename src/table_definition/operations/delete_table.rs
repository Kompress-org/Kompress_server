use crate::db::DatabaseContext;
// src/table_definition/operations/delete_table.rs
use crate::catalog::table_data_state::{reject_if_table_has_rows, table_has_rows_in_tx};
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::operations::post_table_definition::{
    PROFILE_ACCOUNTING_LOCK_NAMESPACE, is_reserved_schema, validate_profile_scope,
    validate_table_identifier,
};
use common::proto::komp_ac::table_definition::{DeleteTableRequest, DeleteTableResponse};
use sqlx::Row;
use tonic::Status;

pub async fn delete_table(
    db_pool: &DatabaseContext,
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

    let schema_change = crate::catalog::read_plan_cache::begin_schema_change(db_pool).await;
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
            let table_kind = ManagedTableKind::try_from(
                t.try_get::<String, _>("table_kind")
                    .map_err(|e| crate::error::internal(format!("Failed to read table kind: {}", e)))?,
            )
            .map_err(|e| crate::error::internal(format!("Failed to read table kind: {}", e)))?;
            if table_kind == ManagedTableKind::System {
                return Err(Status::failed_precondition(
                    "System tables can only be modified through their dedicated backend APIs",
                ));
            }
            t.try_get("id")
                .map_err(|e| crate::error::internal(format!("Failed to read table id: {}", e)))?
        }
        None => return Err(Status::not_found("Table not found in profile")),
    };

    let lock_table_sql = format!(
        r#"LOCK TABLE "{}"."{}" IN ACCESS EXCLUSIVE MODE"#,
        schema_name, table_name
    );
    sqlx::query(sqlx::AssertSqlSafe(lock_table_sql))
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock table: {error}")))?;

    reject_if_table_has_rows(
        table_has_rows_in_tx(&mut transaction, &schema_name, &table_name).await?,
        "Deleting tables",
        &schema_name,
        &table_name,
    )?;

    let is_account_catalog = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM profile_account_definitions WHERE table_definition_id = $1)",
    )
    .bind(table_def_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Account catalogue lookup failed: {error}")))?;
    if is_account_catalog {
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(PROFILE_ACCOUNTING_LOCK_NAMESPACE)
            .bind(&profile_name)
            .execute(&mut *transaction)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to lock profile accounting definition: {error}"
                ))
            })?;

        let dependencies = sqlx::query(
            r#"SELECT definition.table_name,
                      accounting.table_definition_id IS NOT NULL AS uses_accounting,
                      transfer.table_definition_id IS NOT NULL AS uses_accounting_transfer
               FROM table_definitions definition
               LEFT JOIN table_accounting_definitions accounting
                 ON accounting.table_definition_id = definition.id
               LEFT JOIN table_accounting_transfer_definitions transfer
                 ON transfer.table_definition_id = definition.id
               WHERE definition.schema_id = $1
                 AND definition.deleted = FALSE
                 AND (accounting.table_definition_id IS NOT NULL
                      OR transfer.table_definition_id IS NOT NULL)
               ORDER BY definition.canonical_table_name"#,
        )
        .bind(schema_id)
        .fetch_all(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Accounting dependency lookup failed: {error}"))
        })?;
        if !dependencies.is_empty() {
            let dependencies = dependencies
                .into_iter()
                .map(|dependency| {
                    let table_name: String = dependency.get("table_name");
                    let mut features = Vec::new();
                    if dependency.get::<bool, _>("uses_accounting") {
                        features.push("ACCOUNTING");
                    }
                    if dependency.get::<bool, _>("uses_accounting_transfer") {
                        features.push("ACCOUNTING_TRANSFER");
                    }
                    format!("{table_name} ({})", features.join(", "))
                })
                .collect::<Vec<_>>()
                .join(", ");
            return Err(Status::failed_precondition(format!(
                "The ACCOUNT table cannot be deleted while these tables depend on it: {dependencies}. Delete those tables first"
            )));
        }
    }

    // An empty ACCOUNT catalogue can be removed safely. Its registration must
    // be deleted first because it intentionally restricts definition deletion.
    sqlx::query("DELETE FROM profile_account_definitions WHERE table_definition_id = $1")
        .bind(table_def_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Account catalogue cleanup failed: {error}"))
        })?;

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

    schema_change.commit(transaction)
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

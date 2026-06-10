// src/tables_data/handlers/delete_table_data.rs
use crate::indexer::{IndexCommand, IndexCommandData};
use crate::shared::schema_qualifier::qualify_table_name_for_data;
use common::proto::komp_ac::tables_data::{DeleteTableDataRequest, DeleteTableDataResponse};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::Status; // Import schema qualifier
use tracing::error;

pub async fn delete_table_data(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<DeleteTableDataResponse, Status> {
    // Lookup profile
    let schema = sqlx::query!(
        "SELECT id FROM schemas WHERE name = $1",
        request.profile_name
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Profile lookup error: {}", e)))?;

    let schema_id = match schema {
        Some(s) => s.id,
        None => return Err(Status::not_found("Profile not found")),
    };

    // Verify table exists in profile
    let table_exists = sqlx::query!(
        "SELECT 1 AS exists FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2",
        schema_id,
        request.table_name
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Table verification error: {}", e)))?;

    if table_exists.is_none() {
        return Err(Status::not_found("Table not found in profile"));
    }

    // Qualify table name with schema
    let qualified_table =
        qualify_table_name_for_data(db_pool, &request.profile_name, &request.table_name).await?;

    // Perform soft delete using qualified table name
    let query = format!(
        "UPDATE {}
        SET deleted = true
        WHERE id = $1 AND deleted = false",
        qualified_table
    );

    let result = sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(request.record_id)
        .execute(db_pool)
        .await;

    let rows_affected = match result {
        Ok(result) => result.rows_affected(),
        Err(e) => {
            // Handle "relation does not exist" error specifically
            if let Some(db_err) = e.as_database_error() {
                if db_err.code() == Some(std::borrow::Cow::Borrowed("42P01")) {
                    return Err(Status::internal(format!(
                        "Table '{}' is defined but does not physically exist in the database as {}",
                        request.table_name, qualified_table
                    )));
                }
            }
            return Err(Status::internal(format!("Delete operation failed: {}", e)));
        }
    };

    let success = rows_affected > 0;

    if success {
        let command = IndexCommand::Delete(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: request.table_name.clone(),
            row_id: request.record_id,
        });

        if let Err(e) = indexer_tx.send(command).await {
            error!(
                "CRITICAL: DB delete for table '{}' in profile '{}' (id: {}) succeeded but failed to queue index delete: {}. Search index is now inconsistent.",
                request.table_name, request.profile_name, request.record_id, e
            );
        }
    }

    Ok(DeleteTableDataResponse { success })
}

// src/tables_data/handlers/delete_table_data.rs
use crate::indexer::{IndexCommand, IndexCommandData};
use crate::shared::column_mapping::{display_to_physical_map, load_table_column_mappings};
use crate::shared::schema_qualifier::qualify_table_name_for_data;
use crate::tables_data::handlers::derived_recompute::{
    propagate_derived_changes, recomputed_row_responses, FieldChange,
};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::{DeleteTableDataRequest, DeleteTableDataResponse};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use tokio::sync::mpsc;
use tonic::Status; // Import schema qualifier
use tracing::error;

use super::{row_stale_status, validate_expected_row};

pub async fn delete_table_data(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<DeleteTableDataResponse, Status> {
    delete_table_data_inner(db_pool, request, indexer_tx, None).await
}

pub async fn delete_table_data_checked(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    expected_row: HashMap<String, String>,
) -> Result<DeleteTableDataResponse, Status> {
    delete_table_data_inner(db_pool, request, indexer_tx, Some(expected_row)).await
}

async fn delete_table_data_inner(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    expected_row: Option<HashMap<String, String>>,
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
    let table_definition = sqlx::query!(
        "SELECT id, columns FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2",
        schema_id,
        request.table_name
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Table verification error: {}", e)))?;

    let table_definition = table_definition
        .ok_or_else(|| Status::not_found("Table not found in profile"))?;
    let columns = serde_json::from_value::<Vec<ColumnDefinition>>(table_definition.columns)
        .map_err(|error| Status::internal(format!("Invalid table columns: {}", error)))?;
    let column_mappings = load_table_column_mappings(db_pool, table_definition.id, &columns)
        .await
        .map_err(|error| Status::internal(format!("Column mapping lookup error: {}", error)))?;
    let display_to_physical = display_to_physical_map(&column_mappings);
    let linked_tables = sqlx::query_scalar::<_, String>(
        r#"SELECT linked.table_name
           FROM table_definition_links link
           JOIN table_definitions linked ON linked.id = link.linked_table_id
           WHERE link.source_table_id = $1"#,
    )
    .bind(table_definition.id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Foreign key lookup error: {}", error)))?;
    if let Some(expected_row) = &expected_row {
        let allowed_columns = display_to_physical
            .keys()
            .cloned()
            .chain(["id".to_string(), "deleted".to_string()])
            .chain(
                linked_tables
                    .into_iter()
                    .map(|table_name| format!("{}_id", table_name)),
            )
            .collect::<HashSet<_>>();
        if let Some(invalid) = expected_row
            .keys()
            .find(|column| !allowed_columns.contains(*column))
        {
            return Err(Status::invalid_argument(format!(
                "Invalid expected row column: {}",
                invalid
            )));
        }
    }

    // Qualify table name with schema
    let qualified_table =
        qualify_table_name_for_data(db_pool, &request.profile_name, &request.table_name).await?;

    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| Status::internal(format!("Failed to start delete transaction: {}", error)))?;
    let expected_columns = expected_row
        .as_ref()
        .map(|expected| {
            expected
                .keys()
                .map(|display_name| {
                    let physical_name = display_to_physical
                        .get(display_name)
                        .map(String::as_str)
                        .unwrap_or(display_name);
                    format!(
                        "COALESCE(row_data.\"{}\"::TEXT, '') AS \"{}\"",
                        physical_name, display_name
                    )
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let expected_columns_sql = if expected_columns.is_empty() {
        String::new()
    } else {
        format!(", {}", expected_columns.join(", "))
    };
    let context_query = format!(
        "SELECT to_jsonb(row_data) AS row_json{} FROM {} row_data WHERE id = $1 AND deleted = FALSE FOR UPDATE",
        expected_columns_sql, qualified_table
    );
    let previous_row = sqlx::query(sqlx::AssertSqlSafe(context_query))
        .bind(request.record_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to load deleted row context: {}", error)))?;
    let previous_json = previous_row
        .as_ref()
        .map(|row| row.try_get::<serde_json::Value, _>("row_json"))
        .transpose()
        .map_err(|error| Status::internal(format!("Failed to read deleted row context: {}", error)))?;

    if expected_row.is_some() && previous_row.is_none() {
        return Err(row_stale_status(format!(
            "Row {} was deleted after it was loaded. No data was changed.",
            request.record_id
        )));
    }

    if let (Some(expected_row), Some(previous_row)) = (&expected_row, &previous_row) {
        let current_row = expected_row
            .keys()
            .map(|column| {
                previous_row
                    .try_get::<String, _>(column.as_str())
                    .map(|value| (column.clone(), value))
            })
            .collect::<Result<HashMap<_, _>, _>>()
            .map_err(|error| Status::internal(format!("Failed to read current row: {}", error)))?;
        validate_expected_row(expected_row, &current_row)?;
    }

    // Perform soft delete using qualified table name
    let query = format!(
        "UPDATE {}
        SET deleted = true
        WHERE id = $1 AND deleted = false",
        qualified_table
    );

    let result = sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(request.record_id)
        .execute(&mut *tx)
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

    let mut derived_rows = Vec::new();
    if success {
        let previous_context = previous_json.map(|value| {
            value
                .as_object()
                .into_iter()
                .flatten()
                .map(|(key, value)| {
                    let value = value
                        .as_str()
                        .map(ToString::to_string)
                        .unwrap_or_else(|| value.to_string());
                    (key.clone(), value)
                })
                .collect::<HashMap<_, _>>()
        });
        let mut changed_columns = columns
            .into_iter()
            .map(|column| column.name)
            .collect::<HashSet<_>>();
        if let Some(context) = &previous_context {
            changed_columns.extend(
                context
                    .keys()
                    .filter(|key| key.ends_with("_id"))
                    .cloned(),
            );
        }
        derived_rows = propagate_derived_changes(
            &mut tx,
            db_pool,
            schema_id,
            &request.profile_name,
            FieldChange {
                table_id: table_definition.id,
                table_name: request.table_name.clone(),
                row_id: request.record_id,
                columns: changed_columns,
                initialize_derived_columns: false,
                previous_context,
                deleted: true,
            },
        )
        .await?;
    }
    tx.commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to commit delete transaction: {}", error)))?;
    let recomputed_rows = recomputed_row_responses(&derived_rows);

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
        for row in derived_rows {
            let command = IndexCommand::AddOrUpdate(IndexCommandData {
                profile_name: request.profile_name.clone(),
                table_name: row.table_name,
                row_id: row.row_id,
            });
            if let Err(error) = indexer_tx.send(command).await {
                error!("Failed to queue aggregate-derived row for indexing: {}", error);
            }
        }
    }

    Ok(DeleteTableDataResponse {
        success,
        recomputed_rows,
    })
}

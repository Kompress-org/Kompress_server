// src/tables_data/handlers/delete_table_data.rs
use crate::indexer::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use crate::shared::column_mapping::load_table_column_mappings;
use crate::shared::money::money_from_decimal;
use crate::shared::schema_qualifier::qualify_table_name_for_data;
use crate::shared::system_table::reject_system_table_rows_by_id;
use crate::shared::temporal::{TemporalType, read_temporal_text};
use crate::tables_data::handlers::derived_recompute::{
    FieldChange, propagate_derived_changes, recomputed_row_responses,
};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::{DeleteTableDataRequest, DeleteTableDataResponse};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use tokio::sync::mpsc;
use tonic::Status; // Import schema qualifier
use tracing::warn;

use super::row_stale_status;
use super::{SERIALIZABLE_MAX_ATTEMPTS, is_serialization_failure, wait_before_serialization_retry};

pub async fn delete_table_data(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<DeleteTableDataResponse, Status> {
    for attempt in 1..=SERIALIZABLE_MAX_ATTEMPTS {
        let result = delete_table_data_attempt(db_pool, request.clone(), indexer_tx).await;
        match result {
            Err(status)
                if attempt < SERIALIZABLE_MAX_ATTEMPTS && is_serialization_failure(&status) =>
            {
                warn!(attempt, "Retrying serialized table-data delete");
                wait_before_serialization_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(Status::internal("Serializable delete retry loop exhausted"))
}

async fn delete_table_data_attempt(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<DeleteTableDataResponse, Status> {
    if request.record_id <= 0 {
        return Err(Status::invalid_argument("Record ID must be positive"));
    }

    let expected_revision = request.expected_revision;
    if expected_revision < 1 {
        return Err(Status::invalid_argument(
            "Expected row revision must be positive",
        ));
    }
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
        "SELECT id, columns, base_currency FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2",
        schema_id,
        request.table_name
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Table verification error: {}", e)))?;

    let table_definition =
        table_definition.ok_or_else(|| Status::not_found("Table not found in profile"))?;
    reject_system_table_rows_by_id(db_pool, table_definition.id).await?;
    let columns = serde_json::from_value::<Vec<ColumnDefinition>>(table_definition.columns)
        .map_err(|error| Status::internal(format!("Invalid table columns: {}", error)))?;
    let column_mappings = load_table_column_mappings(db_pool, table_definition.id, &columns)
        .await
        .map_err(|error| Status::internal(format!("Column mapping lookup error: {}", error)))?;
    let linked_tables = sqlx::query_scalar::<_, String>(
        r#"SELECT linked.table_name
           FROM table_definition_links link
           JOIN table_definitions linked ON linked.id = link.linked_table_id
           WHERE link.source_table_id = $1"#,
    )
    .bind(table_definition.id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Table link lookup error: {}", error)))?;
    // Qualify table name with schema
    let qualified_table =
        qualify_table_name_for_data(db_pool, &request.profile_name, &request.table_name).await?;

    let mut tx = db_pool.begin().await.map_err(|error| {
        Status::internal(format!("Failed to start delete transaction: {}", error))
    })?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to isolate delete transaction: {}", error))
        })?;
    let mut context_selections = vec![
        "id".to_string(),
        "deleted".to_string(),
        "row_revision".to_string(),
    ];
    context_selections.extend(column_mappings.iter().map(|mapping| {
        if mapping.field_type.eq_ignore_ascii_case("money")
            || TemporalType::parse(&mapping.field_type).is_ok()
        {
            format!("\"{}\"", mapping.physical_name)
        } else {
            format!(
                "COALESCE(\"{}\"::TEXT, '') AS \"{}\"",
                mapping.physical_name, mapping.physical_name
            )
        }
    }));
    context_selections.extend(linked_tables.iter().map(|table_name| {
        format!(
            "COALESCE(\"{0}_id\"::TEXT, '') AS \"{0}_id\"",
            table_name
        )
    }));
    let context_query = format!(
        "SELECT {} FROM {} WHERE id = $1 FOR UPDATE",
        context_selections.join(", "),
        qualified_table
    );
    let previous_row = sqlx::query(sqlx::AssertSqlSafe(context_query))
        .bind(request.record_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| {
            if error.as_database_error().is_some_and(|db_error| {
                db_error.code() == Some(std::borrow::Cow::Borrowed("42P01"))
            }) {
                return Status::internal(format!(
                    "Table '{}' is defined but does not physically exist in the database as {}",
                    request.table_name, qualified_table
                ));
            }
            Status::internal(format!("Failed to load deleted row context: {}", error))
        })?;

    let Some(previous_row) = previous_row else {
        return Err(Status::not_found(format!(
            "Row {} was not found",
            request.record_id
        )));
    };
    let current_revision: i64 = previous_row
        .try_get("row_revision")
        .map_err(|error| Status::internal(format!("Failed to decode row revision: {}", error)))?;
    let deleted: bool = previous_row
        .try_get("deleted")
        .map_err(|error| Status::internal(format!("Failed to decode deletion state: {}", error)))?;

    if deleted {
        return Err(row_stale_status(format!(
            "Row {} was deleted after it was loaded. No data was changed.",
            request.record_id
        )));
    }

    if current_revision != expected_revision {
        return Err(row_stale_status(format!(
            "Row {} changed after it was loaded (loaded revision {}, current revision {}). No data was deleted.",
            request.record_id, expected_revision, current_revision
        )));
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
        crate::accounting::soft_delete_source_lines(
            &mut tx,
            table_definition.id,
            request.record_id,
        )
        .await?;
        let mut previous_context = HashMap::new();
        for mapping in &column_mappings {
            let value = if mapping.field_type.eq_ignore_ascii_case("money") {
                let currency = table_definition.base_currency.as_deref().ok_or_else(|| {
                    Status::internal("MONEY table is missing its base currency")
                })?;
                previous_row
                    .try_get::<Option<Decimal>, _>(mapping.physical_name.as_str())
                    .map_err(|error| {
                        Status::internal(format!("Failed to decode deleted money value: {}", error))
                    })?
                    .map(|amount| {
                        money_from_decimal(amount, currency)
                            .map(|money| money.amount().to_string())
                            .map_err(Status::internal)
                    })
                    .transpose()?
                    .unwrap_or_default()
            } else if let Ok(temporal_type) = TemporalType::parse(&mapping.field_type) {
                read_temporal_text(&previous_row, mapping.physical_name.as_str(), temporal_type)?
            } else {
                previous_row
                    .try_get(mapping.physical_name.as_str())
                    .map_err(|error| {
                        Status::internal(format!("Failed to decode deleted value: {}", error))
                    })?
            };
            previous_context.insert(mapping.physical_name.clone(), value);
        }
        for table_name in &linked_tables {
            let column = format!("{}_id", table_name);
            previous_context.insert(
                column.clone(),
                previous_row.try_get(column.as_str()).map_err(|error| {
                    Status::internal(format!("Failed to decode deleted link value: {}", error))
                })?,
            );
        }
        let previous_context = Some(previous_context);
        let mut changed_columns = columns
            .into_iter()
            .map(|column| column.name)
            .collect::<HashSet<_>>();
        if let Some(context) = &previous_context {
            changed_columns.extend(context.keys().filter(|key| key.ends_with("_id")).cloned());
        }
        derived_rows = propagate_derived_changes(
            &mut tx,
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
    if success {
        enqueue_search_index_job(
            &mut tx,
            &request.profile_name,
            &request.table_name,
            request.record_id,
            SearchIndexOperation::Delete,
        )
        .await
        .map_err(|error| {
            Status::internal(format!(
                "Failed to persist search-index delete job: {error}"
            ))
        })?;
        for row in &derived_rows {
            enqueue_search_index_job(
                &mut tx,
                &request.profile_name,
                &row.table_name,
                row.row_id,
                SearchIndexOperation::Upsert,
            )
            .await
            .map_err(|error| {
                Status::internal(format!(
                    "Failed to persist derived-row indexing job: {error}"
                ))
            })?;
        }
    }
    tx.commit().await.map_err(|error| {
        Status::internal(format!("Failed to commit delete transaction: {}", error))
    })?;
    let recomputed_rows = recomputed_row_responses(&derived_rows);

    if success {
        let command = IndexCommand::Delete(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: request.table_name.clone(),
            row_id: request.record_id,
        });

        notify_indexer(indexer_tx, command);
    }

    Ok(DeleteTableDataResponse {
        success,
        recomputed_rows,
    })
}

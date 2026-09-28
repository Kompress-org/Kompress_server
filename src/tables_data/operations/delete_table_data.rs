// src/tables_data/operations/delete_table_data.rs
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use crate::catalog::shared::system_table::reject_system_table_rows_by_id;
use common::proto::komp_ac::tables_data::{DeleteTableDataRequest, DeleteTableDataResponse};
use sqlx::{PgPool, Row};
use tokio::sync::mpsc;
use tonic::Status; // Import schema qualifier
use tracing::warn;

use super::row_stale_status;
use super::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

pub async fn delete_table_data(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    actor_id: Option<uuid::Uuid>,
) -> Result<DeleteTableDataResponse, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = delete_table_data_attempt(db_pool, request.clone(), indexer_tx, actor_id).await;
        match result {
            Err(status)
                if attempt < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                warn!(attempt, "Retrying table-data delete transaction");
                wait_before_transaction_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(crate::error::internal("Serializable delete retry loop exhausted"))
}

async fn delete_table_data_attempt(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    actor_id: Option<uuid::Uuid>,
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
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &request.profile_name).await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        &request.table_name,
    )
    .await?;

    let mut tx = db_pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start delete transaction: {}", error))
    })?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to isolate delete transaction: {}", error))
        })?;
    // Verify table exists in profile
    reject_system_table_rows_by_id(&mut *tx, resolved.table_definition_id).await?;
    let source = crate::catalog::shared::table_source::load(&mut *tx, resolved.table_definition_id).await?;
    // Qualify table name with schema
    let qualified_table = source.physical_relation();
    let scope = source.scope_predicate();
    let version = if source.history() == crate::catalog::module_tables::table_spec::HistoryPolicy::CurrentOnly {
        "1::BIGINT AS version"
    } else { "version" };
    let context_query = format!(
        "SELECT id, deleted, row_revision, {version} FROM {} WHERE id = $1 AND {scope} FOR UPDATE",
        qualified_table,
    );
    let previous_row = sqlx::query(sqlx::AssertSqlSafe(context_query))
        .bind(request.record_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| {
            if error.as_database_error().is_some_and(|db_error| {
                db_error.code() == Some(std::borrow::Cow::Borrowed("42P01"))
            }) {
                return crate::error::internal(format!(
                    "Table '{}' is defined but does not physically exist in the database as {}",
                    request.table_name, qualified_table
                ));
            }
            crate::error::internal(format!("Failed to load deleted row context: {}", error))
        })?;

    let Some(previous_row) = previous_row else {
        return Err(Status::not_found(format!(
            "Row {} was not found",
            request.record_id
        )));
    };
    let current_revision: i64 = previous_row
        .try_get("row_revision")
        .map_err(|error| crate::error::internal(format!("Failed to decode row revision: {}", error)))?;
    let deleted: bool = previous_row
        .try_get("deleted")
        .map_err(|error| crate::error::internal(format!("Failed to decode deletion state: {}", error)))?;
    let current_version: i64 = previous_row
        .try_get("version")
        .map_err(|error| crate::error::internal(format!("Failed to decode row version: {}", error)))?;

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
    if super::row_versioning::row_version_has_references(
        &mut tx,
        &resolved,
        request.record_id,
        current_version,
    )
    .await?
    {
        return Err(Status::failed_precondition(
            "Archive this row before deleting it because current records still use its version",
        ));
    }
    let accounting_before = crate::modules::inventory_valuation::capture_document_posting(
        &mut tx, &request.profile_name, resolved.schema_id, resolved.table_definition_id, request.record_id,
    ).await?;
    let capability_context = crate::capabilities::RowContext {
        table: crate::capabilities::TableContext {
            schema_id: resolved.schema_id,
            profile_name: &request.profile_name,
            table_definition_id: resolved.table_definition_id,
            table_name: &resolved.table_name,
            qualified_table: &qualified_table,
        },
        mutation: crate::capabilities::RowMutation::Delete,
        record_id: Some(request.record_id),
        revision: current_revision,
        actor_id,
        previous: None,
        changes: None,
        options: None,
    };
    crate::capabilities::registry().row(
        &mut tx, crate::capabilities::RowPhase::BeforeWrite, &capability_context,
    ).await?;

    let mut quantities = crate::quantity_ledger::Reconciliation::default();
    crate::quantity_ledger::reverse_row_effects(
        &mut tx,
        &request.profile_name,
        resolved.table_definition_id,
        request.record_id,
        &mut quantities,
    )
    .await?;
    let projected_rows = crate::boolean_ledger::reverse_row_effects(
        &mut tx,
        &request.profile_name,
        resolved.table_definition_id,
        request.record_id,
    )
    .await?;

    // Perform soft delete using qualified table name
    let query = format!(
        "UPDATE {}
        SET deleted = true
        WHERE id = $1 AND deleted = false AND {scope}",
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
                    return Err(crate::error::internal(format!(
                        "Table '{}' is defined but does not physically exist in the database as {}",
                        request.table_name, qualified_table
                    )));
                }
            }
            return Err(crate::error::internal(format!("Delete operation failed: {}", e)));
        }
    };

    let success = rows_affected > 0;

    if success {
        crate::capabilities::registry().row(
            &mut tx, crate::capabilities::RowPhase::AfterWrite, &capability_context,
        ).await?;
    }
    let signature = serde_json::json!({"profile": request.profile_name, "table": request.table_name, "id": request.record_id, "revision": expected_revision});
    let inventory_preview = crate::modules::inventory_valuation::review_change(
        &mut tx, &request.profile_name, resolved.schema_id, resolved.table_definition_id, request.record_id,
        crate::capabilities::RowMutation::Delete, actor_id, request.inventory_review.unwrap_or_default(), &signature, &mut quantities, accounting_before, &projected_rows,
    ).await?;
    if let Some(preview) = inventory_preview {
        tx.rollback().await.map_err(crate::error::internal)?;
        return Ok(DeleteTableDataResponse { success: false, inventory_preview: Some(preview) });
    }
    if success && source.storage.is_none() {
        enqueue_search_index_job(
            &mut tx,
            &request.profile_name,
            &resolved.table_name,
            request.record_id,
            SearchIndexOperation::Delete,
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to persist search-index delete job: {error}"
            ))
        })?;
    }
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit delete transaction: {}", error))
    })?;
    if success {
        let command = IndexCommand::Delete(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: request.table_name.clone(),
            row_id: request.record_id,
        });

        notify_indexer(indexer_tx, command);
    }

    Ok(DeleteTableDataResponse { success, inventory_preview: None })
}

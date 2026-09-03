use common::proto::komp_ac::tables_data::{
    PostTableDataRequest, PostTableDataResponse, TableDataImportRow, TableDataImportWarning,
};
use prost::Message;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

pub(crate) struct CommitResult {
    pub(crate) inserted_rows: i64,
    pub(crate) warnings: Vec<TableDataImportWarning>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct StoredImportWarning {
    row_index: i64,
    table_name: String,
    message: String,
}

use crate::search::{BulkIndexCommandData, IndexCommand, notify_indexer};
use crate::steel::execution;
use crate::tables_data::operations::link_display::LinkDisplayCache;
use crate::tables_data::operations::post_table_data::insert_table_data_row_in_transaction;
use crate::tables_data::retry::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

pub(crate) async fn commit(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
    authorized_tables: &[String],
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<CommitResult, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = commit_attempt(
            pool,
            import_id,
            actor_id,
            authorized_tables,
            indexer_tx,
            user_timezone,
            phone_country,
        )
        .await;
        match result {
            Err(status)
                if attempt < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                wait_before_transaction_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(crate::error::internal(
        "Import transaction retry loop exhausted",
    ))
}

async fn commit_attempt(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
    authorized_tables: &[String],
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<CommitResult, Status> {
    let mut transaction = pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start import transaction: {error}"))
    })?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to isolate import: {error}")))?;

    let (profile_name, status, inserted_rows, stored_warnings) = sqlx::query_as::<
        _,
        (String, String, Option<i64>, serde_json::Value),
    >(
        r#"SELECT profile_name, status, inserted_rows, warnings FROM table_data_imports
           WHERE id = $1 AND actor_id = $2 FOR UPDATE"#,
    )
    .bind(import_id)
    .bind(actor_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock import session: {error}")))?
    .ok_or_else(|| Status::not_found("Import session not found"))?;
    if status == "committed" {
        transaction.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to finish committed import lookup: {error}"))
        })?;
        let inserted_rows = inserted_rows.ok_or_else(|| {
            crate::error::internal("Committed import is missing its inserted row count")
        })?;
        return Ok(CommitResult {
            inserted_rows,
            warnings: decode_warnings(stored_warnings)?,
        });
    }

    let staged_definitions = sqlx::query(
        r#"SELECT table_name, table_definition_id, import_revision
           FROM table_data_import_staged_tables
           WHERE import_id = $1 ORDER BY table_name"#,
    )
    .bind(import_id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load staged table definitions: {error}")))?;
    let mut staged_table_names = HashSet::with_capacity(staged_definitions.len());
    for staged_definition in staged_definitions {
        let table_name: String = staged_definition
            .try_get("table_name")
            .map_err(|error| crate::error::internal(format!("Invalid staged table definition: {error}")))?;
        let expected_table_id: i64 = staged_definition
            .try_get("table_definition_id")
            .map_err(|error| crate::error::internal(format!("Invalid staged table id: {error}")))?;
        let expected_revision: i64 = staged_definition
            .try_get("import_revision")
            .map_err(|error| crate::error::internal(format!("Invalid staged table revision: {error}")))?;
        let resolved = crate::catalog::table_resolution::resolve_visible_table(
            &mut *transaction,
            &profile_name,
            &table_name,
        )
        .await
        .map_err(|_| Status::failed_precondition(format!(
            "Table '{table_name}' changed after import preparation; prepare the import again"
        )))?;
        let current_revision = sqlx::query_scalar::<_, i64>(
            "SELECT import_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR SHARE",
        )
        .bind(resolved.table_definition_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock import table definition: {error}")))?
        .ok_or_else(|| Status::failed_precondition(format!(
            "Table '{table_name}' changed after import preparation; prepare the import again"
        )))?;
        if resolved.table_definition_id != expected_table_id || current_revision != expected_revision {
            return Err(super::staging::revision_changed(
                &table_name,
                expected_revision,
                current_revision,
            ));
        }
        staged_table_names.insert(table_name);
    }

    let staged = sqlx::query(
        r#"SELECT table_name, row_payload
           FROM table_data_import_staged_rows
           WHERE import_id = $1 ORDER BY ordinal"#,
    )
    .bind(import_id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load staged rows: {error}")))?;
    if staged.is_empty() {
        return Err(Status::failed_precondition(
            "Import contains no staged rows",
        ));
    }

    let authorized_tables = authorized_tables
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let mut rows = Vec::with_capacity(staged.len());
    for row in staged {
        let table_name: String = row
            .try_get("table_name")
            .map_err(|error| crate::error::internal(format!("Invalid staged table: {error}")))?;
        let payload: Vec<u8> = row
            .try_get("row_payload")
            .map_err(|error| crate::error::internal(format!("Invalid staged row: {error}")))?;
        // Authorization happened before the long-running transaction. This exact-set check
        // prevents a concurrently staged table from crossing that boundary.
        if !authorized_tables.contains(table_name.as_str()) {
            return Err(Status::permission_denied(
                "Import changed while it was being authorized; retry the import",
            ));
        }
        if !staged_table_names.contains(&table_name) {
            return Err(Status::failed_precondition(
                "Import table definition snapshot is missing; prepare the import again",
            ));
        }
        let decoded = TableDataImportRow::decode(payload.as_slice()).map_err(|error| {
            crate::error::internal(format!("Stored import row could not be decoded: {error}"))
        })?;
        rows.push((table_name, decoded));
    }

    let responses = apply_rows_in_transaction(
        pool,
        &mut transaction,
        &profile_name,
        &rows,
        actor_id,
        indexer_tx,
        user_timezone,
        phone_country,
    )
    .await?;
    let inserted_rows = i64::try_from(responses.len())
        .map_err(|_| crate::error::internal("Committed import row count overflowed"))?;
    let warnings = import_warnings(&responses)?;
    let stored_warnings = serde_json::to_value(
        warnings
            .iter()
            .map(|warning| StoredImportWarning {
                row_index: warning.row_index,
                table_name: warning.table_name.clone(),
                message: warning.message.clone(),
            })
            .collect::<Vec<_>>(),
    )
    .map_err(|error| crate::error::internal(format!("Failed to encode import warnings: {error}")))?;

    sqlx::query("DELETE FROM table_data_import_staged_rows WHERE import_id = $1")
        .bind(import_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to clear staged rows: {error}")))?;
    sqlx::query("DELETE FROM table_data_import_staged_tables WHERE import_id = $1")
        .bind(import_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to clear staged table definitions: {error}")))?;
    sqlx::query(
        r#"UPDATE table_data_imports
           SET status = 'committed', inserted_rows = $2, warnings = $3,
               updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(import_id)
    .bind(inserted_rows)
    .bind(stored_warnings)
    .execute(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to finalize import: {error}")))?;

    transaction.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit complete import: {error}"))
    })?;
    notify_committed_rows(indexer_tx, &profile_name, &responses).await;
    Ok(CommitResult {
        inserted_rows,
        warnings,
    })
}

fn import_warnings(
    responses: &[(String, PostTableDataResponse)],
) -> Result<Vec<TableDataImportWarning>, Status> {
    let mut warnings = Vec::new();
    for (row_index, (table_name, response)) in responses.iter().enumerate() {
        let row_index = i64::try_from(row_index)
            .map_err(|_| crate::error::internal("Import warning row index overflowed"))?;
        warnings.extend(response.warnings.iter().map(|message| TableDataImportWarning {
            row_index,
            table_name: table_name.clone(),
            message: message.clone(),
        }));
    }
    Ok(warnings)
}

fn decode_warnings(value: serde_json::Value) -> Result<Vec<TableDataImportWarning>, Status> {
    serde_json::from_value::<Vec<StoredImportWarning>>(value)
        .map(|warnings| {
            warnings
                .into_iter()
                .map(|warning| TableDataImportWarning {
                    row_index: warning.row_index,
                    table_name: warning.table_name,
                    message: warning.message,
                })
                .collect()
        })
        .map_err(|error| crate::error::internal(format!("Stored import warnings are invalid: {error}")))
}

async fn apply_rows_in_transaction(
    pool: &PgPool,
    transaction: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    rows: &[(String, TableDataImportRow)],
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<Vec<(String, PostTableDataResponse)>, Status> {
    let mut responses = Vec::with_capacity(rows.len());
    let mut script_engine_caches = execution::ScriptEngineCacheSet::new();
    let mut link_display_cache = LinkDisplayCache::new();

    for (row_index, (table_name, row)) in rows.iter().enumerate() {
        let request = PostTableDataRequest {
            profile_name: profile_name.to_string(),
            table_name: table_name.clone(),
            data: row.data.clone(),
        };
        let response = insert_table_data_row_in_transaction(
            pool,
            &mut *transaction,
            request,
            indexer_tx,
            Some(&mut script_engine_caches),
            user_timezone,
            phone_country,
            Some(actor_id),
            Some(&mut link_display_cache),
        )
        .await
        .map_err(|status| import_row_failure(status, row_index))?;
        responses.push((table_name.clone(), response));
    }

    Ok(responses)
}

async fn notify_committed_rows(
    indexer_tx: &mpsc::Sender<IndexCommand>,
    profile_name: &str,
    responses: &[(String, PostTableDataResponse)],
) {
    let mut ids_by_table: HashMap<String, Vec<i64>> = HashMap::new();
    for (table_name, response) in responses {
        ids_by_table
            .entry(table_name.clone())
            .or_default()
            .push(response.inserted_id);
    }
    for (table_name, row_ids) in ids_by_table {
        if row_ids.is_empty() {
            continue;
        }
        notify_indexer(
            indexer_tx,
            IndexCommand::BulkAddOrUpdate(BulkIndexCommandData {
                profile_name: profile_name.to_string(),
                table_name,
                row_ids,
            }),
        );
    }
}

fn import_row_failure(mut status: Status, row_index: usize) -> Status {
    if let Ok(value) = row_index.to_string().parse() {
        status.metadata_mut().insert(
            common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY,
            value,
        );
    }
    status
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_failure_preserves_message_and_identifies_the_failed_row() {
        let status = import_row_failure(Status::internal("reference: example"), 7);

        assert_eq!(status.message(), "reference: example");
        assert_eq!(
            status
                .metadata()
                .get(common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY)
                .and_then(|value| value.to_str().ok()),
            Some("7")
        );
    }
}

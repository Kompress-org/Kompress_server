use common::proto::kompress::tables_data::{AffectedRecord, CommitTableDataImportResponse};
use common::proto::kompress::tables_data::{PostTableDataResponse, TableDataImportRow};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::{HashMap, HashSet};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::search::{
    BulkIndexCommandData, IndexCommand, SearchIndexPriority, notify_indexer,
    with_search_index_priority,
};
use super::link_matching::ImportLinkResolver;
use crate::catalog::shared::link_paths::LinkDisplayCache;
use crate::tables_data::operations::dependents::{Pending, merged};
use crate::tables_data::operations::post_table_data::{
    IncomingRow, TransactionalInsert, requires_serializable_insert, insert_row_in_transaction_with_options,
};
use crate::tables_data::retry::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

pub(crate) async fn commit(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
    authorized_tables: &[String],
    readable_link_targets: &HashSet<i64>,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<CommitTableDataImportResponse, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = commit_attempt(
            pool,
            import_id,
            actor_id,
            authorized_tables,
            readable_link_targets,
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
    readable_link_targets: &HashSet<i64>,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<CommitTableDataImportResponse, Status> {
    // The isolation level has to be set before the transaction's first query,
    // so whether a staged table feeds a related aggregate is read ahead of it
    // and checked again once the staged table definitions are locked.
    let staged_ids = staged_table_ids(pool, import_id).await?;
    let serializable = requires_serializable_insert(
        &mut *pool.acquire().await.map_err(crate::error::internal)?,
        &staged_ids,
    ).await?;
    let mut transaction = pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start import transaction: {error}"))
    })?;
    // A table feeding a related aggregate runs SERIALIZABLE: two writes must
    // not each validate an aggregate that misses the other's row.
    let isolation = if serializable {
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
    } else {
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
    };
    sqlx::query(isolation)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to isolate import: {error}")))?;

    let session = sqlx::query!(
        r#"SELECT profile_name, status AS "status: super::ImportStatus", inserted_rows FROM table_data_imports
           WHERE id = $1 AND actor_id = $2 FOR UPDATE"#,
        import_id,
        actor_id,
    )
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock import session: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-8336a818d8a7"))?;
    let (profile_name, status, inserted_rows) =
        (session.profile_name, session.status, session.inserted_rows);
    if status == super::ImportStatus::Committed {
        transaction.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to finish committed import lookup: {error}"))
        })?;
        return Ok(CommitTableDataImportResponse {
            success: true,
            affected_records: Vec::new(),
            inserted_rows: inserted_rows.ok_or_else(|| {
                crate::error::internal("Committed import is missing its inserted row count")
            })?,
        });
    }

    let staged_definitions = sqlx::query!(
        r#"SELECT table_name, table_definition_id, import_revision
           FROM table_data_import_staged_tables
           WHERE import_id = $1 ORDER BY table_name"#,
        import_id,
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load staged table definitions: {error}"))
    })?;
    let mut staged_table_names = HashSet::with_capacity(staged_definitions.len());
    let mut locked_ids = Vec::with_capacity(staged_definitions.len());
    for staged_definition in staged_definitions {
        let table_name = staged_definition.table_name;
        let expected_table_id = staged_definition.table_definition_id;
        let expected_revision = staged_definition.import_revision;
        let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut *transaction,
            &profile_name,
            &table_name,
        )
        .await
        .map_err(|_| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-e1c8b2142798",
                &[("v0", format!("{}", table_name))],
            )
        })?;
        let current_revision = sqlx::query_scalar!(
            "SELECT import_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR SHARE",
            resolved.table_definition_id,
        )
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock import table definition: {error}")))?
        .ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-e1c8b2142798", &[("v0", format!("{}", table_name))]))?;
        if resolved.table_definition_id != expected_table_id
            || current_revision != expected_revision
        {
            return Err(super::staging::revision_changed(
                &table_name,
                expected_revision,
                current_revision,
            ));
        }
        staged_table_names.insert(table_name);
        locked_ids.push(resolved.table_definition_id);
    }
    if !serializable && requires_serializable_insert(&mut *transaction, &locked_ids).await? {
        // Retried by `commit`, which then reads the tables' needs afresh.
        return Err(crate::error::internal(
            "Import isolation changed concurrently: SQLSTATE 40001",
        ));
    }

    let staged = sqlx::query!(
        r#"SELECT table_name, row_payload
           FROM table_data_import_staged_rows
           WHERE import_id = $1 ORDER BY ordinal"#,
        import_id,
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load staged rows: {error}")))?;
    if staged.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-2a721fbefb6f",
        ));
    }

    let authorized_tables = authorized_tables
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let mut rows = Vec::with_capacity(staged.len());
    for row in staged {
        let table_name = row.table_name;
        let payload = row.row_payload;
        // Authorization happened before the long-running transaction. This exact-set check
        // prevents a concurrently staged table from crossing that boundary.
        if !authorized_tables.contains(table_name.as_str()) {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-101e60aa27f4",
            ));
        }
        if !staged_table_names.contains(&table_name) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-597bf11b82ea",
            ));
        }
        let decoded = super::decode_row(&payload)?;
        rows.push((table_name, decoded));
    }

    // One invalidation per affected table, including indirect ledger targets.
    sqlx::query("SET LOCAL kompress.bulk_import = 'on'")
        .execute(&mut *transaction)
        .await
        .map_err(crate::error::internal)?;
    let (responses, affected_records) = with_search_index_priority(
        SearchIndexPriority::Import,
        apply_rows_in_transaction(
            pool,
            &mut transaction,
            &profile_name,
            &rows,
            readable_link_targets,
            actor_id,
            indexer_tx,
            user_timezone,
            phone_country,
        ),
    )
    .await?;
    let inserted_rows = i64::try_from(responses.len())
        .map_err(|_| crate::error::internal("Committed import row count overflowed"))?;

    sqlx::query!("DELETE FROM table_data_import_staged_rows WHERE import_id = $1", import_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to clear staged rows: {error}")))?;
    sqlx::query!("DELETE FROM table_data_import_staged_tables WHERE import_id = $1", import_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to clear staged table definitions: {error}"))
        })?;
    sqlx::query!(
        r#"UPDATE table_data_imports
           SET status = 'committed', inserted_rows = $2, updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
        import_id,
        inserted_rows,
    )
    .execute(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to finalize import: {error}")))?;

    transaction.commit().await.map_err(crate::error::database_with("Failed to commit complete import"))?;
    notify_committed_rows(indexer_tx, &profile_name, &responses, &affected_records).await;
    Ok(CommitTableDataImportResponse {
        success: true,
        inserted_rows,
        affected_records,
    })
}

/// The tables an import staged rows for, read before its transaction starts.
async fn staged_table_ids(pool: &PgPool, import_id: Uuid) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar::<_, i64>(
        "SELECT table_definition_id FROM table_data_import_staged_tables WHERE import_id = $1",
    )
    .bind(import_id)
    .fetch_all(pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load staged table definitions: {error}"))
    })
}

async fn apply_rows_in_transaction(
    pool: &PgPool,
    transaction: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    rows: &[(String, TableDataImportRow)],
    readable_link_targets: &HashSet<i64>,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<(Vec<(String, PostTableDataResponse)>, Vec<AffectedRecord>), Status> {
    let mut link_resolver = ImportLinkResolver::new(readable_link_targets);
    let mut responses = Vec::with_capacity(rows.len());
    let mut link_display_cache = LinkDisplayCache::new();
    let mut pending = Pending::default();

    for (row_index, (table_name, row)) in rows.iter().enumerate() {
        let reference_match = common::proto::kompress::tables_data::ImportReferenceMatch::try_from(
            row.reference_match,
        )
        .map_err(|_| {
            import_row_failure(
                crate::i18n::status(tonic::Code::InvalidArgument, "server-09801fb056e5"),
                row_index,
            )
        })?;
        let data = crate::catalog::shared::row_data::PhysicalRow::from_storage(row.data.clone());
        let insert = TransactionalInsert {
            profile_name: profile_name.to_string(),
            table_name: table_name.clone(),
            row: IncomingRow::Import {
                data,
                links: link_resolver
                    .row_links(row)
                    .map_err(|status| import_row_failure(status, row_index))?,
                reference_match,
            },
            actor: actor_id,
            user_timezone: user_timezone.to_string(),
            phone_country: phone_country.map(str::to_string),
        };
        let response = insert_row_in_transaction_with_options(
            pool,
            &mut *transaction,
            insert,
            indexer_tx,
            &mut link_display_cache,
            None, Some(&mut pending),
        )
        .await
        .map_err(|status| import_row_failure(status, row_index))?;
        responses.push((table_name.clone(), response));
    }

    let derived = Box::pin(pending.finish(transaction, profile_name, Some(actor_id), None)).await?;
    let affected = merged(responses.iter_mut().flat_map(|(_, row)| std::mem::take(&mut row.affected_records))
        .chain(derived.records));
    Ok((responses, affected))
}

async fn notify_committed_rows(
    indexer_tx: &mpsc::Sender<IndexCommand>,
    profile_name: &str,
    responses: &[(String, PostTableDataResponse)],
    affected_records: &[AffectedRecord],
) {
    let mut ids_by_table: HashMap<String, Vec<i64>> = HashMap::new();
    for (table_name, response) in responses {
        ids_by_table
            .entry(table_name.clone())
            .or_default()
            .push(response.inserted_id);
    }
    for row in affected_records {
        ids_by_table.entry(row.table_name.clone()).or_default().push(row.id);
    }
    for (table_name, mut row_ids) in ids_by_table {
        row_ids.sort_unstable();
        row_ids.dedup();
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
        let problem = common::proto::kompress::tables_data::ImportRowProblem {
            title: "example".into(),
            ..Default::default()
        };
        let status = import_row_failure(common::grpc_error::with_import_row_problem(
            Status::internal("reference: example"), &problem,
        ), 7);
        assert_eq!(common::grpc_error::import_row_problem(&status), Some(problem));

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

// src/tables_data/operations/delete_table_data.rs
use crate::tables_data::audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event};
use crate::catalog::shared::system_table::reject_system_table_rows_by_id;
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use common::proto::kompress::tables_data::{DeleteTableDataRequest, DeleteTableDataResponse};
use sqlx::{PgPool, Postgres, Row, Transaction};

use super::post_table_data::TransactionScope;
use tokio::sync::mpsc;
use tonic::Status; // Import schema qualifier

use super::row_stale_status;

pub async fn delete_table_data(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    actor_id: Option<uuid::Uuid>,
) -> Result<DeleteTableDataResponse, Status> {
    // A conflicting concurrent write fails closed as `Aborted`; the caller
    // reloads the row and retries.
    delete_table_data_attempt(db_pool, request, indexer_tx, actor_id).await
}

/// Deletes inside a `RowBatch` transaction. The batch sets the isolation
/// level, runs `rows_written` for the options, commits and notifies the indexer.
pub(super) async fn delete_row_in_transaction(
    db_pool: &PgPool,
    transaction: &mut Transaction<'_, Postgres>,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    actor: uuid::Uuid,
    options: crate::capabilities::RowOptions,
    batch: &mut super::dependents::Pending,
) -> Result<DeleteTableDataResponse, Status> {
    Box::pin(delete_table_data_attempt_with_transaction(
        db_pool, request, indexer_tx, Some(actor), Some(transaction), Some(options), DeletePurpose::Ordinary, Some(batch),
    ))
    .await
}

async fn delete_table_data_attempt(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    actor_id: Option<uuid::Uuid>,
) -> Result<DeleteTableDataResponse, Status> {
    Box::pin(delete_table_data_attempt_with_transaction(
        db_pool, request, indexer_tx, actor_id, None, None, DeletePurpose::Ordinary, None,
    ))
    .await
}

enum DeletePurpose {
    Ordinary,
    Restore,
}

/// An individually approved extra item still goes through every ordinary
/// delete guard, including the refusal to cascade to owned descendants.
pub(super) async fn remove_extra(
    pool: &PgPool, tx: &mut Transaction<'_, Postgres>, request: DeleteTableDataRequest,
    indexer: &mpsc::Sender<IndexCommand>, actor: uuid::Uuid,
) -> Result<(), Status> {
    let result = Box::pin(delete_table_data_attempt_with_transaction(
        pool, request, indexer, Some(actor), Some(tx), None, DeletePurpose::Restore, None,
    )).await?;
    if !result.success {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-row-restore-stale"));
    }
    Ok(())
}

async fn delete_table_data_attempt_with_transaction(
    db_pool: &PgPool,
    request: DeleteTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    actor_id: Option<uuid::Uuid>,
    external_transaction: Option<&mut Transaction<'_, Postgres>>,
    capability_options: Option<crate::capabilities::RowOptions>,
    purpose: DeletePurpose,
    batch: Option<&mut super::dependents::Pending>,
) -> Result<DeleteTableDataResponse, Status> {
    if request.record_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-7c0c276b5d95",
        ));
    }

    let expected_revision = request.expected_revision;
    if expected_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a5be743ab7ed",
        ));
    }
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &request.profile_name)
        .await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        &request.table_name,
    )
    .await?;

    let owns_transaction = external_transaction.is_none();
    let mut transaction = match external_transaction {
        Some(transaction) => TransactionScope::Borrowed(transaction),
        None => TransactionScope::Owned(db_pool.begin().await.map_err(|error| {
            crate::error::internal(format!("Failed to start delete transaction: {}", error))
        })?),
    };
    let mut tx = transaction.as_mut();
    if owns_transaction {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to isolate delete transaction: {}", error))
            })?;
    }
    // Serialize row deletion with changes that re-post the table's rows.
    crate::catalog::repo::tables::lock_for_share(&mut **tx, resolved.table_definition_id)
        .await
        .map_err(crate::error::internal)?;
    // Verify table exists in profile
    reject_system_table_rows_by_id(&mut **tx, resolved.table_definition_id).await?;
    let source =
        crate::catalog::shared::table_source::load(&mut **tx, resolved.table_definition_id).await?;
    // Qualify table name with schema
    let qualified_table = source.physical_relation();
    let scope = source.scope_predicate();
    let version = if source.history()
        == crate::catalog::module_tables::table_spec::HistoryPolicy::CurrentOnly
    {
        "1::BIGINT AS version"
    } else {
        "version"
    };
    let context_query = format!(
        "SELECT id, deleted, row_revision, {version}
         FROM {} WHERE id = $1 AND {scope} FOR UPDATE",
        qualified_table,
    );
    let previous_row = sqlx::query(sqlx::AssertSqlSafe(context_query))
        .bind(request.record_id)
        .fetch_optional(&mut **tx)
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
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-a01f3bb8d323",
            &[("v0", format!("{}", request.record_id))],
        ));
    };
    let current_revision: i64 = previous_row.try_get("row_revision").map_err(|error| {
        crate::error::internal(format!("Failed to decode row revision: {}", error))
    })?;
    let deleted: bool = previous_row.try_get("deleted").map_err(|error| {
        crate::error::internal(format!("Failed to decode deletion state: {}", error))
    })?;
    let current_version: i64 = previous_row.try_get("version").map_err(|error| {
        crate::error::internal(format!("Failed to decode row version: {}", error))
    })?;

    if deleted {
        return Err(row_stale_status(
            "server-detail-eebc3813efa8",
            &[("v0", format!("{}", request.record_id))],
        ));
    }

    if current_revision != expected_revision {
        return Err(row_stale_status(
            "server-detail-d4e05dc6f19d",
            &[
                ("v0", format!("{}", request.record_id)),
                ("v1", format!("{}", expected_revision)),
                ("v2", format!("{}", current_revision)),
            ],
        ));
    }
    crate::tables_data::row_locks::guard_row_mutation(
        &mut tx,
        resolved.schema_id,
        resolved.table_definition_id,
        request.record_id,
        &[],
        crate::tables_data::row_locks::RowMutationKind::Delete,
    )
    .await?;
    let lifecycle = crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(
        &mut **tx,
        resolved.table_definition_id,
    )
    .await?;
    let owners = crate::tables_data::row_locks::guard_owner_on_delete(
        &mut tx,
        &source,
        resolved.table_definition_id,
        &lifecycle,
        request.record_id,
    )
    .await?;
    if super::row_versioning::row_has_lookup_references(&mut tx, &resolved, request.record_id)
        .await?
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-row-has-lookup-references",
        ));
    }
    if super::row_versioning::row_version_has_references(
        &mut tx,
        &resolved,
        request.record_id,
        current_version,
    )
    .await?
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-4b2d8d0941a7",
        ));
    }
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
        options: capability_options.as_ref().map(|options| options.values()),
    };
    crate::capabilities::registry()
        .row(
            &mut tx,
            crate::capabilities::RowPhase::BeforeWrite,
            &capability_context,
        )
        .await?;

    #[cfg(feature = "custom_eshop")]
    if source.history() == crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions
        && crate::modules::eshop::shared_revision(
            &mut tx, resolved.table_definition_id, request.record_id, current_revision, current_version,
        ).await?
    {
        super::row_versioning::save_row_version_in_tx(
            &mut tx, &resolved, &source, request.record_id, actor_id.unwrap_or_else(uuid::Uuid::nil),
        ).await?;
    }

    let mut single = super::dependents::Pending::default();
    let deferred = batch.is_some();
    let pending = batch.unwrap_or(&mut single);
    pending.live.before(
        tx, &request.profile_name, (resolved.table_definition_id, request.record_id), None, false,
    ).await?;
    if let Some(owners) = &owners {
        super::owned_history::before_change(
            &mut tx, owners, actor_id.unwrap_or_else(uuid::Uuid::nil),
        ).await?;
    }

    sqlx::query("DELETE FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = $2")
        .bind(resolved.table_definition_id)
        .bind(request.record_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    // Retain suspended values in any snapshot taken above, then release
    // this live consumer's temporary pins as part of the same transaction.
    sqlx::query(
        "DELETE FROM table_row_lookup_suspensions
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3",
    )
    .bind(resolved.schema_id)
    .bind(resolved.table_definition_id)
    .bind(request.record_id)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;

    let mut touched_ledger_targets = std::collections::BTreeSet::new();
    crate::ledgers::boolean::reverse_row_effects(
        &mut tx,
        &request.profile_name,
        resolved.table_definition_id,
        request.record_id,
        &mut touched_ledger_targets,
    )
    .await?;
    crate::ledgers::enumeration::reverse_row_effects(
        &mut tx,
        &request.profile_name,
        resolved.table_definition_id,
        request.record_id,
        &mut touched_ledger_targets,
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
        .execute(&mut **tx)
        .await;

    let rows_affected = match result {
        Ok(result) => result.rows_affected(),
        Err(e) => {
            if let Some(status) = crate::tables_data::row_locks::immutability_status(&e) {
                return Err(status);
            }
            // Handle "relation does not exist" error specifically
            if let Some(db_err) = e.as_database_error() {
                if db_err.code() == Some(std::borrow::Cow::Borrowed("42P01")) {
                    return Err(crate::error::internal(format!(
                        "Table '{}' is defined but does not physically exist in the database as {}",
                        request.table_name, qualified_table
                    )));
                }
            }
            return Err(crate::error::internal(format!(
                "Delete operation failed: {}",
                e
            )));
        }
    };

    let success = rows_affected > 0;
    let mut affected_records = Vec::new();

    if success {
        super::value_overrides::delete_row(
            &mut **tx,
            resolved.table_definition_id,
            request.record_id,
        )
        .await?;
        // The raw temporal input belongs to the live row, like its overrides.
        sqlx::query!(
            "DELETE FROM table_temporal_raw_values WHERE table_definition_id = $1 AND row_id = $2",
            resolved.table_definition_id,
            request.record_id,
        )
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let source_row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {} WHERE id = $1 AND {scope}",
            qualified_table
        )))
        .bind(request.record_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        record_row_audit_event(
            &mut tx,
            RowAuditEventSpec {
                schema_id: resolved.schema_id,
                table_definition_id: Some(resolved.table_definition_id),
                row_id: Some(request.record_id),
                event_kind: RowAuditEventKind::RowSoftDeleted,
                actor_id,
                row_revision: Some(source_row_revision),
                version_number: None,
                reason: String::new(),
                details: serde_json::json!({}),
            },
        )
        .await?;
        crate::ledgers::numeric::reverse_row_effects(
            &mut tx,
            &request.profile_name,
            resolved.table_definition_id,
            request.record_id,
            source_row_revision,
            &mut touched_ledger_targets,
        )
        .await?;
        super::write_pipeline::clear_pending(
            tx, resolved.table_definition_id, request.record_id, &mut touched_ledger_targets,
        ).await?;
        crate::table_script::waiting::save(
            tx, resolved.table_definition_id, request.record_id, &Default::default(),
        ).await?;
        pending.deleted(resolved.table_definition_id, request.record_id);
        pending.owners(tx, resolved.table_definition_id, owners.as_ref()).await?;
        pending.balances(touched_ledger_targets);
        if !deferred {
            let changes = Box::pin(single.finish(tx, &request.profile_name, actor_id, None)).await?;
            if matches!(purpose, DeletePurpose::Restore) && !changes.targets.is_empty() {
                return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-row-restore-ledger"));
            }
            affected_records = super::dependents::merged(changes.records);
        }
        affected_records.push(common::proto::kompress::tables_data::AffectedRecord {
            table_name: resolved.table_name.clone(), id: request.record_id, row_revision: source_row_revision,
            ..Default::default()
        });

        crate::capabilities::registry()
            .row(
                &mut tx,
                crate::capabilities::RowPhase::AfterWrite,
                &capability_context,
            )
            .await?;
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
    if let TransactionScope::Owned(mut tx) = transaction {
        if let Some(options) = &capability_options {
            options.values().rows_written(&mut tx).await?;
        }
        tx.commit().await.map_err(crate::error::database_with("Failed to commit delete transaction"))?;
    }
    if success && owns_transaction {
        let command = IndexCommand::Delete(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: request.table_name.clone(),
            row_id: request.record_id,
        });

        notify_indexer(indexer_tx, command);
    }

    Ok(DeleteTableDataResponse { success, affected_records })
}

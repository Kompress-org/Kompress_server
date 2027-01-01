//! Manual lock, unlock and retirement actions. Unlock and restore
//! release only their own lock, leaving independent locks intact.

use crate::db::DatabaseContext;
use crate::tables_data::audit_events::{AuditEventKind, AuditEventSpec, RESULTING_LOCK_STATE, record_audit_event};
use crate::tables_data::record_status::{self, ReadStatus, Viewer};
use common::proto::kompress::tables_data::{
    OwnerMovePreview, RecordAction, RecordLifecycleActionRequest, RecordStatus,
};
use sqlx::{PgPool, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::catalog::shared::table_resolution::{
    ResolvedTable, require_data_scope, resolve_visible_table,
};
use crate::catalog::shared::table_source::TableSource;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::table_definition::lifecycle_policy::load_table_lifecycle_policy;
use crate::tables_data::row_locks::{
    self, LockState, RetirementChange, RowLockLevel, RowLockRecord, RowLockSpec,
};
use crate::tables_data::write_transaction;

const MANUAL_OWNER: &str = "manual";
// The value stored with every manual lock.
const LOCK_REF: &str = "freeze";
const RETIRED_REF: &str = "retired";

/// The row after a lifecycle change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordLifecycleOutcome {
    pub record_revision: i64,
    pub lock_state: LockState,
    pub retired_at: Option<jiff::Timestamp>,
}

struct OpenedRow {
    target: ResolvedTable,
    source: TableSource,
}

/// What an action leaves behind. The status is read for the person who asked
/// for the action, in the same transaction, so it never takes over the
/// revision of somebody else's later change.
struct Changed {
    outcome: RecordLifecycleOutcome,
    status: Option<ReadStatus>,
}

/// The one lock a person holds. Retirement has a lock of its own.
pub(crate) fn is_manual_lock(lock: &RowLockRecord) -> bool {
    lock.owner_module == MANUAL_OWNER && lock.owner_ref == LOCK_REF
}

/// Runs an action for a person who may update the table, and returns the
/// protection that results from it.
pub(crate) async fn act(
    db: &DatabaseContext,
    action: RecordAction,
    args: RecordLifecycleActionRequest,
    actor: Uuid,
    role: &str,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<RecordStatus, Status> {
    let RecordLifecycleActionRequest { profile_name, table_name, id, expected_revision, reason, preview_token } = &args;
    let (id, revision) = (*id, *expected_revision);
    let may_read = crate::auth::rbac::may_read_table(db, role, profile_name, table_name).await?;
    let viewer = Some(Viewer { role, may_read, may_update: true });
    let changed = match action {
        RecordAction::AddManualLock => {
            lock_record(db, profile_name, table_name, id, revision, Some(actor), reason, viewer).await?
        }
        RecordAction::Retire => {
            retire(db, profile_name, table_name, id, revision, Some(actor), reason, indexer_tx, viewer).await?
        }
        RecordAction::RemoveManualLock | RecordAction::Restore => release(
            db, profile_name, table_name, id, revision, Some(actor), reason,
            (action == RecordAction::Restore).then_some(indexer_tx), preview_token, true, viewer,
        ).await?.0,
        RecordAction::Unspecified => return Err(crate::error::internal("Unspecified record action")),
    };
    let status = changed.status.ok_or_else(|| crate::error::internal("A record action has no status"))?;
    Ok(status.finish_saved(db, role, profile_name).await)
}

/// Locks the record. Only enum ledger postings can still change its values.
pub async fn add_manual_lock(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
) -> Result<RecordLifecycleOutcome, Status> {
    lock_record(db_pool, profile_name, table_name, row_id, expected_revision, actor_id, reason, None)
        .await.map(|changed| changed.outcome)
}

async fn lock_record(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
    viewer: Option<Viewer<'_>>,
) -> Result<Changed, Status> {
    write_transaction::retry(|| async {
        let (mut tx, row) =
            open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
        let table = row.target.table_definition_id;
        row_locks::acquire_row_lock(
            &mut tx,
            &row.source,
            row.source.schema_id,
            table,
            row_id,
            RowLockSpec {
                owner_module: MANUAL_OWNER.into(),
                owner_ref: LOCK_REF.into(),
                lock_level: RowLockLevel::Locked,
                locked_columns: Vec::new(),
                locked_by: actor_id,
                reason: reason.trim().to_string(),
            },
        )
        .await?;
        let event = audit_event(&row.source, table, row_id, AuditEventKind::ManualRecordLockAdded, actor_id, reason);
        finish(tx, &row, row_id, event, None, viewer).await
    })
    .await
}

pub(crate) async fn invoice_state(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    row_id: i64,
) -> Result<LockState, Status> {
    let state = row_state(tx, source, row_id).await?;
    if state.retired_at.is_some() {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-invoice-retired"));
    }
    Ok(state.lock_state)
}

/// Release only the manual lock. The shared lock release path advances
/// a pinned revision once when the last lock is released.
pub async fn remove_manual_lock(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
) -> Result<RecordLifecycleOutcome, Status> {
    unlock(db_pool, profile_name, table_name, row_id, expected_revision, actor_id, reason,
        None, "", true).await.map(|(outcome, _)| outcome)
}

/// Retires an active row and holds a manual lock until it is restored.
pub async fn retire_record(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<RecordLifecycleOutcome, Status> {
    retire(db_pool, profile_name, table_name, row_id, expected_revision, actor_id, reason, indexer_tx, None)
        .await.map(|changed| changed.outcome)
}

async fn retire(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    viewer: Option<Viewer<'_>>,
) -> Result<Changed, Status> {
    write_transaction::retry(|| async {
        let (mut tx, row) =
            open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
        let state = retirement_state(&mut tx, &row, row_id).await?;
        if state.retired_at.is_some() {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-lifecycle-already-retired"));
        }
        row_locks::acquire_row_lock_with_retirement(
            &mut tx,
            &row.source,
            row.target.schema_id,
            row.target.table_definition_id,
            row_id,
            RowLockSpec {
                owner_module: MANUAL_OWNER.into(),
                owner_ref: RETIRED_REF.into(),
                lock_level: RowLockLevel::Locked,
                locked_columns: Vec::new(),
                locked_by: actor_id,
                reason: reason.trim().to_string(),
            },
            RetirementChange::Retire {
                retired_by: actor_id,
            },
        )
        .await?;
        let event = audit_event(&row.source, row.target.table_definition_id, row_id, AuditEventKind::RecordRetired, actor_id, reason);
        finish(tx, &row, row_id, event, Some(indexer_tx), viewer).await
    })
    .await
}

/// Restores a retired row and releases its retirement lock.
pub async fn restore_record(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<RecordLifecycleOutcome, Status> {
    unlock(db_pool, profile_name, table_name, row_id, expected_revision, actor_id, reason,
        Some(indexer_tx), "", true).await.map(|(outcome, _)| outcome)
}

pub(crate) async fn unlock(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
    retirement: Option<&mpsc::Sender<IndexCommand>>,
    token: &str,
    apply: bool,
) -> Result<(RecordLifecycleOutcome, OwnerMovePreview), Status> {
    release(
        db_pool, profile_name, table_name, row_id, expected_revision, actor_id, reason, retirement, token, apply, None,
    ).await.map(|(changed, preview)| (changed.outcome, preview))
}

async fn release(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
    retirement: Option<&mpsc::Sender<IndexCommand>>,
    token: &str,
    apply: bool,
    viewer: Option<Viewer<'_>>,
) -> Result<(Changed, OwnerMovePreview), Status> {
    write_transaction::retry(|| async {
        let (mut tx, row) =
            open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
        let (reference, kind, change) = if retirement.is_some() {
            if retirement_state(&mut tx, &row, row_id).await?.retired_at.is_none() {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-lifecycle-not-retired"));
            }
            (RETIRED_REF, AuditEventKind::RecordRestored, Some(RetirementChange::Restore))
        } else {
            (LOCK_REF, AuditEventKind::ManualRecordLockRemoved, None)
        };
        let schema = row.target.schema_id;
        let table = row.target.table_definition_id;
        let mut released = row_locks::release_row_lock_changing(
            &mut tx, &row.source, schema, table, row_id, MANUAL_OWNER, reference, Vec::new(), change,
        ).await?;
        // A removed Sales binding leaves its document's lines with the manual lock.
        if reference == LOCK_REF && !row_locks::list_row_locks(&mut tx, schema, table, row_id).await?
            .iter().any(|lock| lock.owner_module == crate::modules::sales::ID)
        {
            released.extend(row_locks::release_lookups(&mut tx, schema, &[
                row_locks::LookupHold::Sales { table, document: row_id },
            ]).await?);
        }
        let preview = super::owner_move::review_unlock(
            &mut tx, released, actor_id, (reference, table, row_id, expected_revision, reason), apply, token,
        ).await?;
        let changed = if apply {
            let event = audit_event(&row.source, row.target.table_definition_id, row_id, kind, actor_id, reason);
            finish(tx, &row, row_id, event, retirement, viewer).await?
        } else {
            let outcome = row_state(&mut tx, &row.source, row_id).await?;
            tx.rollback().await.map_err(crate::error::internal)?;
            Changed { outcome, status: None }
        };
        Ok((changed, preview))
    }).await
}

async fn retirement_state(
    tx: &mut Transaction<'_, Postgres>,
    row: &OpenedRow,
    row_id: i64,
) -> Result<RecordLifecycleOutcome, Status> {
    let state = row_state(tx, &row.source, row_id).await?;
    row_locks::reject_sealed(
        &row_locks::list_row_locks(tx, row.target.schema_id, row.target.table_definition_id, row_id).await?,
    )?;
    Ok(state)
}

/// A parent's retirement changes indexed visibility even for children
/// with independent locks. Refresh those rows without changing their state.
async fn reindex_owned_rows(
    tx: &mut Transaction<'_, Postgres>, root: &ResolvedTable, row_id: i64,
) -> Result<(), Status> {
    let mut pending = row_locks::lock_owned_children(
        tx, root.schema_id, root.table_definition_id, &[row_id],
    ).await?;
    if pending.is_empty() { return Ok(()) }
    let profiles = if root.is_global {
        crate::catalog::repo::profiles::data_profile_names(&mut **tx).await.map_err(crate::error::internal)?
    } else {
        vec![root.schema_name.clone()]
    };
    let mut seen = std::collections::BTreeSet::from([root.table_definition_id]);
    while let Some((table, rows)) = pending.pop() {
        if !seen.insert(table) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let child = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
        for profile in &profiles {
            crate::search::enqueue_search_index_rows_for_profile(tx, profile, &child.relation, &rows)
                .await.map_err(crate::error::internal)?;
        }
        pending.extend(row_locks::lock_owned_children(tx, root.schema_id, table, &rows).await?);
    }
    Ok(())
}

/// Starts a serializable transaction holding the live row at the revision
/// the caller loaded.
async fn open_row(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
) -> Result<(Transaction<'static, Postgres>, OpenedRow), Status> {
    let mut tx = write_transaction::begin(db_pool).await?;
    let row = open_row_in_tx(&mut tx, profile_name, table_name, row_id, expected_revision).await?;
    let (schema, table) = (row.target.schema_id, row.target.table_definition_id);
    let locks = row_locks::list_row_locks(&mut tx, schema, table, row_id).await?;
    use crate::modules::einvoicing::{DeliveryHold, delivery_hold};
    for lock in locks.iter().filter(|lock| lock.held_for_delivery()) {
        match delivery_hold(&mut tx, lock).await? {
            DeliveryHold::Waiting => return Err(crate::i18n::status(Code::FailedPrecondition, "server-invoice-waiting")),
            DeliveryHold::Accepted => return Err(row_locks::sealed(&lock.reason)),
            DeliveryHold::Rejected => {}
        }
        row_locks::release_row_lock(
            &mut tx, &row.source, schema, table, row_id, &lock.owner_module, &lock.owner_ref, None,
        ).await?;
    }
    Ok((tx, row))
}

async fn open_row_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
) -> Result<OpenedRow, Status> {
    if expected_revision < 1 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-a5be743ab7ed",
        ));
    }
    require_data_scope(&mut **tx, profile_name).await?;
    let target = resolve_visible_table(&mut **tx, profile_name, table_name).await?;
    crate::catalog::repo::tables::lock_for_share(&mut **tx, target.table_definition_id)
        .await
        .map_err(crate::error::internal)?;
    let source =
        crate::catalog::shared::table_source::load(&mut **tx, target.table_definition_id).await?;
    if !source.has_retirement_columns() {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-lock-unsupported"));
    }
    let current: Option<(i64, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision, deleted FROM {} WHERE id = $1 AND {} FOR UPDATE",
        source.physical_relation(),
        source.scope_predicate()
    )))
    .bind(row_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let Some((revision, deleted)) = current else {
        return Err(crate::i18n::status(Code::NotFound, "server-43bf7c34cc60"));
    };
    if deleted {
        return Err(super::row_stale_status(
            "server-detail-fcc3736dc10b",
            &[("v0", row_id.to_string())],
        ));
    }
    if revision != expected_revision {
        return Err(super::row_stale_status(
            "server-detail-1cd51e15d842",
            &[
                ("v0", row_id.to_string()),
                ("v1", expected_revision.to_string()),
                ("v2", revision.to_string()),
            ],
        ));
    }
    let policy = load_table_lifecycle_policy(&mut **tx, target.table_definition_id).await?;
    row_locks::guard_stored_owners(
        tx, &source, target.table_definition_id, &policy, row_id,
    ).await?;
    Ok(OpenedRow { target, source })
}

pub(crate) async fn record_seal(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    table: i64,
    row_id: i64,
) -> Result<(), Status> {
    let event = audit_event(source, table, row_id, AuditEventKind::RecordSealed, None, "");
    record_change(tx, source, row_id, event).await.map(|_| ())
}

fn audit_event(
    source: &TableSource,
    table: i64,
    row_id: i64,
    event_kind: AuditEventKind,
    actor_id: Option<Uuid>,
    reason: &str,
) -> AuditEventSpec {
    AuditEventSpec {
        schema_id: source.schema_id,
        table_definition_id: Some(table),
        row_id: Some(row_id),
        event_kind,
        actor_id,
        record_revision: None,
        version_number: None,
        reason: reason.trim().to_owned(),
        details: serde_json::json!({}),
    }
}

async fn record_change(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    row_id: i64,
    mut event: AuditEventSpec,
) -> Result<RecordLifecycleOutcome, Status> {
    let outcome = row_state(tx, source, row_id).await?;
    event.record_revision = Some(outcome.record_revision);
    if let Some(details) = event.details.as_object_mut() {
        details.insert(
            RESULTING_LOCK_STATE.to_owned(),
            outcome.lock_state.as_str().into(),
        );
    }
    record_audit_event(tx, event).await?;
    Ok(outcome)
}

async fn finish(
    mut tx: Transaction<'static, Postgres>,
    row: &OpenedRow,
    row_id: i64,
    event: AuditEventSpec,
    reindex: Option<&mpsc::Sender<IndexCommand>>,
    viewer: Option<Viewer<'_>>,
) -> Result<Changed, Status> {
    let actor = event.actor_id;
    let outcome = record_change(&mut tx, &row.source, row_id, event).await?;
    // Retirement changes which rows are visible in search.
    if reindex.is_some() && row.source.storage.is_none() {
        reindex_owned_rows(&mut tx, &row.target, row_id).await?;
    }
    let status = match viewer {
        Some(viewer) => {
            // What followed from the change can advance the record as well.
            super::live_results::settle(&mut tx, actor).await?;
            Some(record_status::read_status(&mut tx, viewer, row.target.table_definition_id, row_id).await?)
        }
        None => None,
    };
    write_transaction::commit(tx, actor).await?;
    if let Some(indexer_tx) = reindex
        && row.source.storage.is_none()
    {
        notify_indexer(
            indexer_tx,
            IndexCommand::AddOrUpdate(IndexCommandData {
                profile_name: row.target.schema_name.clone(),
                table_name: row.target.table_name.clone(),
                row_id,
            }),
        );
    }
    Ok(Changed { outcome, status })
}

async fn row_state(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    row_id: i64,
) -> Result<RecordLifecycleOutcome, Status> {
    let (record_revision, state, retired_at): (i64, String, Option<jiff_sqlx::Timestamp>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision, freeze_state, retired_at FROM {} WHERE id = $1 AND {}",
        source.physical_relation(),
        source.scope_predicate()
    )))
    .bind(row_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(RecordLifecycleOutcome {
        record_revision,
        lock_state: LockState::parse(&state)?,
        retired_at: retired_at.map(|value| value.to_jiff()),
    })
}

/// A final option is reserved to the operation which actually issues the document.
/// The permission exists only while polling that one posting in its transaction.
#[derive(PartialEq, Eq)]
pub(crate) struct FinalPosting {
    pub root: (i64, i64),
    pub writer: (i64, i64),
    pub column: i64,
    pub value: String,
}

tokio::task_local! {
    pub(crate) static FINAL_POSTING: FinalPosting;
    pub(crate) static ACCEPTED_POSTINGS: Vec<FinalPosting>;
}

pub(crate) async fn seal_after_posting(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    row: i64,
    owner: &str,
    reference: String,
    actor: Uuid,
) -> Result<(), Status> {
    let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
    row_locks::acquire_row_lock(tx, &source, source.schema_id, table, row, RowLockSpec {
        owner_module: owner.to_owned(),
        owner_ref: reference,
        lock_level: RowLockLevel::Sealed,
        locked_columns: Vec::new(),
        locked_by: (!actor.is_nil()).then_some(actor),
        reason: crate::i18n::text("server-record-closed"),
    }).await?;
    record_seal(tx, &source, table, row).await
}

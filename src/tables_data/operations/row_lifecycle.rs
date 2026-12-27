//! Manual lock, unlock and retirement actions. Unlock and restore
//! release only their own lock, leaving independent locks intact.

use crate::tables_data::audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event};
use common::proto::kompress::tables_data::OwnerMovePreview;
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
    self, FreezeState, RetirementChange, RowLockLevel, RowLockSpec,
};
use crate::tables_data::write_transaction;

const MANUAL_OWNER: &str = "manual";
const FREEZE_REF: &str = "freeze";
const RETIRED_REF: &str = "retired";

/// The row after a lifecycle change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowLifecycleOutcome {
    pub row_revision: i64,
    pub freeze_state: FreezeState,
    pub retired_at: Option<jiff::Timestamp>,
}

struct OpenedRow {
    target: ResolvedTable,
    source: TableSource,
}

/// Freezes the row. Only enum ledger postings can still change its values.
pub async fn freeze_row(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
) -> Result<RowLifecycleOutcome, Status> {
    write_transaction::retry(|| async {
        let (mut tx, row) =
            open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
        let outcome = freeze_row_in_tx(
            &mut tx, &row.source, row.target.table_definition_id, row_id, actor_id, reason,
        ).await?;
        write_transaction::commit(tx, actor_id).await?;
        Ok(outcome)
    })
    .await
}

/// Apply the same source guards as freezing, without creating a manual lock.
pub(crate) async fn preview_for_check(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table: &str,
    row_id: i64,
) -> Result<FreezeState, Status> {
    let row = open_row_in_tx(tx, profile, table, row_id, None).await?;
    invoice_state(tx, &row.source, row_id).await
}

/// Return the previous state so a failed check can report it after rollback.
pub(crate) async fn freeze_for_check(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table: &str,
    row_id: i64,
    actor: Option<Uuid>,
) -> Result<FreezeState, Status> {
    let row = open_row_in_tx(tx, profile, table, row_id, None).await?;
    let state = invoice_state(tx, &row.source, row_id).await?;
    if state == FreezeState::Open {
        freeze_row_in_tx(tx, &row.source, row.target.table_definition_id, row_id, actor, "").await?;
    }
    Ok(state)
}

pub(crate) async fn invoice_state(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    row_id: i64,
) -> Result<FreezeState, Status> {
    let state = row_state(tx, source, row_id).await?;
    if state.retired_at.is_some() {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-invoice-retired"));
    }
    Ok(state.freeze_state)
}

pub(crate) async fn ensure_manual_lock(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    table: i64,
    row_id: i64,
) -> Result<(), Status> {
    let locks = row_locks::list_row_locks(tx, source.schema_id, table, row_id).await?;
    if !locks.iter().any(|lock| lock.owner_module == MANUAL_OWNER && lock.owner_ref == FREEZE_REF) {
        freeze_row_in_tx(tx, source, table, row_id, None, "").await?;
    }
    Ok(())
}

async fn freeze_row_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    table: i64,
    row_id: i64,
    actor_id: Option<Uuid>,
    reason: &str,
) -> Result<RowLifecycleOutcome, Status> {
    row_locks::acquire_row_lock(
        tx,
        source,
        source.schema_id,
        table,
        row_id,
        RowLockSpec {
            owner_module: MANUAL_OWNER.into(),
            owner_ref: FREEZE_REF.into(),
            lock_level: RowLockLevel::Frozen,
            locked_columns: Vec::new(),
            locked_by: actor_id,
            reason: reason.trim().to_string(),
        },
    )
    .await?;
    let event = audit_event(source, table, row_id, RowAuditEventKind::RowFrozen, actor_id, reason);
    record_change(tx, source, row_id, event).await
}

/// Release only the manual lock. The shared lock release path advances
/// a pinned version once when the last lock is released.
pub async fn unfreeze_row(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
) -> Result<RowLifecycleOutcome, Status> {
    unlock(db_pool, profile_name, table_name, row_id, expected_revision, actor_id, reason,
        None, "", true).await.map(|(outcome, _)| outcome)
}

/// Retires an active row and holds a manual lock until it is restored.
pub async fn retire_row(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<RowLifecycleOutcome, Status> {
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
                lock_level: RowLockLevel::Frozen,
                locked_columns: Vec::new(),
                locked_by: actor_id,
                reason: reason.trim().to_string(),
            },
            RetirementChange::Retire {
                retired_by: actor_id,
            },
        )
        .await?;
        let event = audit_event(&row.source, row.target.table_definition_id, row_id, RowAuditEventKind::RowRetired, actor_id, reason);
        finish_retirement(tx, &row, row_id, indexer_tx, event).await
    })
    .await
}

/// Restores a retired row and releases its retirement lock.
pub async fn unretire_row(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<RowLifecycleOutcome, Status> {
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
) -> Result<(RowLifecycleOutcome, OwnerMovePreview), Status> {
    write_transaction::retry(|| async {
        let (mut tx, row) =
            open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
        let (reference, kind, change) = if retirement.is_some() {
            if retirement_state(&mut tx, &row, row_id).await?.retired_at.is_none() {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-lifecycle-not-retired"));
            }
            (RETIRED_REF, RowAuditEventKind::RowUnretired, Some(RetirementChange::Restore))
        } else {
            (FREEZE_REF, RowAuditEventKind::RowUnfrozen, None)
        };
        let schema = row.target.schema_id;
        let table = row.target.table_definition_id;
        let mut released = row_locks::release_row_lock_changing(
            &mut tx, &row.source, schema, table, row_id, MANUAL_OWNER, reference, Vec::new(), change,
        ).await?;
        // A removed Sales binding leaves its document's lines with the manual lock.
        if reference == FREEZE_REF && !row_locks::list_row_locks(&mut tx, schema, table, row_id).await?
            .iter().any(|lock| lock.owner_module == crate::modules::sales::ID)
        {
            released.extend(row_locks::release_lookups(&mut tx, schema, &[
                row_locks::LookupHold::Sales { table, document: row_id },
            ]).await?);
        }
        let preview = super::owner_move::review_unlock(
            &mut tx, released, actor_id, (reference, table, row_id, expected_revision, reason), apply, token,
        ).await?;
        let outcome = if apply {
            let event = audit_event(&row.source, row.target.table_definition_id, row_id, kind, actor_id, reason);
            finish(tx, &row, row_id, event, retirement).await?
        } else {
            let outcome = row_state(&mut tx, &row.source, row_id).await?;
            tx.rollback().await.map_err(crate::error::internal)?;
            outcome
        };
        Ok((outcome, preview))
    }).await
}

async fn retirement_state(
    tx: &mut Transaction<'_, Postgres>,
    row: &OpenedRow,
    row_id: i64,
) -> Result<RowLifecycleOutcome, Status> {
    let state = row_state(tx, &row.source, row_id).await?;
    if state.freeze_state == FreezeState::Sealed {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-lifecycle-retire-sealed"));
    }
    Ok(state)
}

async fn finish_retirement(
    tx: Transaction<'static, Postgres>,
    row: &OpenedRow,
    row_id: i64,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    event: RowAuditEventSpec,
) -> Result<RowLifecycleOutcome, Status> {
    finish(tx, row, row_id, event, Some(indexer_tx)).await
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
    let row = open_row_in_tx(&mut tx, profile_name, table_name, row_id, Some(expected_revision)).await?;
    let (schema, table) = (row.target.schema_id, row.target.table_definition_id);
    let locks = row_locks::list_row_locks(&mut tx, schema, table, row_id).await?;
    use crate::modules::einvoicing::{DeliveryHold, delivery_hold};
    for lock in locks.iter().filter(|lock| lock.held_for_delivery()) {
        match delivery_hold(&mut tx, lock).await? {
            DeliveryHold::Waiting => return Err(crate::i18n::status(Code::FailedPrecondition, "server-invoice-waiting")),
            DeliveryHold::Accepted => return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-lock-sealed-permanent")),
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
    expected_revision: Option<i64>,
) -> Result<OpenedRow, Status> {
    if expected_revision.is_some_and(|revision| revision < 1) {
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
    if let Some(expected_revision) = expected_revision && revision != expected_revision {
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
    let event = audit_event(source, table, row_id, RowAuditEventKind::RowSealed, None, "");
    record_change(tx, source, row_id, event).await.map(|_| ())
}

fn audit_event(
    source: &TableSource,
    table: i64,
    row_id: i64,
    event_kind: RowAuditEventKind,
    actor_id: Option<Uuid>,
    reason: &str,
) -> RowAuditEventSpec {
    RowAuditEventSpec {
        schema_id: source.schema_id,
        table_definition_id: Some(table),
        row_id: Some(row_id),
        event_kind,
        actor_id,
        row_revision: None,
        version_number: None,
        reason: reason.trim().to_owned(),
        details: serde_json::json!({}),
    }
}

async fn record_change(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    row_id: i64,
    mut event: RowAuditEventSpec,
) -> Result<RowLifecycleOutcome, Status> {
    let outcome = row_state(tx, source, row_id).await?;
    event.row_revision = Some(outcome.row_revision);
    if let Some(details) = event.details.as_object_mut() {
        details.insert(
            "resulting_freeze_state".to_owned(),
            outcome.freeze_state.as_str().into(),
        );
    }
    record_row_audit_event(tx, event).await?;
    Ok(outcome)
}

async fn finish(
    mut tx: Transaction<'static, Postgres>,
    row: &OpenedRow,
    row_id: i64,
    event: RowAuditEventSpec,
    reindex: Option<&mpsc::Sender<IndexCommand>>,
) -> Result<RowLifecycleOutcome, Status> {
    let actor = event.actor_id;
    let outcome = record_change(&mut tx, &row.source, row_id, event).await?;
    // Retirement changes which rows are visible in search.
    if reindex.is_some() && row.source.storage.is_none() {
        reindex_owned_rows(&mut tx, &row.target, row_id).await?;
    }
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
    Ok(outcome)
}

async fn row_state(
    tx: &mut Transaction<'_, Postgres>,
    source: &TableSource,
    row_id: i64,
) -> Result<RowLifecycleOutcome, Status> {
    let (row_revision, state, retired_at): (i64, String, Option<jiff_sqlx::Timestamp>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision, freeze_state, retired_at FROM {} WHERE id = $1 AND {}",
        source.physical_relation(),
        source.scope_predicate()
    )))
    .bind(row_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(RowLifecycleOutcome {
        row_revision,
        freeze_state: FreezeState::parse(&state)?,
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

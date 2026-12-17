//! Freezing, sealing and retiring rows by hand, as their table's
//! lifecycle policy allows. The row's lock is held by the `manual` owner, so
//! module locks on the same row are left alone.

use crate::tables_data::audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event};
use sqlx::{PgPool, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::catalog::shared::table_resolution::{
    ResolvedTable, require_data_scope, resolve_visible_table,
};
use crate::catalog::shared::table_source::TableSource;
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use crate::table_definition::lifecycle_policy::{
    FreezeMode, RetirementPolicy, TableLifecyclePolicy, UnfreezePolicy,
    load_table_lifecycle_policy,
};
use crate::tables_data::row_locks::{
    self, FreezeState, RetirementChange, RowLockLevel, RowLockSpec,
};

const MANUAL_OWNER: &str = "manual";
const FREEZE_REF: &str = "freeze";
const SEAL_REF: &str = "seal";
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
    policy: TableLifecyclePolicy,
}

/// Freezes the row for all writers, including ledger postings.
pub async fn freeze_row(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
) -> Result<RowLifecycleOutcome, Status> {
    let (mut tx, row) =
        open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
    if row.policy.freeze_mode == FreezeMode::None {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-lifecycle-freeze-disabled",
        ));
    }
    row_locks::acquire_row_lock(
        &mut tx,
        &row.source,
        row.target.schema_id,
        row.target.table_definition_id,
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
    let event = audit_event(&row, row_id, RowAuditEventKind::RowFrozen, actor_id, reason);
    finish(tx, &row, row_id, event, None).await
}

/// Releases the manual freeze. The row reopens only when no other frozen or
/// sealed lock remains. An audited table needs a reason and saves the frozen
/// state as a version as the row reopens, so the amendment goes into the
/// next version.
#[allow(clippy::too_many_arguments)]
pub async fn unfreeze_row(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<RowLifecycleOutcome, Status> {
    let (mut tx, row) =
        open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
    match row.policy.unfreeze_policy {
        UnfreezePolicy::Forbidden => {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-lifecycle-unfreeze-forbidden",
            ));
        }
        UnfreezePolicy::AuditedWithReason if reason.trim().is_empty() => {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-lifecycle-unfreeze-reason",
            ));
        }
        UnfreezePolicy::AuditedWithReason | UnfreezePolicy::Allowed => {}
    }
    // Releasing the last lock advances an existing consumer pin. Reuse that
    // exact frozen version for the audit instead of saving it a second time.
    let audited = row.policy.unfreeze_policy == UnfreezePolicy::AuditedWithReason;
    let pinned = if audited {
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT live.version FROM {} live WHERE live.id = $1 AND {}
             AND EXISTS (SELECT 1 FROM table_row_versions saved
                         WHERE saved.table_definition_id = $2 AND saved.source_row_id = live.id
                           AND saved.version_number = live.version)",
            row.source.physical_relation(), row.source.scope_predicate(),
        )))
        .bind(row_id)
        .bind(row.target.table_definition_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::error::internal)?
    } else {
        None
    };
    row_locks::release_row_lock(
        &mut tx,
        &row.source,
        row.target.schema_id,
        row.target.table_definition_id,
        row_id,
        MANUAL_OWNER,
        FREEZE_REF,
    )
    .await?;
    // A row another lock keeps frozen cannot advance its version, and still
    // shows the frozen state anyway.
    let mut saved_version = None;
    if audited
        && row_state(&mut tx, &row.source, row_id).await?.freeze_state == FreezeState::Open
    {
        let version = match pinned {
            Some(version) => version,
            None => super::row_versioning::save_row_version_in_tx(
                &mut tx,
                &row.target,
                &row.source,
                row_id,
                actor_id.unwrap_or_else(Uuid::nil),
            ).await?.saved_version,
        };
        tracing::info!(
            profile = %row.target.schema_name,
            table = %row.target.table_name,
            row_id,
            actor = ?actor_id,
            saved_version = version,
            reason = %reason.trim(),
            "Row unfrozen for amendment"
        );
        saved_version = Some(version);
    }
    let mut event = audit_event(&row, row_id, RowAuditEventKind::RowUnfrozen, actor_id, reason);
    if let Some(saved_version) = saved_version {
        event.details = serde_json::json!({ "saved_version": saved_version });
    }
    finish(
        tx,
        &row,
        row_id,
        event,
        saved_version.is_some().then_some(indexer_tx),
    )
    .await
}

/// Seals the row permanently.
pub async fn seal_row(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
    actor_id: Option<Uuid>,
    reason: &str,
) -> Result<RowLifecycleOutcome, Status> {
    let (mut tx, row) =
        open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
    row_locks::acquire_row_lock(
        &mut tx,
        &row.source,
        row.target.schema_id,
        row.target.table_definition_id,
        row_id,
        RowLockSpec {
            owner_module: MANUAL_OWNER.into(),
            owner_ref: SEAL_REF.into(),
            lock_level: RowLockLevel::Sealed,
            locked_columns: Vec::new(),
            locked_by: actor_id,
            reason: reason.trim().to_string(),
        },
    )
    .await?;
    let event = audit_event(&row, row_id, RowAuditEventKind::RowSealed, actor_id, reason);
    finish(tx, &row, row_id, event, None).await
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
    let (mut tx, row) =
        open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
    let state = retirement_state(&mut tx, &row, row_id).await?;
    if state.retired_at.is_some() {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-lifecycle-already-retired"));
    }
    if row.policy.retirement == RetirementPolicy::Disabled {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-lifecycle-retire-disabled"));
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
    let event = audit_event(&row, row_id, RowAuditEventKind::RowRetired, actor_id, reason);
    finish_retirement(tx, &row, row_id, indexer_tx, event).await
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
    let (mut tx, row) =
        open_row(db_pool, profile_name, table_name, row_id, expected_revision).await?;
    let state = retirement_state(&mut tx, &row, row_id).await?;
    if state.retired_at.is_none() {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-lifecycle-not-retired"));
    }
    row_locks::release_row_lock_with_retirement(
        &mut tx,
        &row.source,
        row.target.schema_id,
        row.target.table_definition_id,
        row_id,
        MANUAL_OWNER,
        RETIRED_REF,
        RetirementChange::Restore,
    )
    .await?;
    let event = audit_event(&row, row_id, RowAuditEventKind::RowUnretired, actor_id, reason);
    let outcome = finish_retirement(tx, &row, row_id, indexer_tx, event).await?;
    tracing::info!(
        profile = %row.target.schema_name,
        table = %row.target.table_name,
        row_id,
        actor = ?actor_id,
        reason = %reason.trim(),
        "Row restored from retirement"
    );
    Ok(outcome)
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

/// Starts a serializable transaction holding the live row at the revision
/// the caller loaded.
async fn open_row(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    row_id: i64,
    expected_revision: i64,
) -> Result<(Transaction<'static, Postgres>, OpenedRow), Status> {
    if expected_revision < 1 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-a5be743ab7ed",
        ));
    }
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    require_data_scope(&mut *tx, profile_name).await?;
    let target = resolve_visible_table(&mut *tx, profile_name, table_name).await?;
    crate::catalog::repo::tables::lock_for_share(&mut *tx, target.table_definition_id)
        .await
        .map_err(crate::error::internal)?;
    let source =
        crate::catalog::shared::table_source::load(&mut *tx, target.table_definition_id).await?;
    if !source.has_retirement_columns() {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-lock-unsupported"));
    }
    let current: Option<(i64, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision, deleted FROM {} WHERE id = $1 AND {} FOR UPDATE",
        source.physical_relation(),
        source.scope_predicate()
    )))
    .bind(row_id)
    .fetch_optional(&mut *tx)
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
    let policy = load_table_lifecycle_policy(&mut *tx, target.table_definition_id).await?;
    row_locks::guard_stored_owners(
        &mut tx, &source, target.table_definition_id, &policy, row_id,
    ).await?;
    Ok((
        tx,
        OpenedRow {
            target,
            source,
            policy,
        },
    ))
}

fn audit_event(
    row: &OpenedRow,
    row_id: i64,
    event_kind: RowAuditEventKind,
    actor_id: Option<Uuid>,
    reason: &str,
) -> RowAuditEventSpec {
    RowAuditEventSpec {
        schema_id: row.target.schema_id,
        table_definition_id: Some(row.target.table_definition_id),
        row_id: Some(row_id),
        event_kind,
        actor_id,
        row_revision: None,
        version_number: None,
        reason: reason.trim().to_owned(),
        details: serde_json::json!({}),
    }
}

async fn finish(
    mut tx: Transaction<'static, Postgres>,
    row: &OpenedRow,
    row_id: i64,
    mut event: RowAuditEventSpec,
    reindex: Option<&mpsc::Sender<IndexCommand>>,
) -> Result<RowLifecycleOutcome, Status> {
    let outcome = row_state(&mut tx, &row.source, row_id).await?;
    event.row_revision = Some(outcome.row_revision);
    if let Some(details) = event.details.as_object_mut() {
        details.insert(
            "resulting_freeze_state".to_owned(),
            outcome.freeze_state.as_str().into(),
        );
    }
    record_row_audit_event(&mut tx, event).await?;
    // Retiring/restoring and audited unfreeze (which saves a version) change
    // what search indexes.
    if reindex.is_some() && row.source.storage.is_none() {
        enqueue_search_index_job(
            &mut tx,
            &row.target.schema_name,
            &row.target.table_name,
            row_id,
            SearchIndexOperation::Upsert,
        )
        .await
        .map_err(crate::error::internal)?;
    }
    tx.commit().await.map_err(crate::error::internal)?;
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

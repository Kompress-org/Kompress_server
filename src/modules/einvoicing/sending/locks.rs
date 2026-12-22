//! Issuing uses Lock, so the operator can still Unlock. Dispatch holds a
//! separate lock until the provider's answer is known, including across a
//! crash or an exact retry with the same idempotency key.

use common::proto::kompress::document_data::{DocumentRevisionRequest, SourceRecord};
use sqlx::{Acquire, Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::{DeliveryStatus, Progress, Protocol};
use crate::catalog::shared::table_source::{self, TableSource};
use crate::documents;
use crate::modules::einvoicing::{ID, InvoiceIssue};
use crate::tables_data::audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event};
use crate::tables_data::operations::row_lifecycle::manual_lock;
use crate::tables_data::row_locks::{self, RowLockLevel, RowLockSpec};

type Tx<'a, 'b> = &'a mut Transaction<'b, Postgres>;

impl InvoiceIssue {
    /// The reviewed rows are already locked for this transaction. Only the
    /// invoice owns its lines; ordinary links to ERP records stay editable.
    pub(crate) async fn lock_source(
        &self,
        tx: Tx<'_, '_>,
        root: &SourceRecord,
        source: &TableSource,
        actor: Uuid,
    ) -> Result<(), Status> {
        let locks = row_locks::list_row_locks(tx, source.schema_id, root.table_def_id, root.record_id).await?;
        if locks.iter().any(|lock| lock.owner_module == ID)
            || sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM einvoicing_deliveries
                                WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3 AND confirmed_at IS NOT NULL)",
            )
            .bind(source.schema_id).bind(root.table_def_id).bind(root.record_id)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?
        {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-invoice-delivery-lock"));
        }
        let spec = manual_lock(Some(actor), &crate::i18n::text("server-invoice-issued-lock"));
        if !locks.iter().any(|lock| lock.lock_level == RowLockLevel::Sealed
            || (lock.owner_module == spec.owner_module && lock.owner_ref == spec.owner_ref))
        {
            acquire(tx, source, root.table_def_id, root.record_id, spec).await?;
        }
        Ok(())
    }
}

async fn acquire(
    tx: Tx<'_, '_>,
    source: &TableSource,
    table: i64,
    record: i64,
    spec: RowLockSpec,
) -> Result<(), Status> {
    let lock = row_locks::acquire_row_lock(tx, source, source.schema_id, table, record, spec).await?;
    let event_kind = match lock.lock_level {
        RowLockLevel::Frozen => RowAuditEventKind::RowFrozen,
        RowLockLevel::Sealed => RowAuditEventKind::RowSealed,
        RowLockLevel::Columns => unreachable!(),
    };
    record_row_audit_event(tx, RowAuditEventSpec {
        schema_id: source.schema_id,
        table_definition_id: Some(table),
        row_id: Some(record),
        event_kind,
        actor_id: lock.locked_by,
        row_revision: None,
        version_number: None,
        reason: lock.reason,
        details: serde_json::json!({ "owner_module": lock.owner_module, "owner_ref": lock.owner_ref }),
    }).await?;
    Ok(())
}

/// Called in the same transaction as the reservation, with the run locked.
/// A writer may have taken the invoice first and be waiting for this run.
pub(in crate::modules::einvoicing) async fn reserve(
    tx: Tx<'_, '_>,
    revision: &DocumentRevisionRequest,
    key: Uuid,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let (issued, xml) = documents::invoice_revision_on(tx, revision).await.map_err(documents::status)?;
    let root = issued.source_records.first().ok_or_else(|| crate::error::internal("missing invoice source"))?;
    if xml.is_none() || issued.history.iter().any(|entry| entry.last_revision > issued.version_number) {
        return Err(crate::i18n::status(Code::Aborted, "server-invoice-provider-changed"));
    }
    let table = root.table_def_id;
    let record = root.record_id;
    let source = table_source::load(&mut **tx, table).await?;
    let locked = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 AND NOT deleted AND {} FOR UPDATE NOWAIT",
        source.physical_relation(), source.scope_predicate(),
    )))
    .bind(record)
    .fetch_optional(&mut **tx)
    .await;
    match locked {
        Err(error) if error.as_database_error().and_then(|e| e.code()).as_deref() == Some("55P03") => {
            return Err(crate::i18n::status(Code::Aborted, "server-invoice-provider-changed"));
        }
        result => { result.map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(Code::FailedPrecondition, "server-row-lock-row-missing"))?; }
    }
    acquire(tx, &source, table, record, RowLockSpec {
        owner_module: ID.into(),
        owner_ref: key.to_string(),
        lock_level: RowLockLevel::Frozen,
        locked_columns: Vec::new(),
        locked_by: actor,
        reason: crate::i18n::text("server-invoice-dispatch-lock"),
    }).await?;
    require_issued_data(tx, &issued).await
}

async fn require_issued_data(tx: Tx<'_, '_>, issued: &documents::DocumentDataSnapshotRow) -> Result<(), Status> {
    if let Some(problem) = documents::autogenerate::source_problem(tx, issued).await.map_err(documents::status)? {
        return Err(problem);
    }
    Ok(())
}

#[derive(sqlx::FromRow)]
struct Dispatch {
    source_table_id: i64,
    record_id: i64,
    profile_name: String,
    document_run_id: i64,
    document_revision: i32,
    status: String,
    protocol: String,
    progress: Option<Progress>,
    has_provider_id: bool,
    idempotency_key: Uuid,
    sent_by: Option<Uuid>,
    frozen: bool,
}

/// The caller holds the delivery row. Confirmation, sealing and making the
/// archive due commit together. A late SENT can contradict a prior release.
pub(in crate::modules::einvoicing) async fn resolve(tx: Tx<'_, '_>, delivery: i64) -> Result<(), Status> {
    let dispatch = sqlx::query_as::<_, Dispatch>(
        "SELECT d.source_table_id, d.record_id, s.name AS profile_name, d.document_run_id, d.document_revision,
                d.status, d.route->>'protocol' AS protocol, d.progress, d.idempotency_key, d.sent_by,
                held.owner_ref IS NOT NULL AS frozen,
                d.provider_document_id <> '' AS has_provider_id
         FROM einvoicing_deliveries d
         JOIN schemas s ON s.id = d.schema_id
         LEFT JOIN table_row_locks held ON held.schema_id = d.schema_id AND held.table_definition_id = d.source_table_id
           AND held.row_id = d.record_id AND held.owner_module = $2 AND held.owner_ref = d.idempotency_key::TEXT
           AND held.lock_level = 'frozen'
         WHERE d.id = $1 AND NOT d.retried AND d.confirmed_at IS NULL",
    )
    .bind(delivery).bind(ID)
    .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some(d) = dispatch else { return Ok(()) };
    let status = DeliveryStatus::parse(&d.status)?;
    let ipostar = Protocol::parse(&d.protocol)? == Protocol::Ipostar;
    // Report::save persists Summary::progress in the same transaction.
    let confirmed = status == DeliveryStatus::Accepted && (!ipostar || d.progress == Some(Progress::Sent));
    let poll = ipostar && d.has_provider_id && matches!(status, DeliveryStatus::Accepted | DeliveryStatus::Unconfirmed)
        && matches!(d.progress, None | Some(Progress::Open));
    sqlx::query(
        "UPDATE einvoicing_deliveries
         SET confirmed_at = CASE WHEN $2 THEN clock_timestamp() END,
             next_attempt_at = CASE WHEN $2 THEN clock_timestamp()
                                    WHEN $3 THEN COALESCE(next_attempt_at, clock_timestamp() + INTERVAL '15 seconds') END,
             attempts = CASE WHEN $2 THEN 0 ELSE attempts END
         WHERE id = $1 AND confirmed_at IS NULL",
    )
    .bind(delivery).bind(confirmed).bind(poll)
    .execute(&mut **tx).await.map_err(crate::error::internal)?;
    if confirmed {
        // A released row may have changed or disappeared. Roll back only the
        // attempted seal, never the provider evidence or its archive request.
        for attempt in 1.. {
            let mut seal = tx.begin().await.map_err(crate::error::internal)?;
            let Err(error) = d.seal(&mut seal).await else {
                seal.commit().await.map_err(crate::error::database)?;
                break;
            };
            seal.rollback().await.map_err(crate::error::database)?;
            // A deadlock says nothing about the row. The seal must not be lost to it.
            if error.code() != Code::Aborted || attempt == 3 {
                tracing::warn!(delivery, code = ?error.code(), "Confirmed issue could not seal its source");
                break;
            }
        }
    } else if status == DeliveryStatus::Rejected && d.frozen {
        let source = table_source::load(&mut **tx, d.source_table_id).await?;
        row_locks::release_row_lock(tx, &source, source.schema_id, d.source_table_id, d.record_id, ID,
            &d.idempotency_key.to_string()).await?;
        crate::tables_data::operations::reconnect_issued(tx, &source, d.source_table_id, d.record_id, d.sent_by).await?;
        crate::tables_data::operations::after_refresh(tx, &source, d.source_table_id, d.record_id, d.sent_by).await?;
    }
    Ok(())
}

impl Dispatch {
    async fn seal(&self, tx: Tx<'_, '_>) -> Result<(), Status> {
        let source = table_source::load(&mut **tx, self.source_table_id).await?;
        // Acquiring the row first keeps the edition check stable against
        // writers and Issue, and captures any live lookups as Send does.
        acquire(tx, &source, self.source_table_id, self.record_id, RowLockSpec {
            owner_module: ID.into(),
            owner_ref: self.idempotency_key.to_string(),
            lock_level: RowLockLevel::Sealed,
            locked_columns: Vec::new(),
            locked_by: self.sent_by,
            reason: crate::i18n::text("server-invoice-sent-lock"),
        }).await?;
        // Send verified the issued input when it took this lock. Linked
        // records may have changed during delivery.
        if self.frozen {
            return Ok(());
        }
        let revision = DocumentRevisionRequest {
            profile_name: self.profile_name.clone(),
            document_id: self.document_run_id,
            expected_version_number: self.document_revision,
        };
        let (issued, xml) = documents::invoice_revision_on(tx, &revision).await.map_err(documents::status)?;
        if xml.is_none() || issued.history.iter().any(|entry| entry.finalized && entry.last_revision > issued.version_number) {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-invoice-newer-issue"));
        }
        require_issued_data(tx, &issued).await
    }
}

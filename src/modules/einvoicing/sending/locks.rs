//! Issuing uses Lock, so the operator can still Unlock. Dispatch holds a
//! separate lock until the provider's answer is known, including across a
//! crash or an exact retry with the same idempotency key.

use common::proto::kompress::document_data::{DocumentRevisionRequest, SourceRecord};
use sqlx::{Postgres, Transaction};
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
        if locks.iter().any(|lock| lock.owner_module == ID) {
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
    documents::autogenerate::require_issued_data(tx, &issued).await.map_err(documents::status)
}

/// The delivery row is locked by the status update. An older report must
/// never release a new reservation or seal an invoice edited after rejection.
pub(in crate::modules::einvoicing) async fn resolve(tx: Tx<'_, '_>, delivery: i64) -> Result<(), Status> {
    let row = sqlx::query_as::<_, (i64, i64, String, String, Option<Progress>, String, Option<Uuid>)>(
        "SELECT d.source_table_id, d.record_id, d.status, d.route->>'protocol', d.progress, held.owner_ref, held.locked_by
         FROM einvoicing_deliveries d
         JOIN table_row_locks held ON held.schema_id = d.schema_id AND held.table_definition_id = d.source_table_id
           AND held.row_id = d.record_id AND held.owner_module = $2 AND held.owner_ref = d.idempotency_key::TEXT
         WHERE d.id = $1 AND d.document_run_id IS NOT NULL AND NOT d.retried AND held.lock_level = 'frozen'",
    )
    .bind(delivery).bind(ID)
    .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some((table, record, status, protocol, progress, key, actor)) = row else { return Ok(()) };
    let source = table_source::load(&mut **tx, table).await?;
    match DeliveryStatus::parse(&status)? {
        DeliveryStatus::Accepted if Protocol::parse(&protocol)? != Protocol::Ipostar
            || progress == Some(Progress::Sent) =>
        {
            acquire(tx, &source, table, record, RowLockSpec {
                owner_module: ID.into(),
                owner_ref: key,
                lock_level: RowLockLevel::Sealed,
                locked_columns: Vec::new(),
                locked_by: actor,
                reason: crate::i18n::text("server-invoice-sent-lock"),
            }).await?;
        }
        DeliveryStatus::Rejected => {
            row_locks::release_row_lock(tx, &source, source.schema_id, table, record, ID, &key).await?;
        }
        _ => return Ok(()),
    }
    crate::modules::vat::settle(tx, actor).await
}

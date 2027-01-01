//! Deliveries an earlier server left behind, written straight into the tables
//! with their locks. Nothing here checks an invoice or reaches a provider.

use uuid::Uuid;

use crate::db::DatabaseContext;
use crate::modules::einvoicing::{ID, protocol::Protocol, service, storage, ubl::Node};
use crate::modules::xml;
use crate::tables_data::row_locks::{self, RowLockLevel, RowLockSpec};
use crate::tables_data::write_transaction;

pub(crate) use crate::modules::einvoicing::storage::DeliveryStatus;

pub(crate) struct Seeded {
    pub id: i64,
    pub key: Uuid,
}

/// The record handed over, with no answer saved yet.
pub(crate) async fn seed(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
    record: i64,
    sandbox: bool,
) -> Seeded {
    let mut tx = write_transaction::begin(db).await.unwrap();
    let schema = service::require_enabled(&mut tx, profile).await.unwrap();
    let channel = storage::load_channel(&mut tx, schema, channel).await.unwrap();
    let (_, base) = xml::service::mapping_on(&mut tx, schema, &channel.mapping).await.unwrap();
    let (layout, template) = service::select_layout(&mut tx, schema, &channel, record, base).await.unwrap();
    let sources: Vec<_> = template.scopes.iter().flat_map(|scope| {
        std::iter::once(scope.table_id).chain(scope.linked.iter().map(|(_, table)| table.id))
    }).collect::<std::collections::BTreeSet<_>>().into_iter().collect();
    let exported = xml::service::export_template_on(&mut tx, schema, &template, record).await.unwrap();
    let (table, text) = (exported.table_id, exported.xml);
    let document = xml::parse(&text).unwrap();
    let digest = crate::digest::sha256_hex(text.as_bytes());
    let kinds: Vec<_> = service::draft::choices(&document).into_iter().map(|(kind, _)| kind).collect();
    // iPoštár accepted the same key again for 30 days.
    let window = (channel.protocol == Protocol::Ipostar).then_some(30 * 24 * 60 * 60_i64);
    let key = Uuid::new_v4();
    let id = sqlx::query_scalar(
        "INSERT INTO einvoicing_deliveries
             (channel_id, record_id, status, xml, document_sha256, schema_id, source_table_id, idempotency_key,
              route, request_sha256, source_table_ids, retry_until, created_at, sandbox)
         VALUES ($1, $2, 'pending', $3, $4, $5, $6, $7, $8, $4, $9,
                 clock_timestamp() + $10::BIGINT * INTERVAL '1 second', clock_timestamp(), $11)
         RETURNING id",
    ).bind(channel.id).bind(record).bind(&text).bind(&digest).bind(schema).bind(table).bind(key)
        .bind(serde_json::json!({
            "channel": channel.name,
            "number": Node(&document).value("ID").unwrap_or_default(),
            "format": layout.format,
            "mapping": layout.mapping,
            "draft_kinds": kinds,
            "endpoint": channel.endpoint,
            "protocol": channel.protocol,
            "participant_id": channel.participant_id,
        }))
        .bind(sources).bind(window).bind(sandbox)
        .fetch_one(&mut *tx).await.unwrap();

    // A person locked the invoice first, unless it still followed its source or was already sealed.
    let source = crate::catalog::shared::table_source::load(&mut *tx, table).await.unwrap();
    let follows: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_connection_reviews WHERE target_table = $1 AND target_id = $2)",
    ).bind(table).bind(record).fetch_one(&mut *tx).await.unwrap();
    let locked = row_locks::list_row_locks(&mut tx, schema, table, record).await.unwrap().iter()
        .any(|lock| lock.lock_level == RowLockLevel::Sealed || (lock.owner_module == "manual" && lock.owner_ref == "freeze"));
    let lock = |module: &str, reference: String| RowLockSpec {
        owner_module: module.into(),
        owner_ref: reference,
        lock_level: RowLockLevel::Locked,
        locked_columns: Vec::new(),
        locked_by: None,
        reason: String::new(),
    };
    if !follows && !locked {
        row_locks::acquire_row_lock(&mut tx, &source, schema, table, record, lock("manual", "freeze".into())).await.unwrap();
    }
    row_locks::acquire_row_lock(&mut tx, &source, schema, table, record, lock(ID, key.to_string())).await.unwrap();
    storage::notify_delivery(&mut tx, id).await.unwrap();
    write_transaction::commit(tx, None).await.unwrap();
    Seeded { id, key }
}

/// What the provider said, saved while the lock of the delivery still stands.
pub(crate) async fn answer(
    db: &DatabaseContext,
    id: i64,
    status: DeliveryStatus,
    http_status: i32,
    provider_document_id: &str,
    response: &str,
) {
    let mut tx = db.begin().await.unwrap();
    sqlx::query(
        "UPDATE einvoicing_deliveries SET status = $2, http_status = $3, provider_document_id = $4, response = $5
         WHERE id = $1",
    ).bind(id).bind(status.as_str()).bind(http_status).bind(provider_document_id).bind(response)
        .execute(&mut *tx).await.unwrap();
    storage::notify_delivery(&mut tx, id).await.unwrap();
    tx.commit().await.unwrap();
}

/// Sets the seal or releases the lock for the saved answer.
pub(crate) async fn settle(db: &DatabaseContext, profile: &str, actor: Option<Uuid>, id: i64) -> Option<i64> {
    let status: String = sqlx::query_scalar("SELECT status FROM einvoicing_deliveries WHERE id = $1")
        .bind(id).fetch_one(&**db).await.unwrap();
    storage::settle_submission(db, profile, actor, id, DeliveryStatus::parse(&status).unwrap()).await
}

/// A saved answer with everything that followed from it.
pub(crate) async fn finish(
    db: &DatabaseContext,
    profile: &str,
    actor: Option<Uuid>,
    id: i64,
    status: DeliveryStatus,
    provider_document_id: &str,
) -> Option<i64> {
    let http_status = match status {
        DeliveryStatus::Pending | DeliveryStatus::Failed => 0,
        DeliveryStatus::Rejected => 400,
        _ => 202,
    };
    answer(db, id, status, http_status, provider_document_id, "").await;
    settle(db, profile, actor, id).await
}

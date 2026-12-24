//! Archive the original XML on acceptance or receipt.

use common::proto::kompress::einvoicing as api;
use jiff::civil::Date;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::service::require_enabled;
use super::storage;
use crate::db::DatabaseContext;
use crate::modules::legal_archive;
use crate::tables_data::write_transaction;

pub(super) fn delivery_not_found() -> Status {
    crate::i18n::status(tonic::Code::NotFound, "server-66739c16a360")
}

fn inbox_entry_not_found() -> Status {
    crate::i18n::status(tonic::Code::NotFound, "server-90993cf45827")
}

/// Each attempt takes its own delivery lock before appending to the archive chain.
pub(super) async fn retry_pending(db: &DatabaseContext, profile: &str, actor: Option<Uuid>) {
    let ids = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM einvoicing_deliveries
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)
           AND status = 'accepted' AND archive_id IS NULL ORDER BY id",
    )
    .bind(profile)
    .fetch_all(db)
    .await;
    match ids {
        Ok(ids) => {
            for id in ids {
                archive_accepted(db, profile, id, actor).await;
            }
        }
        Err(error) => tracing::warn!(?error, "Could not list invoices awaiting archival"),
    }
}

pub(super) async fn archive_accepted(
    db: &DatabaseContext,
    profile: &str,
    id: i64,
    actor: Option<Uuid>,
) -> Option<i64> {
    match archive_delivery(db, profile, id, actor).await {
        Ok(entry) => Some(entry.archive_id),
        Err(error) => {
            tracing::warn!(id, code = ?error.code(), "Accepted invoice awaits archival");
            None
        }
    }
}

/// Keeps an accepted delivery's document in the legal archive. A delivery
/// archived already answers with its entry.
pub(crate) async fn archive_delivery(
    db: &DatabaseContext,
    profile: &str,
    delivery_id: i64,
    actor: Option<Uuid>,
) -> Result<api::ArchiveDeliveryResponse, Status> {
    write_transaction::retry(|| archive_delivery_attempt(db, profile, delivery_id, actor)).await
}

async fn archive_delivery_attempt(
    db: &DatabaseContext,
    profile: &str,
    delivery_id: i64,
    actor: Option<Uuid>,
) -> Result<api::ArchiveDeliveryResponse, Status> {
    let mut tx = write_transaction::begin(db).await?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    legal_archive::service::require_enabled(&mut tx, profile).await?;
    let row = sqlx::query(
        "SELECT channel.name AS channel, delivery.record_id, delivery.xml, delivery.archive_id,
                delivery.source_table_id, delivery.route
         FROM einvoicing_deliveries delivery
         JOIN einvoicing_channels channel ON channel.id = delivery.channel_id
         WHERE channel.schema_id = $1 AND delivery.schema_id = $1 AND delivery.id = $2
         FOR UPDATE OF delivery",
    )
    .bind(schema_id)
    .bind(delivery_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(delivery_not_found)?;
    if let Some(archive_id) = row.get::<Option<i64>, _>("archive_id") {
        tx.rollback().await.map_err(crate::error::internal)?;
        return Ok(api::ArchiveDeliveryResponse {
            archive_id,
            already_archived: true,
        });
    }
    let record_id: i64 = row.get("record_id");
    let table_id: i64 = row.get("source_table_id");
    let channel = storage::load_channel(&mut tx, schema_id, row.get("channel")).await?;
    let delivery = storage::deliveries(&mut tx, &channel, Some(record_id))
        .await?
        .into_iter()
        .find(|delivery| delivery.id == delivery_id)
        .ok_or_else(|| crate::error::internal("the locked delivery is missing"))?;
    if !matches!(
        api::DeliveryStatus::try_from(delivery.status),
        Ok(api::DeliveryStatus::Accepted)
    ) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-ad09c6f4eed5",
        ));
    }
    let xml: String = row.get("xml");
    if xml.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-312324e29784",
        ));
    }
    if crate::digest::sha256_hex(xml.as_bytes()) != delivery.document_sha256 {
        return Err(crate::error::data_loss("Delivered invoice XML digest mismatch"));
    }
    let mut metadata: serde_json::Value = row.get("route");
    metadata["provider_document_id"] = delivery.provider_document_id.into();
    metadata["delivery_id"] = delivery_id.into();
    metadata["http_status"] = delivery.http_status.into();
    metadata["response"] = delivery.response.into();
    if let Some(resolution) = delivery.reconciliation {
        metadata["reconciliation"] = serde_json::to_value(resolution).map_err(crate::error::internal)?;
    }
    let (today, archived_at) = legal_archive::storage::clock(&mut tx).await?;
    let retain_until = retention_date(&xml, today);
    let archive_id = legal_archive::service::store_with_retention_on(
        &mut tx,
        schema_id,
        legal_archive::service::Store {
            kind: legal_archive::EntryKind::Xml,
            title: format!("{} {}", channel.name, record_id),
            media_type: "application/xml".into(),
            content: xml.into_bytes(),
            search_text: String::new(),
            source: Some((table_id, record_id)),
            metadata,
            archived_by: actor,
        },
        retain_until,
        archived_at,
    )
    .await?;
    sqlx::query("UPDATE einvoicing_deliveries SET archive_id = $2 WHERE id = $1")
        .bind(delivery_id)
        .bind(archive_id)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    write_transaction::commit(tx, actor).await?;
    Ok(api::ArchiveDeliveryResponse {
        archive_id,
        already_archived: false,
    })
}

/// Archive the receipt itself, independently of any mutable XML mappings.
pub(super) async fn store_received(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    channel: &storage::Channel,
    inbox_id: i64,
    claimed: &storage::Claimed,
    actor: Option<Uuid>,
) -> Result<i64, Status> {
    let table_id = crate::catalog::repo::tables::id_in_schema(&mut **tx, schema_id, super::RECEIVED_TABLE)
        .await.map_err(crate::error::internal)?
        .ok_or_else(inbox_entry_not_found)?;
    let document_id = claimed.invoice_number.as_deref()
        .or_else(|| claimed.metadata["documentId"].as_str())
        .unwrap_or(&claimed.provider_document_id);
    let (today, archived_at) = legal_archive::storage::clock(tx).await?;
    legal_archive::service::store_with_retention_on(
        tx,
        schema_id,
        legal_archive::service::Store {
            kind: legal_archive::EntryKind::Xml,
            title: format!("{} {document_id}", channel.name),
            media_type: "application/xml".into(),
            content: claimed.xml.as_bytes().to_vec(),
            search_text: String::new(),
            source: Some((table_id, inbox_id)),
            metadata: serde_json::json!({
                "channel": channel.name,
                "direction": "received",
                "endpoint": channel.endpoint,
                "protocol": channel.protocol.as_str(),
                "provider_document_id": claimed.provider_document_id,
                "routing": claimed.metadata,
                "receiver": claimed.receiver,
            }),
            archived_by: actor,
        },
        retention_date(&claimed.xml, today),
        archived_at,
    )
    .await
}

/// Keep through the end of the tenth year after the latest relevant UBL date.
/// Ignore dates in references to other invoices. Never set a past deadline.
fn retention_date(xml: &str, today: Date) -> Date {
    use super::received::{CAC, CBC};
    use super::ubl::Node;

    let latest = crate::modules::xml::parse(xml).ok().and_then(|document| {
        let root = Node(&document);
        root.children(CBC, "IssueDate")
            .chain(root.children(CBC, "TaxPointDate"))
            .chain(root.children(CAC, "Delivery").flat_map(|node| node.children(CBC, "ActualDeliveryDate")))
            .filter_map(|node| node.text().ok()?.parse::<Date>().ok())
            .max()
    });
    let year = latest.unwrap_or(today).year();
    Date::new(year + 10, 12, 31).unwrap_or(Date::MAX).max(today)
}

#[test]
fn invoice_retention_uses_the_latest_document_year() {
    use super::received::{CAC, CBC, CREDIT_NOTE, INVOICE};
    use jiff::civil::date;

    let today = date(2026, 12, 24);
    let invoice = format!(r#"<Invoice xmlns="{INVOICE}" xmlns:b="{CBC}" xmlns:a="{CAC}">
        <b:IssueDate>2026-12-30</b:IssueDate>
        <b:TaxPointDate>2027-01-02</b:TaxPointDate>
        <a:Delivery><b:ActualDeliveryDate>2028-01-01</b:ActualDeliveryDate></a:Delivery>
    </Invoice>"#);
    assert_eq!(retention_date(&invoice, today), date(2038, 12, 31));
    let credit = format!(r#"<CreditNote xmlns="{CREDIT_NOTE}" xmlns:b="{CBC}" xmlns:a="{CAC}">
        <b:IssueDate>2025-12-31</b:IssueDate>
        <b:TaxPointDate>2026-01-02</b:TaxPointDate>
        <a:BillingReference><b:IssueDate>2035-01-01</b:IssueDate></a:BillingReference>
    </CreditNote>"#);
    assert_eq!(retention_date(&credit, today), date(2036, 12, 31));
    assert_eq!(retention_date(&credit.replace("2026", "invalid"), today), date(2035, 12, 31));
    assert_eq!(retention_date(&credit.replace("202", "200"), today), today);
    assert_eq!(retention_date(&credit.replace("2026", "9999"), today), Date::MAX);
    assert_eq!(retention_date("invalid", today), date(2036, 12, 31));
}

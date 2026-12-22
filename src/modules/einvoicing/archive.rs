//! Archive the original bytes, whether requested manually or after confirmation.

use common::proto::kompress::einvoicing as api;
use sqlx::{FromRow, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::service::require_enabled;
use super::storage;
use crate::db::DatabaseContext;
use crate::modules::legal_archive;

pub(super) fn delivery_not_found() -> Status {
    crate::i18n::status(tonic::Code::NotFound, "server-66739c16a360")
}

fn inbox_entry_not_found() -> Status {
    crate::i18n::status(tonic::Code::NotFound, "server-90993cf45827")
}

/// Keeps a confirmed delivery's document in the legal archive. A delivery
/// archived already answers with its entry.
pub(crate) async fn archive_delivery(
    db: &DatabaseContext,
    profile: &str,
    delivery_id: i64,
    actor: Option<Uuid>,
) -> Result<api::ArchiveDeliveryResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    legal_archive::service::require_enabled(&mut tx, profile).await?;
    // Send also takes the run before the delivery. Keep this order when
    // store_document_on serializes the output with manual archival.
    sqlx::query(
        "SELECT run.id FROM doc_runs run
         JOIN einvoicing_deliveries d ON d.schema_id = run.schema_id AND d.document_run_id = run.id
         WHERE d.schema_id = $1 AND d.id = $2 FOR UPDATE OF run",
    )
    .bind(schema_id).bind(delivery_id)
    .execute(&mut *tx).await.map_err(crate::error::internal)?;
    let row = sqlx::query(
        "SELECT channel.name AS channel, delivery.record_id, delivery.xml, delivery.archive_id,
                delivery.source_table_id, delivery.route, delivery.confirmed_at IS NOT NULL AS confirmed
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
    let delivery = storage::delivery(&mut tx, &channel, delivery_id).await?;
    if !row.get::<bool, _>("confirmed") {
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
    if let Some(revision) = delivery.document_revision {
        let request = common::proto::kompress::legal_archive::StoreDocumentRequest {
            profile_name: revision.profile_name,
            document_id: revision.document_id,
            expected_version_number: revision.expected_version_number,
            ..Default::default()
        };
        let output = legal_archive::documents::store_document_on(
            &mut tx, schema_id, &request, actor, Some(&delivery.document_sha256),
        ).await?;
        metadata["output_archive_id"] = output.into();
    }
    metadata["sent_by"] = delivery.sent_by.into();
    metadata["sent_at"] = delivery.created_at.into();
    metadata["confirmed_at"] = delivery.confirmed_at.into();
    metadata["provider_document_id"] = delivery.provider_document_id.into();
    metadata["delivery_id"] = delivery_id.into();
    metadata["http_status"] = delivery.http_status.into();
    metadata["response"] = delivery.response.into();
    if let Some(resolution) = delivery.reconciliation {
        metadata["reconciliation"] = serde_json::to_value(resolution).map_err(crate::error::internal)?;
    }
    let archive_id = legal_archive::service::store_on(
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
    )
    .await?;
    sqlx::query("UPDATE einvoicing_deliveries SET archive_id = $2, next_attempt_at = NULL WHERE id = $1")
        .bind(delivery_id)
        .bind(archive_id)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(api::ArchiveDeliveryResponse {
        archive_id,
        already_archived: false,
    })
}

/// Keeps a settled received document in the legal archive. A document
/// archived already answers with its entry.
pub(crate) async fn archive_inbox_entry(
    db: &DatabaseContext,
    profile: &str,
    inbox_id: i64,
    actor: Option<Uuid>,
) -> Result<api::ArchiveInboxEntryResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    legal_archive::service::require_enabled(&mut tx, profile).await?;
    let row = sqlx::query(
        "SELECT channel.name AS channel, inbox.provider_document_id, inbox.metadata, inbox.xml,
                inbox.xml_sha256, inbox.receiver, inbox.archive_requested AS archive,
                inbox.invoice_number, inbox.review_error, inbox.archive_id,
                inbox.settled_at IS NOT NULL AS settled
         FROM e_inbox inbox
         JOIN einvoicing_channels channel ON channel.id = inbox.channel_id AND channel.schema_id = inbox.schema_id
         WHERE inbox.schema_id = $1 AND inbox.id = $2
         FOR UPDATE OF inbox",
    )
    .bind(schema_id)
    .bind(inbox_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(inbox_entry_not_found)?;
    if let Some(archive_id) = row.get::<Option<i64>, _>("archive_id") {
        tx.rollback().await.map_err(crate::error::internal)?;
        return Ok(api::ArchiveInboxEntryResponse {
            archive_id,
            already_archived: true,
        });
    }
    if !row.get::<bool, _>("settled") {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-13dc91c81ccd",
        ));
    }
    let channel = storage::load_channel(&mut tx, schema_id, row.get("channel")).await?;
    let claimed = storage::Claimed::from_row(&row).map_err(crate::error::internal)?;
    let archive_id = store_received(
        &mut tx, schema_id, &channel, inbox_id, &claimed, row.get("invoice_number"), row.get("review_error"), actor,
    )
    .await?;
    sqlx::query("UPDATE e_inbox SET archive_id = $2 WHERE id = $1 AND schema_id = $3")
        .bind(inbox_id)
        .bind(archive_id)
        .bind(schema_id)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(api::ArchiveInboxEntryResponse {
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
    number: Option<&str>,
    review_error: &str,
    actor: Option<Uuid>,
) -> Result<i64, Status> {
    super::incoming::verify_xml(&claimed.xml, &claimed.xml_sha256)?;
    let table_id = crate::catalog::repo::tables::id_in_schema(&mut **tx, schema_id, super::RECEIVED_TABLE)
        .await.map_err(crate::error::internal)?
        .ok_or_else(inbox_entry_not_found)?;
    let document_id = number.or_else(|| claimed.metadata["documentId"].as_str())
        .unwrap_or(&claimed.provider_document_id);
    legal_archive::service::store_on(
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
                "review_error": review_error,
            }),
            archived_by: actor,
        },
    )
    .await
}

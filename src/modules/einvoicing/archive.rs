//! Archiving a sent or received document afterwards, when the send or the
//! receive did not ask for it. The archive gets the exact document that was
//! kept, described as a send or a receive asking for the archive describes it.

use common::proto::kompress::einvoicing as api;
use sqlx::Row;
use tonic::Status;
use uuid::Uuid;

use super::service::require_enabled;
use super::storage;
use crate::db::DatabaseContext;
use crate::modules::legal_archive;

fn delivery_not_found() -> Status {
    crate::i18n::status(tonic::Code::NotFound, "server-66739c16a360")
}

fn inbox_entry_not_found() -> Status {
    crate::i18n::status(tonic::Code::NotFound, "server-90993cf45827")
}

/// The table of the record a delivery sent, for authorization.
pub(crate) async fn delivery_source_table(
    db: &DatabaseContext,
    profile: &str,
    delivery_id: i64,
) -> Result<String, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let table: Option<String> = sqlx::query_scalar(
        "SELECT definition.table_name
         FROM einvoicing_deliveries delivery
         JOIN einvoicing_channels channel ON channel.id = delivery.channel_id
         JOIN xml_mappings mapping ON mapping.id = channel.mapping_id
         JOIN table_definitions definition ON definition.id = mapping.table_id
         WHERE channel.schema_id = $1 AND delivery.id = $2",
    )
    .bind(schema_id)
    .bind(delivery_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    tx.rollback().await.map_err(crate::error::internal)?;
    table.ok_or_else(delivery_not_found)
}

/// Keeps an accepted delivery's document in the legal archive. A delivery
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
    let row = sqlx::query(
        "SELECT channel.name AS channel, delivery.record_id, delivery.xml, delivery.archive_id,
                mapping.table_id
         FROM einvoicing_deliveries delivery
         JOIN einvoicing_channels channel ON channel.id = delivery.channel_id
         JOIN xml_mappings mapping ON mapping.id = channel.mapping_id
         WHERE channel.schema_id = $1 AND delivery.id = $2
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
    let table_id: i64 = row.get("table_id");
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
            metadata: serde_json::json!({
                "channel": channel.name,
                "format": channel.format,
                "mapping": channel.mapping,
                "endpoint": channel.endpoint,
                "protocol": channel.protocol.as_str(),
                "provider_document_id": delivery.provider_document_id,
                "delivery_id": delivery_id,
                "http_status": delivery.http_status,
                "response": delivery.response,
            }),
            archived_by: actor,
        },
    )
    .await?;
    sqlx::query("UPDATE einvoicing_deliveries SET archive_id = $2 WHERE id = $1")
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
                inbox.record_id, inbox.import_error, inbox.archive_id,
                inbox.settled_at IS NOT NULL AS settled
         FROM e_inbox inbox
         JOIN einvoicing_channels channel ON channel.id = inbox.channel_id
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
    let provider_document_id: String = row.get("provider_document_id");
    let metadata: serde_json::Value = row.get("metadata");
    let xml: String = row.get("xml");
    let record_id: Option<i64> = row.get("record_id");
    let import_error: String = row.get("import_error");
    let document_id = metadata["documentId"]
        .as_str()
        .unwrap_or(&provider_document_id);
    let archive_id = legal_archive::service::store_on(
        &mut tx,
        schema_id,
        legal_archive::service::Store {
            kind: legal_archive::EntryKind::Xml,
            title: format!("{} {document_id}", channel.name),
            media_type: "application/xml".into(),
            content: xml.into_bytes(),
            search_text: String::new(),
            source: channel
                .inbound
                .as_ref()
                .map(|(_, table_id)| *table_id)
                .zip(record_id),
            metadata: serde_json::json!({
                "channel": channel.name,
                "direction": "received",
                "endpoint": channel.endpoint,
                "protocol": channel.protocol.as_str(),
                "provider_document_id": provider_document_id,
                "routing": metadata,
                "import_error": import_error,
            }),
            archived_by: actor,
        },
    )
    .await?;
    sqlx::query("UPDATE e_inbox SET archive_id = $2 WHERE id = $1")
        .bind(inbox_id)
        .bind(archive_id)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(api::ArchiveInboxEntryResponse {
        archive_id,
        already_archived: false,
    })
}

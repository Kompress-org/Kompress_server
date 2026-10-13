//! What the module does, independent of transport.

use common::proto::komp_ac::einvoicing as api;
use jiff::civil::Date;
use sqlx::PgConnection;
use tonic::Status;

use super::format::{Checked, Format};
use super::storage::{self, Channel, NewDelivery};
use super::transport;
use crate::db::DatabaseContext;
use crate::modules::xml;

/// The profile's schema id, if both this module and XML are enabled for it.
pub(crate) async fn require_enabled(
    connection: &mut PgConnection,
    profile: &str,
) -> Result<i64, Status> {
    let schema_id = xml::service::require_enabled(&mut *connection, profile).await?;
    let modules = crate::capabilities::for_profile_on(&mut *connection, profile).await?;
    if !modules.contains(super::ID) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-73a793f299e9",
            &[("v0", super::ID.to_string())],
        ));
    }
    Ok(schema_id)
}

pub(crate) async fn put_format(
    db: &DatabaseContext,
    format: api::Format,
) -> Result<api::Format, Status> {
    let format = Format::from_proto(&format)?;
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    storage::save_format(&mut tx, &format).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(format.to_proto())
}

pub(crate) async fn get_format(db: &DatabaseContext, name: &str) -> Result<api::Format, Status> {
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    Ok(storage::load_format(&mut connection, name).await?.1.to_proto())
}

pub(crate) async fn list_formats(db: &DatabaseContext) -> Result<Vec<api::Format>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let mut formats = Vec::new();
    for name in storage::format_names(&mut tx).await? {
        formats.push(storage::load_format(&mut tx, &name).await?.1.to_proto());
    }
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(formats)
}

pub(crate) async fn delete_format(db: &DatabaseContext, name: &str) -> Result<(), Status> {
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    storage::delete_format(&mut connection, name).await
}

pub(crate) async fn put_channel(
    db: &DatabaseContext,
    channel: api::Channel,
) -> Result<api::Channel, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &channel.profile_name).await?;
    storage::save_channel(&mut tx, schema_id, &channel).await?;
    let saved = storage::load_channel(&mut tx, schema_id, &channel.name).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(saved.to_proto(&channel.profile_name))
}

pub(crate) async fn list_channels(
    db: &DatabaseContext,
    profile: &str,
) -> Result<Vec<api::Channel>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let channels = storage::list_channels(&mut tx, schema_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(channels
        .iter()
        .map(|channel| channel.to_proto(profile))
        .collect())
}

pub(crate) async fn delete_channel(
    db: &DatabaseContext,
    profile: &str,
    name: &str,
) -> Result<(), Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    storage::delete_channel(&mut tx, schema_id, name).await?;
    tx.commit().await.map_err(crate::error::internal)
}

/// The mapping a channel renders, for authorization.
pub(crate) async fn channel_mapping(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
) -> Result<String, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let channel = storage::load_channel(&mut tx, schema_id, channel).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(channel.mapping)
}

struct Prepared {
    channel: Channel,
    xml: String,
    checked: Checked,
    already_sent: bool,
}

impl Prepared {
    fn response(&self) -> api::CheckDocumentResponse {
        api::CheckDocumentResponse {
            xml: self.xml.clone(),
            issues: self.checked.issues.iter().map(|issue| issue.to_proto()).collect(),
            due_date: self
                .checked
                .due_date
                .map(|date| date.to_string())
                .unwrap_or_default(),
            can_send: self.checked.can_send(),
            already_sent: self.already_sent,
        }
    }
}

async fn prepare(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
    record_id: i64,
    today: Date,
) -> Result<Prepared, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let channel = storage::load_channel(&mut tx, schema_id, channel).await?;
    let (_, format) = storage::load_format(&mut tx, &channel.format).await?;
    let xml = xml::service::export_on(&mut tx, schema_id, &channel.mapping, record_id).await?;
    let already_sent = storage::already_sent(&mut tx, channel.id, record_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    let checked = format.check(&xml::parse(&xml)?, today);
    Ok(Prepared {
        channel,
        xml,
        checked,
        already_sent,
    })
}

pub(crate) async fn check_document(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
    record_id: i64,
    today: Date,
) -> Result<api::CheckDocumentResponse, Status> {
    Ok(prepare(db, profile, channel, record_id, today)
        .await?
        .response())
}

/// Sends a record unless its check found errors or it was already sent.
/// Without a delivery in the answer nothing was sent; the check says why.
pub(crate) async fn send_document(
    db: &DatabaseContext,
    request: &api::SendDocumentRequest,
    today: Date,
) -> Result<api::SendDocumentResponse, Status> {
    let prepared = prepare(
        db,
        &request.profile_name,
        &request.channel,
        request.record_id,
        today,
    )
    .await?;
    let check = prepared.response();
    if !check.can_send || (prepared.already_sent && !request.resend) {
        return Ok(api::SendDocumentResponse {
            check: Some(check),
            delivery: None,
        });
    }
    let channel = &prepared.channel;
    if channel.endpoint.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-5b8f2e6d0c39",
            &[("v0", channel.name.clone())],
        ));
    }
    if let Some((header, _)) = channel.headers.iter().find(|(_, value)| value.is_empty()) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-8a3d1f7c6e24",
            &[("v0", header.clone())],
        ));
    }
    let document_sha256 = crate::digest::sha256_hex(prepared.xml.as_bytes());
    let outcome =
        transport::post(&channel.endpoint, &channel.headers, prepared.xml.clone()).await;
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    let id = storage::record_delivery(
        &mut connection,
        NewDelivery {
            channel_id: channel.id,
            record_id: request.record_id,
            status: outcome.status,
            http_status: outcome.http_status,
            response: &outcome.response,
            document_sha256: &document_sha256,
        },
    )
    .await?;
    let delivery = storage::deliveries(&mut connection, channel, Some(request.record_id))
        .await?
        .into_iter()
        .find(|delivery| delivery.id == id)
        .ok_or_else(|| crate::error::internal("the recorded delivery is missing"))?;
    Ok(api::SendDocumentResponse {
        check: Some(check),
        delivery: Some(delivery),
    })
}

pub(crate) async fn list_deliveries(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
    record_id: i64,
) -> Result<Vec<api::Delivery>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let channel = storage::load_channel(&mut tx, schema_id, channel).await?;
    let deliveries =
        storage::deliveries(&mut tx, &channel, (record_id != 0).then_some(record_id)).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(deliveries)
}

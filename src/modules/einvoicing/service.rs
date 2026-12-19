//! What the module does, independent of transport.

use std::collections::BTreeSet;

use common::proto::kompress::document_data::DocumentRevisionRequest;
use common::proto::kompress::einvoicing as api;
use jiff::civil::Date;
use sqlx::{PgConnection, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use super::format::{Checked, Format, Issue, Severity};
use super::protocol::Protocol;
use super::sapi::{self, Sapi};
use super::storage::{
    self, BeginDelivery, Channel, DeliveryStatus, FinishDelivery, NewReceived, Progress,
};
use super::{credential_missing, invalid_channel, provider_failed, review, transport};
use crate::db::DatabaseContext;
use crate::documents::{self, DocumentState};
use crate::modules::{legal_archive, xml};
use crate::search::IndexCommand;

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
    Ok(storage::load_format(&mut connection, name)
        .await?
        .1
        .to_proto())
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
    schema_id: i64,
    channel: Option<Channel>,
    /// The table of the sent record.
    table_id: i64,
    record_id: i64,
    xml: String,
    checked: Checked,
    already_sent: bool,
    review_sha256: String,
    issued_at: Option<jiff::Timestamp>,
}

impl Prepared {
    fn response(&self) -> api::CheckDocumentResponse {
        api::CheckDocumentResponse {
            xml: self.xml.clone(),
            issues: self
                .checked
                .issues
                .iter()
                .map(|issue| issue.to_proto())
                .collect(),
            due_date: self
                .checked
                .due_date
                .map(|date| date.to_string())
                .unwrap_or_default(),
            can_send: self.checked.can_send() && (self.review_sha256.is_empty()
                || self.channel.as_ref().is_some_and(|channel| delivery_problem(channel).is_none())),
            already_sent: self.already_sent,
            review_sha256: self.review_sha256.clone(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    Check,
    Send,
}

async fn prepare(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    channel_name: &str,
    record_id: i64,
    revision: Option<&DocumentRevisionRequest>,
    operation: Operation,
    today: Date,
) -> Result<Prepared, Status> {
    if operation == Operation::Send {
        let schema_id = require_enabled(tx, profile).await?;
        storage::lock_for_send(tx, schema_id, channel_name, revision).await?;
    }
    if let Some(revision) = revision {
        if record_id != 0 || revision.profile_name != profile {
            return Err(xml::invalid_document("select one document revision in the channel's profile"));
        }
        let (snapshot, saved) = documents::invoice_revision_on(tx, revision)
            .await.map_err(documents::status)?;
        let source = snapshot.source_records.first()
            .ok_or_else(|| crate::error::internal("missing invoice source"))?;
        let table_id = source.table_def_id;
        let record_id = source.record_id;
        let schema_id = snapshot.schema_id;
        let already_sent = storage::invoice_dispatched(tx, schema_id, table_id, record_id, revision).await?;
        if snapshot.state == DocumentState::Finalized {
            let saved = saved.ok_or_else(|| xml::invalid_document("this revision has no issued XML"))?;
            if channel_name != saved.channel {
                return Err(invalid_channel("the channel does not match the issued invoice"));
            }
            // Viewing an issue requires only the original source grants. Its
            // bytes survive a disabled module, deleted channel or new routing.
            let modules = crate::capabilities::for_profile_on(tx, profile).await?;
            let channel = storage::find_channel(tx, schema_id, channel_name).await?;
            let mut checked = if modules.contains(super::ID) && modules.contains(xml::ID)
                && let Some(channel) = &channel
                && saved.routed_to(channel)?
            {
                let (_, format) = storage::load_format(tx, &channel.format).await?;
                review::validate(channel, &format, &saved.xml, today)?
            } else {
                let message = "the issued invoice's delivery channel was removed or changed";
                if operation == Operation::Send {
                    return Err(invalid_channel(message));
                }
                Checked {
                    issues: vec![Issue {
                        severity: Severity::Error,
                        path: channel_name.to_string(),
                        message: message.to_string(),
                    }],
                    due_date: None,
                }
            };
            if snapshot.history.iter().any(|edition| edition.finalized && edition.last_revision > snapshot.version_number) {
                checked.issues.push(Issue {
                    severity: Severity::Error,
                    path: channel_name.to_string(),
                    message: "A newer issue exists. Select the latest issued invoice to send it.".into(),
                });
            }
            if let Some(channel) = &channel {
                delivery_readiness(channel, &mut checked, Severity::Error);
            }
            return Ok(Prepared {
                schema_id, channel, table_id, record_id, xml: saved.xml, checked, already_sent,
                review_sha256: String::new(), issued_at: snapshot.finalized_at,
            });
        }
        if operation == Operation::Send {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-document-finalize-first"));
        }
        require_enabled(tx, profile).await?;
        let channel = storage::load_channel(tx, schema_id, channel_name).await?;
        let (_, format) = storage::load_format(tx, &channel.format).await?;
        let mut preview = review::preview(tx, &snapshot, &channel, &format, today).await?;
        delivery_readiness(&channel, &mut preview.checked, Severity::Warning);
        return Ok(Prepared {
            schema_id, channel: Some(channel), table_id, record_id, xml: preview.invoice.xml,
            checked: preview.checked, already_sent, review_sha256: preview.review_sha256, issued_at: None,
        });
    }
    let schema_id = require_enabled(tx, profile).await?;
    let channel = storage::load_channel(tx, schema_id, channel_name).await?;
    storage::require_standalone(tx, schema_id, channel.table_id).await?;
    let (_, format) = storage::load_format(tx, &channel.format).await?;
    let (xml, table_id) =
        xml::service::export_record_on(tx, schema_id, &channel.mapping, record_id).await?;
    let already_sent = storage::already_sent(tx, channel.id, record_id).await?;
    let checked = format.check(&xml::parse(&xml)?, today);
    Ok(Prepared {
        schema_id,
        channel: Some(channel),
        table_id,
        record_id,
        xml,
        checked,
        already_sent,
        review_sha256: String::new(),
        issued_at: None,
    })
}

pub(crate) async fn check_document(
    db: &DatabaseContext,
    request: &api::CheckDocumentRequest,
    today: Date,
) -> Result<api::CheckDocumentResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx).await.map_err(crate::error::internal)?;
    Ok(prepare(&mut tx, &request.profile_name, &request.channel, request.record_id,
        request.document_revision.as_ref(), Operation::Check, today)
        .await?
        .response())
}

/// Sends a record unless its check found errors or it was already sent.
/// Without a delivery in the answer nothing was sent; the check says why.
/// With `archive`, an accepted document is kept in the legal archive.
pub(crate) async fn send_document(
    db: &DatabaseContext,
    request: &api::SendDocumentRequest,
    actor: Option<Uuid>,
    today: Date,
) -> Result<api::SendDocumentResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    if request.archive {
        legal_archive::service::require_enabled(&mut tx, &request.profile_name).await?;
    }
    let prepared = prepare(
        &mut tx,
        &request.profile_name,
        &request.channel,
        request.record_id,
        request.document_revision.as_ref(),
        Operation::Send,
        today,
    )
    .await?;
    let mut check = prepared.response();
    if !check.can_send || (prepared.already_sent && (!request.resend || request.document_revision.is_some())) {
        return Ok(api::SendDocumentResponse {
            check: Some(check),
            delivery: None,
            archive_id: None,
        });
    }
    let channel = prepared.channel.as_ref().ok_or_else(|| invalid_channel("the delivery channel no longer exists"))?;
    let record_id = prepared.record_id;
    let document_sha256 = crate::digest::sha256_hex(prepared.xml.as_bytes());
    // Everything the send needs is checked before it is recorded, so a
    // document that cannot go out leaves no pending delivery behind.
    let outgoing = match channel.protocol {
        Protocol::HttpPost => {
            ready(channel)?;
            Outgoing::HttpPost
        }
        Protocol::SapiSk => {
            let sapi = sapi_of(channel)?;
            let created = prepared.issued_at.unwrap_or_else(jiff::Timestamp::now)
                .round(jiff::Unit::Millisecond)
                .map_err(crate::error::internal)?;
            let metadata = sapi::Metadata::for_sender(
                &xml::parse(&prepared.xml)?, created, &channel.participant_id,
            ).map_err(xml::invalid_document)?;
            Outgoing::SapiSk(sapi, metadata)
        }
    };
    // The exact document is kept before it leaves.
    let reservation = storage::begin_delivery(
        &mut tx,
        BeginDelivery {
            channel,
            record_id,
            schema_id: prepared.schema_id,
            table_id: prepared.table_id,
            revision: request.document_revision.as_ref(),
            xml: &prepared.xml,
            document_sha256: &document_sha256,
            archive_requested: request.archive,
        },
    )
    .await?;
    let Some((id, idempotency_key)) = reservation else {
        check.already_sent = true;
        return Ok(api::SendDocumentResponse { check: Some(check), delivery: None, archive_id: None });
    };
    tx.commit().await.map_err(crate::error::internal)?;
    let mut outcome = match outgoing {
        Outgoing::HttpPost => {
            transport::post(&channel.endpoint, &channel.headers, prepared.xml.clone()).await
        }
        Outgoing::SapiSk(sapi, metadata) => {
            sapi.send(&metadata, &prepared.xml, idempotency_key).await
        }
    };
    // A failed HTTP exchange cannot prove the receiver did not get the
    // invoice. Only SAPI can replay the same request under a durable key.
    if request.document_revision.is_some() && channel.protocol == Protocol::HttpPost
        && outcome.status == DeliveryStatus::Failed
    {
        outcome.status = DeliveryStatus::Unconfirmed;
    }
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let archive_id = if request.archive && outcome.status == DeliveryStatus::Accepted {
        Some(
            legal_archive::service::store_on(
                &mut tx,
                prepared.schema_id,
                legal_archive::service::Store {
                    kind: legal_archive::EntryKind::Xml,
                    title: format!("{} {}", channel.name, record_id),
                    media_type: "application/xml".into(),
                    content: prepared.xml.into_bytes(),
                    search_text: String::new(),
                    source: Some((prepared.table_id, record_id)),
                    metadata: serde_json::json!({
                        "channel": channel.name,
                        "format": channel.format,
                        "mapping": channel.mapping,
                        "endpoint": channel.endpoint,
                        "protocol": channel.protocol.as_str(),
                        "provider_document_id": outcome.provider_document_id,
                        "delivery_id": id,
                        "document_revision": request.document_revision,
                        "http_status": outcome.http_status,
                        "response": outcome.response,
                    }),
                    archived_by: actor,
                },
            )
            .await?,
        )
    } else {
        None
    };
    storage::finish_delivery(
        &mut tx,
        FinishDelivery {
            id,
            status: outcome.status,
            http_status: outcome.http_status,
            response: &outcome.response,
            provider_document_id: &outcome.provider_document_id,
            archive_id,
        },
    )
    .await?;
    let delivery = storage::deliveries(&mut tx, channel, Some(record_id))
        .await?
        .into_iter()
        .find(|delivery| delivery.id == id)
        .ok_or_else(|| crate::error::internal("the recorded delivery is missing"))?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(api::SendDocumentResponse {
        check: Some(check),
        delivery: Some(delivery),
        archive_id,
    })
}

/// How a checked document goes out, once nothing it needs is missing.
enum Outgoing<'a> {
    HttpPost,
    SapiSk(Sapi<'a>, sapi::Metadata),
}

/// A draft with valid XML can still be issued for download.
fn delivery_problem(channel: &Channel) -> Option<&'static str> {
    if channel.endpoint.is_empty() {
        Some("No endpoint is configured. This XML will only be available to download.")
    } else if channel.headers.values().any(String::is_empty) || channel.credentials.values().any(String::is_empty) {
        Some("Configure the channel credentials before sending this invoice.")
    } else {
        None
    }
}

fn delivery_readiness(channel: &Channel, checked: &mut Checked, severity: Severity) {
    let Some(message) = delivery_problem(channel) else { return };
    checked.issues.push(Issue {
        severity,
        path: channel.name.clone(),
        message: message.into(),
    });
}

/// The channel has an endpoint and every header set.
fn ready(channel: &Channel) -> Result<(), Status> {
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
    Ok(())
}

/// The channel's SAPI-SK access point, once everything it needs is set.
fn sapi_of(channel: &Channel) -> Result<Sapi<'_>, Status> {
    ready(channel)?;
    if let Some((name, _)) = channel
        .credentials
        .iter()
        .find(|(_, value)| value.is_empty())
    {
        return Err(credential_missing(name));
    }
    Ok(Sapi::new(
        &channel.endpoint,
        &channel.credentials,
        &channel.headers,
    ))
}

async fn load_channel(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
) -> Result<(i64, Channel), Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let channel = storage::load_channel(&mut tx, schema_id, channel).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok((schema_id, channel))
}

/// Signs in to the channel's endpoint; nothing is sent.
pub(crate) async fn test_channel(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
) -> Result<api::TestChannelResponse, Status> {
    let (_, channel) = load_channel(db, profile, channel).await?;
    match channel.protocol {
        Protocol::HttpPost => Err(invalid_channel(
            "an HTTP POST endpoint is tried only by sending a document",
        )),
        Protocol::SapiSk => {
            let test = sapi_of(&channel)?
                .test(&channel.participant_id)
                .await
                .map_err(provider_failed)?;
            Ok(api::TestChannelResponse {
                token_seconds: i64::try_from(test.token_seconds).unwrap_or(i64::MAX),
                inbox_readable: test.inbox_readable,
            })
        }
    }
}

/// The channel's inbound mapping, for authorization.
pub(crate) async fn inbound_mapping(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
) -> Result<Option<String>, Status> {
    let (_, channel) = load_channel(db, profile, channel).await?;
    Ok(channel.inbound.map(|(mapping, _)| mapping))
}

/// Fetches the documents waiting at the channel's endpoint. Each is kept,
/// then imported through the inbound mapping and archived when asked in one
/// transaction, and acknowledged only after that. A document a receive kept
/// but did not finish is finished by the next one; one another receive is
/// finishing right now is left to it. Whatever fails stays waiting at the
/// endpoint and is reported. A document only `importable` mappings can
/// read is kept but not imported. A document asked to be archived is
/// finished only by a writer who `may_archive`.
pub(crate) async fn receive_documents(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &xml::Writer,
    importable: &BTreeSet<String>,
    may_archive: bool,
    request: &api::ReceiveDocumentsRequest,
) -> Result<api::ReceiveDocumentsResponse, Status> {
    let profile = request.profile_name.as_str();
    if request.archive {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        legal_archive::service::require_enabled(&mut connection, profile).await?;
    }
    let (schema_id, channel) = load_channel(db, profile, &request.channel).await?;
    if !channel.protocol.receives() {
        return Err(invalid_channel(format!(
            "the {} protocol cannot receive documents",
            channel.protocol.as_str()
        )));
    }
    if channel.participant_id.is_empty() {
        return Err(invalid_channel(
            "receiving needs the channel's participant id",
        ));
    }
    let sapi = sapi_of(&channel)?;
    let inbox = Inbox {
        db,
        indexer,
        writer,
        importable,
        profile,
        schema_id,
        channel: &channel,
        sapi,
        archive: request.archive,
        may_archive,
    };
    let waiting = sapi
        .waiting(&channel.participant_id)
        .await
        .map_err(provider_failed)?;
    let mut response = api::ReceiveDocumentsResponse::default();
    for id in waiting {
        let failed = |error: String| api::ReceiveFailure {
            provider_document_id: id.clone(),
            error,
        };
        match inbox.take_up(&id).await {
            Ok(Taken::Finished(document)) => response.documents.push(document),
            Ok(Taken::Settled) => {}
            Ok(Taken::Busy) => continue,
            Err(error) => {
                response.failures.push(failed(error));
                continue;
            }
        }
        if let Err(failure) = sapi.acknowledge(&channel.participant_id, &id).await {
            response.failures.push(failed(failure.message));
        }
    }
    Ok(response)
}

/// What a receive did with one listed document.
enum Taken {
    /// Finished now.
    Finished(api::ReceivedDocument),
    /// Finished before; only the acknowledgement may be missing.
    Settled,
    /// Another receive is finishing it.
    Busy,
}

/// One receive on a channel.
struct Inbox<'a> {
    db: &'a DatabaseContext,
    indexer: &'a mpsc::Sender<IndexCommand>,
    writer: &'a xml::Writer,
    /// Mappings whose tables the writer may import into.
    importable: &'a BTreeSet<String>,
    profile: &'a str,
    schema_id: i64,
    channel: &'a Channel,
    sapi: Sapi<'a>,
    archive: bool,
    /// The writer may insert into the legal archive.
    may_archive: bool,
}

impl Inbox<'_> {
    async fn progress(&self, id: &str) -> Result<Progress, Status> {
        let mut connection = self.db.acquire().await.map_err(crate::error::internal)?;
        storage::received_progress(&mut connection, self.channel.id, id).await
    }

    /// Keeps a document unless it is kept, then finishes it unless it is
    /// finished.
    async fn take_up(&self, id: &str) -> Result<Taken, String> {
        let message = |status: Status| status.message().to_string();
        let kept = match self.progress(id).await.map_err(message)? {
            Progress::Settled => return Ok(Taken::Settled),
            Progress::Kept(kept) => kept,
            Progress::New => {
                let (metadata, xml) = self
                    .sapi
                    .fetch(&self.channel.participant_id, id)
                    .await
                    .map_err(|failure| failure.message)?;
                let mut connection = self
                    .db
                    .acquire()
                    .await
                    .map_err(|error| message(crate::error::internal(error)))?;
                let received = NewReceived {
                    schema_id: self.schema_id,
                    channel_id: self.channel.id,
                    provider_document_id: id,
                    metadata: &metadata,
                    xml: &xml,
                    archive: self.archive,
                };
                storage::keep_received(&mut connection, received)
                    .await
                    .map_err(message)?;
                drop(connection);
                // A receive running at the same time may have kept it first.
                match self.progress(id).await.map_err(message)? {
                    Progress::Kept(kept) => kept,
                    Progress::Settled => return Ok(Taken::Settled),
                    Progress::New => return Err("the received document was not kept".into()),
                }
            }
        };
        match self.finish(kept).await.map_err(message)? {
            Some(document) => Ok(Taken::Finished(document)),
            None => match self.progress(id).await.map_err(message)? {
                Progress::Settled => Ok(Taken::Settled),
                _ => Ok(Taken::Busy),
            },
        }
    }

    /// Imports and archives a kept document and settles it, all in one
    /// transaction, so it is done completely or not at all. None: it is
    /// settled already or another receive holds it.
    async fn finish(&self, id: i64) -> Result<Option<api::ReceivedDocument>, Status> {
        let channel = self.channel;
        let mut tx = self.db.begin().await.map_err(crate::error::internal)?;
        // This transaction may insert owned rows while another writer deletes their owner.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(&mut *tx).await.map_err(crate::error::internal)?;
        let Some(claimed) = storage::claim_received(&mut tx, id, self.archive).await? else {
            tx.rollback().await.map_err(crate::error::internal)?;
            return Ok(None);
        };
        if claimed.archive {
            legal_archive::service::require_enabled(&mut tx, self.profile).await?;
            // Left unsettled for a receive by someone who may archive it.
            if !self.may_archive {
                return Err(crate::i18n::status(
                    tonic::Code::PermissionDenied,
                    "server-76a832c965bf",
                ));
            }
        }
        // A document that is not the channel's, or that the mappings cannot
        // read, is kept all the same, with what went wrong; a document the
        // import refuses stays in the XML import history too.
        let (kept, import_error) = match (&channel.inbound, misdirected(channel, &claimed.xml)) {
            (_, Some(error)) => (None, error),
            (None, None) => (None, String::new()),
            (Some((mapping, _)), None) => {
                match xml::service::template_for(&mut tx, self.schema_id, mapping, &claimed.xml)
                    .await
                {
                    Ok(template) if !self.importable.contains(&template.name) => (
                        None,
                        format!(
                            "the document is read by the mapping '{}', whose tables you may not import into",
                            template.name
                        ),
                    ),
                    Ok(template) => {
                        let kept = xml::service::import_kept_on(
                            self.db,
                            &mut tx,
                            self.indexer,
                            self.writer,
                            self.profile,
                            &template,
                            &claimed.xml,
                        )
                        .await?;
                        let error = kept.error.clone();
                        (Some(kept), error)
                    }
                    Err(status) if status.code() == tonic::Code::Internal => return Err(status),
                    Err(status) => (None, status.message().to_string()),
                }
            }
        };
        let import_id = kept.as_ref().map(|kept| kept.import_id);
        let pending = kept.and_then(|kept| kept.pending);
        let record_id = pending.as_ref().map(|pending| pending.record_id());
        let archive_id = if claimed.archive {
            let document_id = claimed.metadata["documentId"]
                .as_str()
                .unwrap_or(&claimed.provider_document_id);
            Some(
                legal_archive::service::store_on(
                    &mut tx,
                    self.schema_id,
                    legal_archive::service::Store {
                        kind: legal_archive::EntryKind::Xml,
                        title: format!("{} {document_id}", channel.name),
                        media_type: "application/xml".into(),
                        content: claimed.xml.clone().into_bytes(),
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
                            "provider_document_id": claimed.provider_document_id,
                            "routing": claimed.metadata,
                            "import_error": import_error,
                        }),
                        archived_by: Some(self.writer.actor),
                    },
                )
                .await?,
            )
        } else {
            None
        };
        storage::settle_received(
            &mut tx,
            storage::Settled {
                id,
                import_id,
                record_id,
                import_error: &import_error,
                archive_id,
            },
        )
        .await?;
        let (document, _) = storage::received_with_xml(&mut tx, channel, id)
            .await?
            .ok_or_else(|| crate::error::internal("the received document is missing"))?;
        tx.commit().await.map_err(crate::error::database)?;
        if let Some(pending) = pending {
            pending.notify(self.indexer, self.profile);
        }
        Ok(Some(document))
    }
}

/// Why a received document is not for the channel: it is addressed to
/// another participant. None when it is the channel's, or cannot be read,
/// which the import reports.
fn misdirected(channel: &Channel, xml: &str) -> Option<String> {
    let document = xml::parse(xml).ok()?;
    match sapi::participant(&document, "AccountingCustomerParty") {
        Ok(receiver) if receiver.eq_ignore_ascii_case(&channel.participant_id) => None,
        Ok(receiver) => Some(format!(
            "the document is addressed to {receiver}, but the channel receives for {}",
            channel.participant_id
        )),
        Err(error) => Some(format!("the document names no receiver: {error}")),
    }
}

/// Documents in a page unless the request asks for fewer; never more than
/// the maximum.
const RECEIVED_PAGE: i64 = 50;
const RECEIVED_PAGE_MAX: i64 = 200;

pub(crate) async fn list_received(
    db: &DatabaseContext,
    request: &api::ListReceivedDocumentsRequest,
) -> Result<api::ListReceivedDocumentsResponse, Status> {
    let limit = match i64::from(request.page_size) {
        size if size <= 0 => RECEIVED_PAGE,
        size => size.min(RECEIVED_PAGE_MAX),
    };
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let channel = storage::load_channel(&mut tx, schema_id, &request.channel).await?;
    let before = (request.before_id > 0).then_some(request.before_id);
    let mut documents = storage::received_page(&mut tx, &channel, before, limit + 1).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    let next_before_id = if documents.len() as i64 > limit {
        documents.truncate(limit as usize);
        documents
            .last()
            .map(|document| document.id)
            .unwrap_or_default()
    } else {
        0
    };
    Ok(api::ListReceivedDocumentsResponse {
        documents,
        next_before_id,
    })
}

pub(crate) async fn get_received(
    db: &DatabaseContext,
    request: &api::GetReceivedDocumentRequest,
) -> Result<api::GetReceivedDocumentResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let channel = storage::load_channel(&mut tx, schema_id, &request.channel).await?;
    let found = storage::received_with_xml(&mut tx, &channel, request.id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    let (document, xml) =
        found.ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5e2a9c7d1b84"))?;
    Ok(api::GetReceivedDocumentResponse {
        document: Some(document),
        xml,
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

//! What the module does, independent of transport.

use common::proto::kompress::document_data::DocumentRevisionRequest;
use common::proto::kompress::einvoicing as api;
use jiff::civil::Date;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::format::{Checked, Format, Issue, Severity};
use super::protocol::Protocol;
use super::postman::routing;
use super::storage::{
    self, BeginDelivery, Channel, DeliveryStatus, FinishDelivery, StandaloneDispatch,
};
use super::{invalid_channel, postman, review, sending, transport};
use crate::auth::rbac;
use crate::db::DatabaseContext;
use crate::documents::{self, DocumentState};
use crate::modules::{legal_archive, xml};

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

#[derive(Clone, Copy, PartialEq, Eq)]
enum DocumentSource {
    Draft,
    Issued(Option<jiff::Timestamp>),
    Standalone,
}

struct Prepared {
    schema_id: i64,
    channel: Option<Channel>,
    /// The table of the sent record.
    table_id: i64,
    source_table_ids: Vec<i64>,
    record_id: i64,
    xml: String,
    checked: Checked,
    evidence: review::Evidence,
    issued_validation: Option<super::local_validation::Report>,
    already_sent: bool,
    sending_state: api::InvoiceSendingState,
    review_sha256: String,
    source: DocumentSource,
}

impl Prepared {
    fn same_submission(&self, other: &Self) -> bool {
        self.channel == other.channel && self.schema_id == other.schema_id
            && self.table_id == other.table_id && self.record_id == other.record_id
            && self.source_table_ids == other.source_table_ids
            && self.source == other.source && self.xml == other.xml
            && self.evidence == other.evidence && self.review_sha256 == other.review_sha256
    }

    fn response(&self) -> api::CheckDocumentResponse {
        let mut response = api::CheckDocumentResponse {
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
            can_send: self.checked.can_send() && (self.source != DocumentSource::Draft
                || self.channel.as_ref().is_some_and(|channel| ready(channel).is_ok())),
            already_sent: self.already_sent,
            review_sha256: self.review_sha256.clone(),
            official_validation: self.checked.official.as_ref().map(|report| report.to_proto()),
            issued_official_validation: self.issued_validation.as_ref().map(|report| report.to_proto()),
            correction: self.evidence.correction.as_ref().map(|correction| correction.to_proto()),
            requires_provider_validation: self.channel.as_ref()
                .is_some_and(|channel| channel.protocol.postman().is_some()),
            provider_findings_omitted: 0,
            sending_state: self.sending_state.into(),
            provider_check: api::ProviderCheck::Unspecified.into(),
        };
        if let Some(channel) = &self.channel && channel.disabled {
            response.can_send = false;
            response.issues.push(Issue {
                severity: if self.source == DocumentSource::Draft { Severity::Warning } else { Severity::Error },
                path: channel.name.clone(),
                message: crate::i18n::text("server-postman-disabled"),
            }.to_proto());
        }
        // Only a draft can still be issued for download. A standalone
        // correction review authorizes submission, never issuance.
        if self.checked.requires_provider && let Some(channel) = &self.channel
            && channel.protocol == Protocol::HttpPost
        {
            response.can_send = false;
            response.issues.push(Issue {
                severity: if self.source == DocumentSource::Draft && !self.review_sha256.is_empty() {
                    Severity::Warning
                } else {
                    Severity::Error
                },
                path: channel.name.clone(),
                message: crate::i18n::text("server-invoice-provider-required"),
            }.to_proto());
        }
        response
    }
}

#[test]
fn provider_validation_follows_the_prepared_channel_for_drafts_and_issues() {
    let mut prepared = Prepared {
        schema_id: 1, table_id: 2, source_table_ids: vec![2], record_id: 3,
        channel: Some(Channel {
            credit: None,
            id: 4, name: "Invoices".into(), format: "BIS".into(), mapping: "UBL".into(), table_id: 2,
            endpoint: "https://sender.invalid".into(), headers: Default::default(), protocol: Protocol::SapiSk,
            credentials: Default::default(), participant_id: "0245:1234567890".into(),
            disabled: false,
        }),
        xml: "<Invoice/>".into(),
        checked: Checked { issues: vec![], due_date: None, requires_provider: true, official: None },
        evidence: Default::default(), issued_validation: None, already_sent: false,
        sending_state: api::InvoiceSendingState::NotSent, review_sha256: "draft".into(),
        source: DocumentSource::Draft,
    };
    assert!(prepared.response().requires_provider_validation);
    prepared.review_sha256.clear();
    prepared.source = DocumentSource::Issued(Some(jiff::Timestamp::now()));
    assert!(prepared.response().requires_provider_validation);
    prepared.channel.as_mut().unwrap().protocol = Protocol::Ipostar;
    assert!(prepared.response().requires_provider_validation);
    prepared.channel.as_mut().unwrap().disabled = true;
    assert!(!prepared.response().can_send);
    prepared.channel.as_mut().unwrap().disabled = false;
    prepared.channel.as_mut().unwrap().protocol = Protocol::HttpPost;
    assert!(!prepared.response().requires_provider_validation);
    prepared.channel = None;
    assert!(!prepared.response().requires_provider_validation);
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
        let source_table_ids: Vec<_> = snapshot.source_records.iter().map(|source| source.table_def_id)
            .collect::<std::collections::BTreeSet<_>>().into_iter().collect();
        let record_id = source.record_id;
        let schema_id = snapshot.schema_id;
        if snapshot.state == DocumentState::Finalized {
            let saved = saved.ok_or_else(|| xml::invalid_document("this revision has no issued XML"))?;
            if channel_name != saved.channel {
                return Err(invalid_channel("the channel does not match the issued invoice"));
            }
            let issued_validation = super::local_validation::Report::issued(
                &saved.xml_sha256, saved.validation.as_deref(), saved.validation_sha256.as_deref(),
            )?;
            let superseded = snapshot.history.iter()
                .any(|edition| edition.finalized && edition.last_revision > snapshot.version_number);
            if operation == Operation::Send {
                storage::lock_deliveries(tx, schema_id, table_id, record_id).await?;
            }
            let sending = sending::of(tx, sending::Edition {
                schema_id, table_id, record_id, revision, xml_sha256: &saved.xml_sha256, latest: !superseded,
            }).await?;
            let sending_at = (!sending.blocked).then(jiff::Timestamp::now);
            // Viewing an issue requires only the original source grants. Its
            // bytes survive a disabled module, deleted channel or new routing.
            let modules = crate::capabilities::for_profile_on(tx, profile).await?;
            let channel = match storage::find_channel(tx, schema_id, channel_name).await? {
                Some(channel) => Some(channel.for_document(tx, &snapshot).await?),
                None => None,
            };
            let (mut checked, evidence) = if modules.contains(super::ID) && modules.contains(xml::ID)
                && let Some(channel) = &channel
                && saved.routed_to(channel)?
            {
                let (_, format) = storage::load_format(tx, &channel.format).await?;
                let (mut checked, document) = review::validate(channel, &format, &saved.xml, today, sending_at)?;
                let evidence = review::evidence(tx, review::Sources {
                    schema_id, table_id, record_id, tables: &source_table_ids,
                }, &document, &saved.xml, &mut checked, Some(&saved),
                    review::Records::Snapshot(&channel.mapping, &snapshot.source_records)).await?;
                (checked, evidence)
            } else {
                let message = "the issued invoice's delivery channel was removed or changed";
                if operation == Operation::Send {
                    return Err(invalid_channel(message));
                }
                let checked = Checked {
                    issues: vec![Issue {
                        severity: Severity::Error,
                        path: channel_name.to_string(),
                        message: message.to_string(),
                    }],
                    due_date: None,
                    official: None,
                    requires_provider: false,
                };
                (checked, review::Evidence { correction: saved.saved_correction()?, ..Default::default() })
            };
            if superseded {
                checked.issues.push(Issue {
                    severity: Severity::Error,
                    path: channel_name.to_string(),
                    message: "A newer issue exists. Select the latest issued invoice to send it.".into(),
                });
            } else if sending.newer_draft {
                checked.issues.push(Issue {
                    severity: Severity::Error,
                    path: channel_name.to_string(),
                    message: crate::i18n::text("server-invoice-newer-draft"),
                });
            }
            if let Some(channel) = &channel {
                delivery_readiness(channel, &mut checked, Severity::Error);
            }
            return Ok(Prepared {
                schema_id, channel, table_id, source_table_ids, record_id, xml: saved.xml, checked,
                already_sent: sending.blocked, sending_state: sending.state,
                review_sha256: String::new(), source: DocumentSource::Issued(snapshot.finalized_at), issued_validation, evidence,
            });
        }
        if operation == Operation::Send {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-document-finalize-first"));
        }
        require_enabled(tx, profile).await?;
        let channel = storage::load_channel(tx, schema_id, channel_name).await?.for_document(tx, &snapshot).await?;
        let (_, format) = storage::load_format(tx, &channel.format).await?;
        let mut preview = review::preview(tx, &snapshot, &channel, &format, today, Some(jiff::Timestamp::now())).await?;
        delivery_readiness(&channel, &mut preview.checked, Severity::Warning);
        let sending = sending::of(tx, sending::Edition {
            schema_id, table_id, record_id, revision, xml_sha256: &preview.invoice.xml_sha256, latest: true,
        }).await?;
        return Ok(Prepared {
            schema_id, channel: Some(channel), table_id, source_table_ids, record_id, xml: preview.invoice.xml,
            checked: preview.checked, already_sent: sending.blocked, sending_state: sending.state,
            review_sha256: preview.review_sha256, source: DocumentSource::Draft,
            issued_validation: None, evidence: preview.evidence,
        });
    }
    let schema_id = require_enabled(tx, profile).await?;
    let channel = storage::load_channel(tx, schema_id, channel_name).await?;
    storage::require_standalone(tx, schema_id, channel.table_id).await?;
    let (_, format) = storage::load_format(tx, &channel.format).await?;
    let (_, template) = xml::service::mapping_on(tx, schema_id, &channel.mapping).await?;
    let source_table_ids: Vec<_> = template.scopes.iter().flat_map(|scope| {
        std::iter::once(scope.table_id).chain(scope.linked.iter().map(|(_, table)| table.id))
    }).collect::<std::collections::BTreeSet<_>>().into_iter().collect();
    let (xml, table_id) = xml::service::export_template_on(tx, schema_id, &template, record_id).await?;
    if operation == Operation::Send {
        storage::lock_deliveries(tx, schema_id, table_id, record_id).await?;
    }
    let dispatch = storage::standalone_dispatch(tx, schema_id, &channel, record_id, &xml).await?;
    let sending_at = (dispatch == StandaloneDispatch::Ready).then(jiff::Timestamp::now);
    let (mut checked, document) = review::validate(&channel, &format, &xml, today, sending_at)?;
    let evidence = review::evidence(tx, review::Sources {
        schema_id, table_id, record_id, tables: &source_table_ids,
    }, &document, &xml, &mut checked, None, review::Records::Live(&template)).await?;
    delivery_readiness(&channel, &mut checked, Severity::Error);
    if dispatch == StandaloneDispatch::Unresolved {
        checked.issues.push(unresolved_delivery(&channel));
    }
    let review_sha256 = evidence.standalone_review(schema_id, record_id, &channel, &format, &xml, &checked)?;
    Ok(Prepared {
        schema_id,
        channel: Some(channel),
        table_id,
        source_table_ids,
        record_id,
        xml,
        checked,
        evidence,
        issued_validation: None,
        already_sent: dispatch != StandaloneDispatch::Ready,
        sending_state: api::InvoiceSendingState::Unspecified,
        review_sha256,
        source: DocumentSource::Standalone,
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
    let mut prepared = prepare(&mut tx, &request.profile_name, &request.channel, request.record_id,
        request.document_revision.as_ref(), Operation::Check, today).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    if prepared.checked.requires_provider {
        prepared.checked.official = super::LocalValidators::load(db).await.validate(&prepared.xml).await;
    }
    Ok(prepared.response())
}

async fn prepare_send(
    db: &DatabaseContext,
    request: &api::SendDocumentRequest,
    today: Date,
) -> Result<(Transaction<'static, Postgres>, Prepared), Status> {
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
    Ok((tx, prepared))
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
    let blocked = |check: &api::CheckDocumentResponse| {
        !check.can_send || (check.already_sent && (!request.resend || request.document_revision.is_some()))
    };
    let unsent = |check| api::SendDocumentResponse { check: Some(check), delivery: None, archive_id: None };
    let (mut tx, prepared) = prepare_send(db, request, today).await?;
    let mut check = prepared.response();
    // Both directions matter. A live correction could have been replaced
    // with an ordinary invoice after review, or the other way round.
    if request.correction_review_sha256 != prepared.review_sha256 {
        check.can_send = false;
        check.issues.push(Issue {
            severity: Severity::Error,
            path: "cbc:InvoiceTypeCode".into(),
            message: crate::i18n::text("server-correction-review"),
        }.to_proto());
    }
    if blocked(&check) {
        return Ok(unsent(check));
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
        Protocol::SapiSk | Protocol::Ipostar => {
            let created = match prepared.source {
                DocumentSource::Issued(Some(issued_at)) => issued_at,
                _ => jiff::Timestamp::now(),
            }.round(jiff::Unit::Millisecond).map_err(crate::error::internal)?;
            let metadata = routing::Metadata::for_sender(
                &xml::parse(&prepared.xml)?, created, &channel.participant_id,
            ).map_err(xml::invalid_document)?;
            // Do not hold a run lock or database connection across a remote
            // check. Re-read under lock before reserving this exact submission.
            tx.rollback().await.map_err(crate::error::internal)?;
            let (provider, sandbox) = postman::connect(db, &request.profile_name, prepared.schema_id, channel).await?;
            let validation = routing::validate(&provider, &metadata.sender_participant_id, &prepared.xml).await?;
            let apply_validation = |check: &mut api::CheckDocumentResponse| {
                check.can_send &= validation.accepted;
                check.issues.extend(validation.issues.iter().map(Issue::to_proto));
                check.provider_findings_omitted = validation.omitted;
            };
            if !validation.accepted {
                apply_validation(&mut check);
                return Ok(unsent(check));
            }
            drop(check);
            let (locked, current) = prepare_send(db, request, today).await?;
            if !prepared.same_submission(&current) {
                return Err(crate::i18n::status(tonic::Code::Aborted, "server-invoice-provider-changed"));
            }
            tx = locked;
            check = current.response();
            drop(current);
            apply_validation(&mut check);
            if blocked(&check) {
                return Ok(unsent(check));
            }
            let submission = provider.submission(&metadata, &prepared.xml);
            Outgoing::Postman(provider, metadata, submission, sandbox)
        }
    };
    let request_sha256 = match &outgoing {
        Outgoing::HttpPost => document_sha256.clone(),
        Outgoing::Postman(_, _, body, _) => crate::digest::sha256_hex(body.as_bytes()),
    };
    // Bound the entire call, including OAuth, to less than the time before
    // pending attempts can be reconciled. The same budget protects key expiry.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(600);
    // The exact document is kept before it leaves.
    let reservation = storage::begin_delivery(
        &mut tx,
        BeginDelivery {
            channel,
            record_id,
            schema_id: prepared.schema_id,
            table_id: prepared.table_id,
            source_table_ids: &prepared.source_table_ids,
            evidence: prepared.evidence,
            request_sha256: &request_sha256,
            revision: request.document_revision.as_ref(),
            xml: &prepared.xml,
            document_sha256: &document_sha256,
            archive_requested: request.archive,
        },
    )
    .await?;
    let Some(storage::Reservation { id, key, retry }) = reservation else {
        check.already_sent = true;
        if request.document_revision.is_none() {
            check.can_send = false;
            check.issues.push(unresolved_delivery(channel).to_proto());
        }
        return Ok(unsent(check));
    };
    if let Some(revision) = &request.document_revision {
        sending::locks::reserve(&mut tx, revision, key, actor).await?;
    }
    crate::modules::vat::commit(tx, actor).await?;
    let call = async {
        match outgoing {
            Outgoing::HttpPost => {
                if tokio::time::Instant::now() >= deadline {
                    return transport::Outcome {
                        status: DeliveryStatus::Rejected, http_status: 0,
                        tracking: None,
                        response: "Submission time limit reached".into(), provider_document_id: String::new(),
                    };
                }
                transport::post(&channel.endpoint, &channel.headers, prepared.xml.clone()).await
            }
            Outgoing::Postman(provider, metadata, submission, sandbox) => {
                postman::initial(provider.send(&metadata, &submission, key, deadline).await, sandbox)
            }
        }
    };
    let mut outcome = tokio::time::timeout_at(deadline, call).await.unwrap_or_else(|_| transport::Outcome {
        status: DeliveryStatus::Failed,
        http_status: 0,
        provider_document_id: String::new(),
        response: "Submission timed out".into(),
        tracking: None,
    });
    // An authentication or validation error on a retry cannot disprove
    // acceptance of the earlier attempt.
    if retry && outcome.status == DeliveryStatus::Rejected && outcome.http_status != 202 {
        outcome.status = DeliveryStatus::Unconfirmed;
    }
    // A failed HTTP exchange cannot prove the receiver did not get the
    // invoice. Only a provider can replay the same request under a durable key.
    if request.document_revision.is_some() && channel.protocol == Protocol::HttpPost
        && outcome.status == DeliveryStatus::Failed
    {
        outcome.status = DeliveryStatus::Unconfirmed;
    }
    // Persist the external outcome before any archive or response work.
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    storage::finish_delivery(
        &mut tx,
        FinishDelivery {
            id,
            status: outcome.status,
            http_status: outcome.http_status,
            response: &outcome.response,
            provider_document_id: &outcome.provider_document_id,
        },
    )
    .await?;
    sending::locks::resolve(&mut tx, id).await?;
    tx.commit().await.map_err(crate::error::database)?;
    if let Some(tracking) = outcome.tracking
        && let Err(error) = postman::record(db, prepared.schema_id, id, tracking).await
    {
        tracing::warn!(id, code = ?error.code(), "Provider tracking awaits refresh");
    }
    if request.archive && outcome.status == DeliveryStatus::Accepted
        && let Err(error) = super::archive::archive_delivery(db, &request.profile_name, id, actor).await
    {
        tracing::warn!(id, code = ?error.code(), "Accepted invoice awaits archival");
    }
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    let delivery = storage::deliveries(&mut connection, channel, Some(record_id))
        .await?
        .into_iter()
        .find(|delivery| delivery.id == id)
        .ok_or_else(|| crate::error::internal("the recorded delivery is missing"))?;
    let archive_id = delivery.archive_id;
    Ok(api::SendDocumentResponse {
        check: Some(check),
        delivery: Some(delivery),
        archive_id,
    })
}

/// A decision checked against the delivery it settles, whose row it locks.
struct Decision {
    schema: i64,
    channel: Channel,
    record_id: i64,
    xml: String,
    protocol: Protocol,
    status: String,
    resolution: DeliveryStatus,
    evidence: String,
    provider_id: String,
    /// The provider accepted the upload before. Only its report can settle it.
    tracked: bool,
}

fn stale_decision() -> Status {
    crate::i18n::status(tonic::Code::FailedPrecondition, "server-delivery-reconciliation-stale")
}

impl Decision {
    async fn read(
        tx: &mut Transaction<'_, Postgres>,
        input: &api::ReconcileDeliveryRequest,
    ) -> Result<Self, Status> {
        let invalid = || crate::i18n::status(tonic::Code::InvalidArgument, "server-delivery-reconciliation-invalid");
        let resolution = match api::DeliveryResolution::try_from(input.resolution) {
            Ok(api::DeliveryResolution::Accepted) => DeliveryStatus::Accepted,
            Ok(api::DeliveryResolution::NotAccepted) => DeliveryStatus::Rejected,
            _ => return Err(invalid()),
        };
        let evidence = input.evidence.trim();
        let provider_id = input.provider_document_id.trim();
        if evidence.is_empty() || evidence.chars().count() > 2000 || provider_id.chars().count() > 512
            || evidence.contains('\0') || provider_id.contains('\0')
        {
            return Err(invalid());
        }
        let schema = require_enabled(tx, &input.profile_name).await?;
        let (name, record_id, xml, protocol, status) = sqlx::query_as::<_, (String, i64, String, String, String)>(
            "SELECT channel.name, delivery.record_id, delivery.xml, delivery.route->>'protocol', delivery.status
             FROM einvoicing_deliveries delivery
             JOIN einvoicing_channels channel ON channel.id = delivery.channel_id AND channel.schema_id = delivery.schema_id
             WHERE delivery.schema_id = $1 AND delivery.id = $2 FOR UPDATE OF delivery",
        )
        .bind(schema).bind(input.delivery_id)
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(super::archive::delivery_not_found)?;
        let channel = storage::load_channel(tx, schema, &name).await?;
        let delivery = storage::deliveries(tx, &channel, Some(record_id)).await?
            .into_iter().find(|row| row.id == input.delivery_id).ok_or_else(stale_decision)?;
        if !delivery.can_reconcile || delivery.status != input.expected_status
            || delivery.document_sha256 != input.document_sha256
        {
            return Err(stale_decision());
        }
        // An accepted upload can only be released, and a contradicted release
        // can only be taken back.
        let accepted = delivery.status() == api::DeliveryStatus::Accepted;
        let contradicted = delivery.reconciliation.as_ref().is_some_and(|earlier| earlier.contradicted);
        if (accepted && resolution == DeliveryStatus::Accepted) || (contradicted && resolution != DeliveryStatus::Accepted) {
            return Err(invalid());
        }
        // Keep every decision made about this delivery.
        let evidence = match &delivery.reconciliation {
            Some(earlier) => format!("{evidence}\n\n{} {}: {}", earlier.decided_at, earlier.decided_by, earlier.evidence),
            None => evidence.to_string(),
        };
        if crate::digest::sha256_hex(xml.as_bytes()) != delivery.document_sha256 {
            return Err(crate::error::data_loss("Delivered invoice XML digest mismatch"));
        }
        let protocol = Protocol::parse(&protocol)?;
        if (!delivery.provider_document_id.is_empty() && provider_id != delivery.provider_document_id)
            || (resolution == DeliveryStatus::Accepted && protocol.postman().is_some()
                && provider_id.is_empty())
        {
            return Err(invalid());
        }
        Ok(Self {
            schema, channel, record_id, xml, protocol, status, resolution, evidence,
            provider_id: provider_id.to_string(), tracked: accepted || contradicted,
        })
    }

    async fn record(
        self,
        mut tx: Transaction<'_, Postgres>,
        input: &api::ReconcileDeliveryRequest,
        actor: Uuid,
    ) -> Result<api::Delivery, Status> {
        let updated = sqlx::query(
            "UPDATE einvoicing_deliveries
             SET previous_status = status, status = $3, resolution_evidence = $4, resolved_by = $5,
                 resolved_at = clock_timestamp(), provider_document_id = $6
             WHERE schema_id = $1 AND id = $2 AND NOT retried AND status = $7 AND document_sha256 = $8",
        )
        .bind(self.schema).bind(input.delivery_id).bind(self.resolution.as_str()).bind(self.evidence).bind(actor)
        .bind(self.provider_id).bind(DeliveryStatus::parse(&self.status)?.as_str()).bind(&input.document_sha256)
        .execute(&mut *tx).await.map_err(crate::error::database)?;
        if updated.rows_affected() != 1 {
            return Err(stale_decision());
        }
        sending::locks::resolve(&mut tx, input.delivery_id).await?;
        let updated = storage::deliveries(&mut tx, &self.channel, Some(self.record_id)).await?
            .into_iter().find(|row| row.id == input.delivery_id).ok_or_else(stale_decision)?;
        tx.commit().await.map_err(crate::error::database)?;
        Ok(updated)
    }
}

/// Only provider evidence can close a submission whose outcome is unknown, or
/// release an invoice whose accepted upload finally failed.
/// Lock the same row a retry would claim. This operation never sends XML.
pub(crate) async fn reconcile_delivery(
    db: &DatabaseContext,
    input: &api::ReconcileDeliveryRequest,
    actor: Uuid,
) -> Result<api::Delivery, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let decision = Decision::read(&mut tx, input).await?;
    if decision.tracked {
        tx.rollback().await.map_err(crate::error::internal)?;
        let upload = postman::tracked(db, &input.profile_name, input.delivery_id).await?;
        let report = upload.ask(db, &input.profile_name).await?;
        return settle_tracked(db, input, actor, &upload, report).await;
    }
    if decision.protocol == Protocol::Ipostar && decision.resolution == DeliveryStatus::Accepted {
        tx.rollback().await.map_err(crate::error::internal)?;
        let report = postman::verify_submission(
            db, &input.profile_name, decision.schema, &decision.channel, &decision.provider_id, &decision.xml,
        ).await?;
        tx = db.begin().await.map_err(crate::error::internal)?;
        if require_enabled(&mut tx, &input.profile_name).await? != decision.schema {
            return Err(stale_decision());
        }
        storage::lock_receiver(&mut tx, decision.schema, &decision.channel).await?;
        report.save(&mut tx, input.delivery_id).await?;
    }
    decision.record(tx, input, actor).await
}

/// The stored report may be old. Decide only on the one just given by the
/// provider, and keep it even when it speaks against the decision.
pub(super) async fn settle_tracked(
    db: &DatabaseContext,
    input: &api::ReconcileDeliveryRequest,
    actor: Uuid,
    upload: &postman::Tracked,
    report: postman::Report,
) -> Result<api::Delivery, Status> {
    let (mut tx, progress) = upload.attach(db, &input.profile_name, report).await?;
    let release = input.resolution() == api::DeliveryResolution::NotAccepted;
    if release != (progress == postman::Progress::Undelivered) {
        tx.commit().await.map_err(crate::error::database)?;
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-delivery-outcome-changed"));
    }
    Decision::read(&mut tx, input).await?.record(tx, input, actor).await
}

/// How a checked document goes out, once nothing it needs is missing.
enum Outgoing<'a> {
    HttpPost,
    Postman(digital_postman::Provider<'a>, routing::Metadata, String, Option<bool>),
}

fn unresolved_delivery(channel: &Channel) -> Issue {
    Issue {
        severity: Severity::Error,
        path: channel.name.clone(),
        message: crate::i18n::text("server-delivery-unresolved"),
    }
}

/// A draft with valid XML can still be issued for download.
fn delivery_readiness(channel: &Channel, checked: &mut Checked, severity: Severity) {
    let Err(problem) = ready(channel) else { return };
    checked.issues.push(Issue {
        severity,
        path: channel.name.clone(),
        message: problem.message().into(),
    });
}

/// Check configuration independently of activation so disabled channels can be tested.
pub(super) fn ready(channel: &Channel) -> Result<(), Status> {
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
    for &name in channel.protocol.credentials() {
        if channel.credentials.get(name).is_none_or(String::is_empty) {
            return Err(super::credential_missing(name));
        }
    }
    Ok(())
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
    let (schema, channel) = load_channel(db, profile, channel).await?;
    postman::test(db, schema, &channel).await
}

/// Keep the provider payload before parsing. Acknowledge it only after
/// the review data or error and any requested original archive have committed.
pub(crate) async fn receive_documents(
    db: &DatabaseContext,
    actor: Uuid,
    may_archive: bool,
    request: &api::ReceiveDocumentsRequest,
) -> Result<api::ReceiveDocumentsResponse, Status> {
    let profile = request.profile_name.as_str();
    if request.archive {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        legal_archive::service::require_enabled(&mut connection, profile).await?;
    }
    let (schema_id, channel) = load_channel(db, profile, &request.channel).await?;
    if channel.protocol.postman().is_none() {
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
    postman::inbox::receive(db, actor, may_archive, request, schema_id, &channel).await
}

/// Documents in a page unless the request asks for fewer; never more than
/// the maximum.
const RECEIVED_PAGE: i64 = 50;
const RECEIVED_PAGE_MAX: i64 = 200;

fn received_page_size(page_size: i32) -> i64 {
    match i64::from(page_size) {
        size if size <= 0 => RECEIVED_PAGE,
        size => size.min(RECEIVED_PAGE_MAX),
    }
}

pub(crate) async fn list_received(
    db: &DatabaseContext,
    request: &api::ListReceivedDocumentsRequest,
) -> Result<api::ListReceivedDocumentsResponse, Status> {
    let limit = received_page_size(request.page_size);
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
    let mut detail = found.ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-5e2a9c7d1b84"))?;
    if let Some(document) = &mut detail.document
        && !document.snapshot_sha256.is_empty()
    {
        // Local advice belongs to this view. The stored review and its history
        // remain governed by the invoice calculations and participant checks.
        document.official_validation = super::LocalValidators::load(db).await.validate(&detail.xml).await
            .map(|report| report.to_proto());
    }
    Ok(detail)
}

pub(crate) async fn list_received_history(
    db: &DatabaseContext,
    request: &api::ListReceivedHistoryRequest,
) -> Result<api::ListReceivedHistoryResponse, Status> {
    let limit = received_page_size(request.page_size);
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let channel = storage::load_channel(&mut tx, schema_id, &request.channel).await?;
    let before = (request.before_revision != 0).then_some(request.before_revision);
    let mut events = storage::received_history_page(
        &mut tx, schema_id, channel.id, request.id, before, limit + 1,
    ).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    let next_before_revision = if events.len() as i64 > limit {
        events.truncate(limit as usize);
        events.last().map(|event| event.revision).unwrap_or_default()
    } else {
        0
    };
    Ok(api::ListReceivedHistoryResponse { events, next_before_revision })
}

/// The profile's schema and the tables behind its issued invoices, of the
/// given documents or all, that the role may read. Deciding grants before the
/// invoices are read keeps every filter ahead of the page limit.
async fn readable_sources(
    db: &DatabaseContext,
    role: &str,
    profile: &str,
    documents: Option<&[i64]>,
) -> Result<(i64, Vec<i64>), Status> {
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut connection, profile).await?;
    let tables = sending::source_tables(&mut connection, schema_id, documents).await?;
    drop(connection);
    let readable = rbac::guard::readable_table_definitions(db, role, &tables).await?;
    Ok((schema_id, readable.into_iter().collect()))
}

pub(super) async fn list_sendings(
    db: &DatabaseContext,
    role: &str,
    profile: &str,
    revisions: &[DocumentRevisionRequest],
) -> Result<Vec<api::InvoiceSending>, Status> {
    if revisions.iter().any(|revision| revision.profile_name != profile) {
        return Err(xml::invalid_document("select document revisions in the given profile"));
    }
    let documents: Vec<_> = revisions.iter().map(|revision| revision.document_id).collect();
    let (schema_id, readable) = readable_sources(db, role, profile, Some(&documents)).await?;
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    let sendings = sending::list(&mut connection, schema_id, &readable, revisions).await?;
    drop(connection);
    describe_sendings(db, role, profile, &sendings).await
}

/// Name the delivery behind a state only to a role that may list it.
async fn describe_sendings(
    db: &DatabaseContext,
    role: &str,
    profile: &str,
    sendings: &[sending::Sending],
) -> Result<Vec<api::InvoiceSending>, Status> {
    let ids: Vec<_> = sendings.iter().filter_map(|sending| Some(sending.delivery.as_ref()?.id)).collect();
    let sources = storage::delivery_sources(db, role, profile, &ids).await?;
    Ok(sendings.iter().map(|sending| {
        let readable = sending.delivery.as_ref()
            .is_some_and(|delivery| matches!(sources.get(&delivery.id), Some(Some(_))));
        sending.to_proto(profile, readable)
    }).collect())
}

pub(super) async fn list_needing_action(
    db: &DatabaseContext,
    role: &str,
    request: &api::ListInvoicesNeedingActionRequest,
) -> Result<api::ListInvoicesNeedingActionResponse, Status> {
    let profile = &request.profile_name;
    if request.after.as_ref().is_some_and(|after| after.profile_name != *profile) {
        return Err(xml::invalid_document("select document revisions in the given profile"));
    }
    let limit = match request.page_size {
        0 => 50,
        size => size.min(200) as usize,
    };
    let (schema_id, readable) = readable_sources(db, role, profile, None).await?;
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    let (sendings, more) = sending::needing_action(
        &mut connection, schema_id, &readable, request.source_table_name.as_deref(), request.after.as_ref(), limit,
    ).await?;
    drop(connection);
    let next = sendings.last().filter(|_| more).map(|last| DocumentRevisionRequest {
        profile_name: profile.clone(),
        document_id: last.document_id,
        expected_version_number: last.revision,
    });
    let ids: Vec<_> = sendings.iter().map(|sending| sending.document_id).collect();
    let mut documents = documents::grpc::DocumentDataServiceImpl { db_pool: db.pool().clone() }
        .documents_by_id(role, profile, &ids).await?
        .into_iter().map(|document| (document.document_id, document))
        .collect::<std::collections::HashMap<_, _>>();
    // The document is its latest issue. An unresolved outcome can belong to an
    // earlier one, which the sending names.
    let invoices = describe_sendings(db, role, profile, &sendings).await?.into_iter().zip(&sendings)
        .filter_map(|(sending, row)| Some(api::InvoiceNeedingAction {
            document: Some(documents.remove(&row.document_id)?),
            sending: Some(sending),
        }))
        .collect();
    Ok(api::ListInvoicesNeedingActionResponse { invoices, next })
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

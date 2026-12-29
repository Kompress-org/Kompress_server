//! A provider's submission response, AS4 transfer, MLS and receipt are
//! distinct facts. A settled production transfer seals the issued invoice.

use common::proto::kompress::einvoicing as api;
use digital_postman::{Direction, MlsStatus, TransferStatus};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use tonic::{Code, Status};

use super::super::storage::{self, Channel, DeliveryStatus};
use super::super::submission::Submission;
use super::super::{archive, provider_failed, service, transport};
use super::{Protocol, changed, environment, routing, wrong_account};
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::modules::xml;

mod changes;
pub(super) mod poll;
pub(super) use changes::UNSETTLED;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub(in crate::modules::einvoicing) struct Summary {
    transfer: TransferStatus,
    mls: Option<MlsStatus>,
    sandbox: bool,
    failure: Option<String>,
    mls_reason: Option<String>,
    mls_at: Option<Timestamp>,
    provider_updated_at: Option<Timestamp>,
    synced_at: Timestamp,
    receipt_received: Option<bool>,
    evidence_sha256: Option<String>,
    receipt_sha256: Option<String>,
}

impl Summary {
    fn status(&self) -> DeliveryStatus {
        match self.transfer {
            TransferStatus::Queued | TransferStatus::Sending => DeliveryStatus::Submitted,
            TransferStatus::Sent | TransferStatus::Failed if self.sandbox => DeliveryStatus::Tested,
            TransferStatus::Sent | TransferStatus::Failed => DeliveryStatus::Accepted,
            TransferStatus::Issued => DeliveryStatus::Rejected,
        }
    }

    fn to_proto(self) -> api::DeliveryTracking {
        let transfer = match self.transfer {
            TransferStatus::Queued => api::TransferStatus::Queued,
            TransferStatus::Sending => api::TransferStatus::Sending,
            TransferStatus::Sent => api::TransferStatus::Sent,
            TransferStatus::Failed => api::TransferStatus::Failed,
            TransferStatus::Issued => api::TransferStatus::Issued,
        };
        let mls = match self.mls {
            Some(MlsStatus::Accepted) => api::MlsStatus::Accepted,
            Some(MlsStatus::Rejected) => api::MlsStatus::Rejected,
            Some(MlsStatus::Simulated) => api::MlsStatus::Simulated,
            None => api::MlsStatus::Unspecified,
        };
        api::DeliveryTracking {
            transfer: transfer.into(),
            mls: mls.into(),
            environment: environment(Some(self.sandbox)).into(),
            failure: if self.transfer == TransferStatus::Issued {
                crate::i18n::text("server-postman-issued")
            } else {
                self.failure.unwrap_or_default()
            },
            mls_reason: self.mls_reason.unwrap_or_default(),
            mls_at: self.mls_at.map(|time| time.to_string()).unwrap_or_default(),
            synced_at: self.synced_at.to_string(),
            receipt_received: self.receipt_received,
            has_evidence: self.evidence_sha256.is_some(),
            has_receipt: self.receipt_sha256.is_some(),
        }
    }

    fn read(bytes: &[u8]) -> Result<Self, Status> {
        serde_json::from_slice(bytes).map_err(|_| damaged())
    }

    fn verify(&self, evidence: &str, receipt: &[u8]) -> Result<(), Status> {
        if self.evidence_sha256 != digest(evidence.as_bytes())
            || self.receipt_sha256 != digest(receipt)
        {
            return Err(damaged());
        }
        Ok(())
    }
}

fn digest(bytes: &[u8]) -> Option<String> {
    (!bytes.is_empty()).then(|| sha256_hex(bytes))
}

fn damaged() -> Status {
    crate::i18n::status(Code::DataLoss, "server-postman-evidence")
}

fn invalid_evidence() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-postman-remote-evidence")
}

fn evidence_error(failure: digital_postman::Failure) -> Status {
    use digital_postman::FailureKind;
    match failure.kind {
        FailureKind::InvalidResponse | FailureKind::InvalidEnvelope => invalid_evidence(),
        _ => provider_failed(failure),
    }
}

const SOAP: &str = "http://www.w3.org/2003/05/soap-envelope";
const EBMS: &str = "http://docs.oasis-open.org/ebxml-msg/ebms/v3.0/ns/core/200704/";

fn one_child<'a>(
    node: &'a xml::XmlElement,
    namespace: &str,
    local: &str,
) -> Result<&'a xml::XmlElement, Status> {
    let mut matches = node.children.iter().filter(|child| child.name.local == local);
    let child = matches.next().ok_or_else(invalid_evidence)?;
    if matches.next().is_some() || child.name.namespace.as_deref() != Some(namespace) {
        return Err(invalid_evidence());
    }
    Ok(child)
}

fn receipt_info(envelope: &xml::XmlElement) -> Result<&xml::XmlElement, Status> {
    if envelope.name.local != "Envelope" || envelope.name.namespace.as_deref() != Some(SOAP) {
        return Err(invalid_evidence());
    }
    let header = one_child(envelope, SOAP, "Header")?;
    let messaging = one_child(header, EBMS, "Messaging")?;
    let signal = one_child(messaging, EBMS, "SignalMessage")?;
    one_child(signal, EBMS, "Receipt")?;
    one_child(signal, EBMS, "MessageInfo")
}

/// Check the reported AS4 linkage without reserializing the signed bytes.
/// A sandbox sample may have no SOAP message identifiers.
fn receipt_bytes(input: String, evidence: &str, simulated: bool) -> Result<Vec<u8>, Status> {
    #[derive(Deserialize, Default)]
    struct Receipt {
        message_id: Option<String>,
        ref_to_message_id: Option<String>,
    }
    #[derive(Deserialize, Default)]
    struct Transmission {
        as4_message_id: Option<String>,
        // Require named fields even when this is the only link. A positional
        // JSON array must not pass as a transmission object.
        #[serde(flatten)]
        _other: serde::de::IgnoredAny,
    }
    #[derive(Deserialize)]
    struct Links {
        receipt: Receipt,
        transmission: Option<Transmission>,
    }
    let links: Links = serde_json::from_str(evidence).map_err(|_| invalid_evidence())?;
    let transmitted = links.transmission.and_then(|t| t.as4_message_id);
    if let (Some(message), Some(reference)) = (&transmitted, &links.receipt.ref_to_message_id)
        && message != reference
    {
        return Err(invalid_evidence());
    }
    let reference = links.receipt.ref_to_message_id.or(transmitted);
    if !simulated && reference.is_none() {
        return Err(invalid_evidence());
    }
    let root = xml::parse(&input).map_err(|_| invalid_evidence())?;
    let info = if simulated { None } else { Some(receipt_info(&root)?) };
    for (field, expected) in [("MessageId", links.receipt.message_id), ("RefToMessageId", reference)] {
        if expected.as_ref().is_some_and(|id| id.trim().is_empty()) {
            return Err(invalid_evidence());
        }
        let value = if let Some(info) = info {
            one_child(info, EBMS, field)?
        } else {
            // Unsigned samples can omit the SOAP envelope and either ID.
            let mut found = None;
            let mut stack = vec![&root];
            while let Some(node) = stack.pop() {
                if node.name.local == field && found.replace(node).is_some() {
                    return Err(invalid_evidence());
                }
                stack.extend(&node.children);
            }
            let Some(value) = found else { continue };
            value
        };
        let id = value.text.trim();
        if id.is_empty() || value.has_element_children() || expected.is_some_and(|known| known != id) {
            return Err(invalid_evidence());
        }
    }
    Ok(input.into_bytes())
}

pub(in crate::modules::einvoicing) fn decode(
    bytes: &[u8],
) -> Result<api::DeliveryTracking, Status> {
    Ok(Summary::read(bytes)?.to_proto())
}

pub(in crate::modules::einvoicing) fn initial(
    outcome: digital_postman::Outcome,
    sandbox: Option<bool>,
) -> transport::Outcome {
    use digital_postman::DeliveryStatus as Remote;
    let status = match outcome.status {
        Remote::Accepted if sandbox.is_none() && outcome.sandbox.is_none() => DeliveryStatus::Accepted,
        // The provider returned our exact XML for an earlier hand-over. Its
        // state is read from that document, like after any other submission.
        Remote::Accepted if outcome.transfer.is_none() && outcome.http_status == 409 => DeliveryStatus::Submitted,
        Remote::Rejected => DeliveryStatus::Rejected,
        Remote::Failed => DeliveryStatus::Failed,
        Remote::Accepted | Remote::Unconfirmed => DeliveryStatus::Unconfirmed,
    };
    let submission = Submission::of(&outcome);
    let tracking = match (sandbox, outcome.transfer) {
        (Some(sandbox), Some(transfer)) if outcome.sandbox == Some(sandbox)
            && (200..300).contains(&outcome.http_status)
            && !outcome.provider_document_id.is_empty() => Some(Summary {
            transfer,
            sandbox,
            mls: None,
            failure: None,
            mls_reason: None,
            mls_at: None,
            provider_updated_at: None,
            synced_at: Timestamp::now(),
            receipt_received: None,
            evidence_sha256: None,
            receipt_sha256: None,
        }),
        _ => None,
    };
    let response = if tracking.is_none() && status == DeliveryStatus::Unconfirmed
        && sandbox.is_some() && outcome.response.is_empty()
    {
        crate::i18n::text("server-postman-unconfirmed")
    } else {
        outcome.response
    };
    transport::Outcome {
        status: if tracking.is_some() { DeliveryStatus::Submitted } else { status },
        tracking,
        http_status: outcome.http_status,
        response: super::super::retry_message(response, outcome.retry_after_seconds),
        provider_document_id: outcome.provider_document_id,
        submission,
    }
}

pub(in crate::modules::einvoicing) struct Report {
    summary: Summary,
    evidence: String,
    receipt: Vec<u8>,
}

impl Report {
    pub(in crate::modules::einvoicing) fn status(&self) -> DeliveryStatus {
        self.summary.status()
    }

    pub(in crate::modules::einvoicing) fn sandbox(&self) -> bool {
        self.summary.sandbox
    }

    pub(in crate::modules::einvoicing) async fn save(
        &self,
        connection: &mut PgConnection,
        delivery: i64,
    ) -> Result<(), Status> {
        let summary = serde_json::to_vec(&self.summary).map_err(crate::error::internal)?;
        sqlx::query(
            "INSERT INTO einvoicing_tracking (delivery_id, summary, evidence_json, receipt_xml)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(delivery)
        .bind(summary)
        .bind(&self.evidence)
        .bind(&self.receipt)
        .execute(connection)
        .await
        .map_err(crate::error::database)?;
        Ok(())
    }
}

async fn lock_latest(
    connection: &mut PgConnection,
    schema: i64,
    delivery: i64,
) -> Result<(DeliveryStatus, Option<(i64, Vec<u8>)>), Status> {
    let status: String = sqlx::query_scalar("SELECT status FROM einvoicing_deliveries WHERE schema_id = $1 AND id = $2 FOR UPDATE")
        .bind(schema)
        .bind(delivery)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(archive::delivery_not_found)?;
    let latest = sqlx::query_as(
        "SELECT id, summary FROM einvoicing_tracking WHERE delivery_id = $1 ORDER BY id DESC LIMIT 1",
    )
    .bind(delivery).fetch_optional(connection).await.map_err(crate::error::internal)?;
    Ok((DeliveryStatus::parse(&status)?, latest))
}

/// Persist the initial observation separately from the durable submission.
/// A background check may already have recorded a newer status.
pub(in crate::modules::einvoicing) async fn record(
    db: &DatabaseContext,
    schema: i64,
    delivery: i64,
    summary: Summary,
) -> Result<(), Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    if let (DeliveryStatus::Submitted, None) = lock_latest(&mut tx, schema, delivery).await? {
        Report {
            summary,
            evidence: String::new(),
            receipt: vec![],
        }
        .save(&mut tx, delivery)
        .await?;
        storage::notify_delivery(&mut tx, delivery).await?;
    }
    tx.commit().await.map_err(crate::error::database)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::modules::einvoicing) enum Asked {
    Following,
    /// A person records the result. `tried` is a submission of a sandbox
    /// account that was activated since and is asked as a real one.
    ByHand { tried: bool },
}

/// Provider IDs are scoped to an account. Even an operator-supplied ID
/// must identify the exact stored XML before any remote data is attached.
pub(in crate::modules::einvoicing) async fn verify_submission(
    db: &DatabaseContext,
    profile: &str,
    schema: i64,
    channel: &Channel,
    id: &str,
    xml: &str,
    asked: Asked,
) -> Result<Report, Status> {
    if channel.protocol != Protocol::Ipostar || id.is_empty() {
        return Err(wrong_account());
    }
    let metadata =
        routing::Metadata::for_sender(&xml::parse(xml)?, Timestamp::now(), &channel.participant_id)
            .map_err(Status::invalid_argument)?;
    let (provider, account) = super::authenticate(db, profile, schema, channel).await?;
    let sent = provider.outgoing_xml(id).await.map_err(|failure| {
        if failure.http_status == 404 && asked != Asked::Following {
            crate::i18n::status(Code::FailedPrecondition, "server-postman-nothing-there")
        } else {
            provider_failed(failure)
        }
    })?;
    if sent != xml {
        return Err(wrong_account());
    }
    let status = provider.status(id).await.map_err(provider_failed)?;
    let sandbox = status.sandbox.ok_or_else(wrong_account)?;
    if status.id != id
        || (account != Some(sandbox) && !(sandbox && asked == Asked::ByHand { tried: true }))
        || status
            .invoice_ref
            .as_deref()
            .is_some_and(|number| number != metadata.document_id)
    {
        return Err(wrong_account());
    }
    let (evidence, receipt, received) = match fetch_evidence(&provider, id, &metadata, sandbox, status.status).await {
        Ok(files) => files,
        Err(error) => {
            tracing::warn!(id, code = ?error.code(), "Could not verify iPoštár evidence");
            (String::new(), vec![], None)
        }
    };
    let summary = Summary {
        transfer: status.status,
        mls: status.mls_status,
        sandbox,
        failure: status.error.map(transport::truncate),
        mls_reason: status.mls_reason.map(transport::truncate),
        mls_at: status.mls_at,
        provider_updated_at: status.updated_at,
        receipt_received: received,
        synced_at: Timestamp::now(),
        evidence_sha256: digest(evidence.as_bytes()),
        receipt_sha256: digest(&receipt),
    };
    Ok(Report {
        summary,
        evidence,
        receipt,
    })
}

async fn fetch_evidence(
    provider: &digital_postman::Provider<'_>,
    id: &str,
    metadata: &routing::Metadata,
    sandbox: bool,
    transfer: TransferStatus,
) -> Result<(String, Vec<u8>, Option<bool>), Status> {
    let evidence = provider
        .evidence(Direction::Outgoing, id)
        .await
        .map_err(evidence_error)?;
    if evidence.simulated != Some(sandbox)
        || !evidence
            .sender_id
            .eq_ignore_ascii_case(&metadata.sender_participant_id)
        || !evidence
            .receiver_id
            .eq_ignore_ascii_case(&metadata.receiver_participant_id)
    {
        return Err(invalid_evidence());
    }
    let receipt = if transfer != TransferStatus::Failed && evidence.receipt_xml_available {
        receipt_bytes(
            provider.receipt(id).await.map_err(evidence_error)?,
            &evidence.raw,
            sandbox,
        )?
    } else {
        vec![]
    };
    Ok((evidence.raw, receipt, evidence.receipt_received))
}

#[derive(sqlx::FromRow)]
struct Target {
    channel: String,
    record_id: i64,
    xml: String,
    document_sha256: String,
    provider_document_id: String,
    previous: Option<i64>,
    pending_change: Option<Vec<u8>>,
}

pub(in crate::modules::einvoicing) async fn sync(
    db: &DatabaseContext,
    profile: &str,
    delivery: i64,
) -> Result<api::Delivery, Status> {
    let step = db.setup_pause.step().await;
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema = service::require_enabled(&mut tx, profile).await?;
    let target = sqlx::query_as::<_, Target>(
        "SELECT c.name AS channel, d.record_id, d.xml, d.document_sha256, d.provider_document_id, d.pending_change,
                (SELECT MAX(id) FROM einvoicing_tracking WHERE delivery_id = d.id) AS previous
         FROM einvoicing_deliveries d
         JOIN einvoicing_channels c ON c.schema_id = d.schema_id AND c.id = d.channel_id
         WHERE d.schema_id = $1 AND d.id = $2 AND d.status IN ('submitted', 'accepted', 'tested') AND d.provider_document_id <> ''
           AND c.protocol = $3 AND d.route->>'protocol' = c.protocol AND d.route->>'endpoint' = c.endpoint
           AND lower(d.route->>'participant_id') = lower(c.participant_id)",
    )
    .bind(schema).bind(delivery).bind(Protocol::Ipostar.as_str())
    .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
    .ok_or_else(||crate::i18n::status(Code::FailedPrecondition, "server-postman-track"))?;
    let channel = storage::load_channel(&mut tx, schema, &target.channel).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    drop(step);
    if sha256_hex(target.xml.as_bytes()) != target.document_sha256 {
        return Err(damaged());
    }

    let report = verify_submission(
        db,
        profile,
        schema,
        &channel,
        &target.provider_document_id,
        &target.xml,
        Asked::Following,
    )
    .await?;

    let _step = db.setup_pause.step().await;
    if let Some(status) = apply_report(
        db, profile, delivery, schema, &channel, target.previous, target.pending_change.as_deref(), report,
    ).await? {
        storage::settle_submission(db, profile, None, delivery, status).await;
    }
    // A concurrent page may already have scheduled a different observation.
    if let Some(bytes) = target.pending_change {
        sqlx::query("UPDATE einvoicing_deliveries SET pending_change = NULL WHERE id = $1 AND pending_change = $2")
            .bind(delivery).bind(bytes).execute(db.pool()).await.map_err(crate::error::database)?;
    }
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    storage::deliveries(&mut connection, &channel, Some(target.record_id))
        .await?
        .into_iter()
        .find(|row| row.id == delivery)
        .ok_or_else(archive::delivery_not_found)
}

// Commit the observation and the outcome together before touching the source row.
async fn apply_report(
    db: &DatabaseContext,
    profile: &str,
    delivery: i64,
    schema: i64,
    channel: &Channel,
    previous: Option<i64>,
    pending: Option<&[u8]>,
    report: Report,
) -> Result<Option<DeliveryStatus>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    if service::require_enabled(&mut tx, profile).await? != schema {
        return Err(changed());
    }
    storage::lock_receiver(&mut tx, schema, channel).await?;
    let (observed, status) = save_observation(&mut tx, schema, delivery, previous, pending, report).await?;
    let settled = status != DeliveryStatus::Submitted && sqlx::query(
        "UPDATE einvoicing_deliveries SET status = $2 WHERE id = $1 AND status = 'submitted'",
    ).bind(delivery).bind(status.as_str()).execute(&mut *tx).await
        .map_err(crate::error::database)?.rows_affected() == 1;
    if observed || settled {
        storage::notify_delivery(&mut tx, delivery).await?;
    }
    tx.commit().await.map_err(crate::error::database)?;
    Ok(settled.then_some(status))
}

async fn save_observation(
    connection: &mut PgConnection,
    schema: i64,
    delivery: i64,
    previous: Option<i64>,
    pending: Option<&[u8]>,
    mut report: Report,
) -> Result<(bool, DeliveryStatus), Status> {
    let (status, latest) = lock_latest(connection, schema, delivery).await?;
    if latest.as_ref().map(|(id, _)| *id) != previous {
        return Err(changed());
    }
    let unchanged = match latest {
        Some((id, bytes)) => {
            let mut last = Summary::read(&bytes)?;
            // A final state in the submission response is still unverified.
            let initial = status == DeliveryStatus::Submitted && last.status() != DeliveryStatus::Submitted;
            if last.sandbox != report.summary.sandbox {
                return Err(changed());
            }
            changes::include((!initial).then_some(&last), pending, &mut report.summary)?;
            // Keep the matched pair together if this refresh could not get it.
            if (last.evidence_sha256.is_some() && report.summary.evidence_sha256.is_none())
                || (last.receipt_sha256.is_some() && report.summary.receipt_sha256.is_none())
                || (last.receipt_received == Some(true) && report.summary.receipt_received != Some(true)
                    && report.summary.receipt_sha256.is_none())
            {
                (report.evidence, report.receipt) = sqlx::query_as(
                    "SELECT evidence_json, receipt_xml FROM einvoicing_tracking WHERE id = $1",
                ).bind(id).fetch_one(&mut *connection).await.map_err(crate::error::database)?;
                report.summary.evidence_sha256 = last.evidence_sha256.clone();
                report.summary.receipt_sha256 = last.receipt_sha256.clone();
                report.summary.receipt_received = last.receipt_received;
            }
            last.synced_at = report.summary.synced_at;
            last.provider_updated_at = report.summary.provider_updated_at;
            (last == report.summary).then_some(id)
        }
        None => {
            changes::include(None, pending, &mut report.summary)?;
            None
        }
    };
    if let Some(id) = unchanged {
        // A poll with identical evidence does not duplicate receipt blobs.
        sqlx::query("UPDATE einvoicing_tracking SET summary = $2 WHERE id = $1")
            .bind(id)
            .bind(serde_json::to_vec(&report.summary).map_err(crate::error::internal)?)
            .execute(connection)
            .await
            .map_err(crate::error::database)?;
    } else {
        report.save(connection, delivery).await?;
    }
    Ok((unchanged.is_none(), report.status()))
}

pub(in crate::modules::einvoicing) async fn evidence(
    db: &DatabaseContext,
    input: &api::GetDeliveryEvidenceRequest,
) -> Result<api::DeliveryEvidence, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema = service::require_enabled(&mut tx, &input.profile_name).await?;
    let rows = sqlx::query_as::<_, (i64, Vec<u8>)>(
        "SELECT t.id, t.summary FROM einvoicing_tracking t
         JOIN einvoicing_deliveries d ON d.id = t.delivery_id
         WHERE d.schema_id = $1 AND d.id = $2 ORDER BY t.id DESC LIMIT 50",
    )
    .bind(schema)
    .bind(input.delivery_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    let Some((id, latest)) = rows.first() else {
        return Ok(api::DeliveryEvidence::default());
    };
    let (evidence_json, receipt_xml) = sqlx::query_as::<_, (String, Vec<u8>)>(
        "SELECT evidence_json, receipt_xml FROM einvoicing_tracking WHERE id = $1 AND delivery_id = $2",
    )
    .bind(id).bind(input.delivery_id)
    .fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    Summary::read(latest)?.verify(&evidence_json, &receipt_xml)?;
    let history = rows
        .into_iter()
        .map(|(_, bytes)| decode(&bytes))
        .collect::<Result<_, _>>()?;
    Ok(api::DeliveryEvidence {
        history,
        evidence_json,
        receipt_xml,
    })
}

#[cfg(test)]
pub(in crate::modules::einvoicing) async fn apply_test_transfer(
    db: &DatabaseContext, profile: &str, schema: i64, channel: &Channel, delivery: i64,
    transfer: TransferStatus, sandbox: bool, mls: Option<MlsStatus>, with_evidence: bool,
) -> Option<DeliveryStatus> {
    let mut tx = db.begin().await.unwrap();
    let (_, previous) = lock_latest(&mut tx, schema, delivery).await.unwrap();
    tx.rollback().await.unwrap();
    let mut report = test_report(transfer, sandbox, mls);
    if with_evidence {
        report.evidence = tests::LINKS.to_string();
        report.receipt = receipt_bytes(tests::RECEIPT.into(), &report.evidence, false).unwrap();
        report.summary.evidence_sha256 = digest(report.evidence.as_bytes());
        report.summary.receipt_sha256 = digest(&report.receipt);
        report.summary.receipt_received = Some(true);
    }
    apply_report(db, profile, delivery, schema, channel, previous.map(|(id, _)| id), None, report).await.unwrap()
}

#[cfg(test)]
fn test_report(
    transfer: TransferStatus, sandbox: bool, mls: Option<MlsStatus>,
) -> Report {
    Report {
        summary: Summary {
            transfer, sandbox, mls, synced_at: Timestamp::now(),
            failure: (transfer == TransferStatus::Failed).then(|| "Transfer failed".into()),
            mls_reason: (mls == Some(MlsStatus::Rejected)).then(|| "Receiver refused".into()),
            mls_at: None, provider_updated_at: None, receipt_received: None,
            evidence_sha256: None, receipt_sha256: None,
        },
        evidence: String::new(),
        receipt: vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn accepted(sandbox: bool) -> digital_postman::Outcome {
        digital_postman::Outcome {
            receiver_not_in_peppol: false,
            issue: None,
            billing: None,
            status: digital_postman::DeliveryStatus::Accepted,
            http_status: 202,
            provider_document_id: "27".into(),
            response: String::new(),
            transfer: Some(TransferStatus::Queued),
            sandbox: Some(sandbox),
            replayed: false,
            retry_after_seconds: None,
        }
    }

    pub(super) const RECEIPT: &str = r#"<s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope"
        xmlns:eb="http://docs.oasis-open.org/ebxml-msg/ebms/v3.0/ns/core/200704/">
      <s:Header>
        <eb:Messaging s:mustUnderstand="true">
          <eb:SignalMessage>
            <eb:MessageInfo>
              <eb:Timestamp>2026-12-01T10:00:00Z</eb:Timestamp>
              <eb:MessageId>r1</eb:MessageId>
              <eb:RefToMessageId>m1</eb:RefToMessageId>
            </eb:MessageInfo>
            <eb:Receipt/>
          </eb:SignalMessage>
        </eb:Messaging>
      </s:Header>
      <s:Body/>
    </s:Envelope>"#;
    pub(super) const LINKS: &str = r#"{"receipt":{"message_id":"r1","ref_to_message_id":"m1"},"transmission":{"as4_message_id":"m1"}}"#;

    #[test]
    fn receipt_preserves_original_bytes_and_rejects_mismatched_message_ids() {
        let receipt = RECEIPT.replace('\n', "\r\n");
        for evidence in [
            LINKS,
            r#"{"receipt":{"ref_to_message_id":"m1"}}"#,
            r#"{"receipt":{},"transmission":{"as4_message_id":"m1"}}"#,
        ] {
            assert_eq!(
                receipt_bytes(receipt.clone(), evidence, false).unwrap(),
                receipt.as_bytes()
            );
        }
        for evidence in [
            r#"{"receipt":{}}"#,
            r#"{"receipt":{"message_id":"r1"}}"#,
            r#"{"receipt":{"ref_to_message_id":" "}}"#,
            r#"{"receipt":{"message_id":"r2","ref_to_message_id":"m1"}}"#,
            r#"{"receipt":{"ref_to_message_id":"m1"},"transmission":{"as4_message_id":"m2"}}"#,
            r#"{"receipt":{},"transmission":{"as4_message_id":"m2"}}"#,
            r#"{"receipt":{},"transmission":["m1"]}"#,
            "{",
        ] {
            let error = receipt_bytes(receipt.clone(), evidence, false).unwrap_err();
            assert_eq!(error.code(), Code::FailedPrecondition);
        }
    }

    #[test]
    fn receipt_requires_one_ebms_reference_in_the_soap_signal() {
        let reference = "<eb:RefToMessageId>m1</eb:RefToMessageId>";
        for invalid in [
            "<Receipt/>".to_string(),
            RECEIPT.replace(SOAP, "urn:unrelated"),
            RECEIPT.replace(EBMS, "urn:unrelated"),
            RECEIPT.replace("s:Header", "s:Body"),
            RECEIPT.replace("eb:Messaging", "eb:Other"),
            RECEIPT.replace("<eb:Receipt/>", "<eb:Error/>"),
            RECEIPT.replace("</eb:Messaging>", "<eb:SignalMessage/></eb:Messaging>"),
            RECEIPT.replace("<eb:Receipt/>", "<eb:MessageInfo/><eb:Receipt/>"),
            RECEIPT.replace("<eb:MessageId>r1</eb:MessageId>", ""),
            RECEIPT.replace(reference, ""),
            RECEIPT.replace(reference, &reference.repeat(2)),
            RECEIPT.replace(reference, "<RefToMessageId>m1</RefToMessageId>"),
            RECEIPT.replace("m1", "<eb:Other/>m1"),
            RECEIPT.replace("m1", "  "),
            RECEIPT.replace("m1", "m2"),
        ] {
            let error = receipt_bytes(invalid, LINKS, false).unwrap_err();
            assert_eq!(error.code(), Code::FailedPrecondition);
        }
    }

    #[test]
    fn receipt_allows_missing_sandbox_ids_but_rejects_conflicts() {
        assert!(receipt_bytes("<Receipt/>".into(), LINKS, true).is_ok());
        assert!(receipt_bytes("<Receipt/>".into(), r#"{"receipt":{}}"#, true).is_ok());
        for invalid in [
            "<Receipt>".to_string(),
            "<Receipt><RefToMessageId>m2</RefToMessageId></Receipt>".to_string(),
            RECEIPT.replace("r1", "r2"),
            RECEIPT.replace("m1", "m2"),
        ] {
            let error = receipt_bytes(invalid, LINKS, true).unwrap_err();
            assert_eq!(error.code(), Code::FailedPrecondition);
        }
        assert_eq!(Summary::read(b"{").err().unwrap().code(), Code::DataLoss);
    }

    #[test]
    fn acceptance_does_not_imply_receipt_or_mls() {
        let outcome = initial(accepted(true), Some(true));
        assert_eq!(outcome.status, DeliveryStatus::Submitted);
        let summary = outcome.tracking.unwrap();
        let view = decode(&serde_json::to_vec(&summary).unwrap()).unwrap();
        assert_eq!(view.transfer(), api::TransferStatus::Queued);
        assert_eq!(view.environment(), api::ProviderEnvironment::Sandbox);
        assert_eq!(view.mls(), api::MlsStatus::Unspecified);
        assert_eq!(view.receipt_received, None);
        assert!(!view.has_evidence && !view.has_receipt);
        for transfer in [TransferStatus::Issued, TransferStatus::Sending, TransferStatus::Sent, TransferStatus::Failed] {
            let mut answer = accepted(false);
            answer.status = digital_postman::DeliveryStatus::Unconfirmed;
            answer.transfer = Some(transfer);
            let result = initial(answer, Some(false));
            assert_eq!(result.status, DeliveryStatus::Submitted);
            assert_eq!(result.tracking.unwrap().transfer, transfer);
        }
        let mut missing = accepted(false);
        missing.transfer = None;
        assert_eq!(initial(missing, Some(false)).status, DeliveryStatus::Unconfirmed);
        let mut missing = accepted(false);
        missing.provider_document_id.clear();
        assert_eq!(initial(missing, Some(false)).status, DeliveryStatus::Unconfirmed);
        // The same number with the very same XML is our own earlier hand-over.
        let ours = digital_postman::Outcome { transfer: None, sandbox: None, http_status: 409, ..accepted(false) };
        assert_eq!(initial(ours, Some(false)).status, DeliveryStatus::Submitted);
        let mismatch = initial(accepted(true), Some(false));
        assert_eq!(mismatch.status, DeliveryStatus::Unconfirmed);
        assert!(mismatch.tracking.is_none());
    }

    #[test]
    fn forward_delivery_news_survives_missing_times_and_clock_skew() {
        use TransferStatus::*;
        let listed = "2026-12-01T10:00:05Z".parse::<Timestamp>().unwrap();
        let earlier = "2026-12-01T10:00:02Z".parse::<Timestamp>().unwrap();
        let mut saved = test_report(Sent, false, None).summary;
        saved.provider_updated_at = Some(listed);

        let mut failed = test_report(Failed, false, None).summary;
        failed.failure = Some("Unknown recipient".into());
        changes::include(Some(&saved), None, &mut failed).unwrap();
        assert_eq!(failed.transfer, Failed);
        assert_eq!(failed.failure.as_deref(), Some("Unknown recipient"));

        for previous in [None, Some(MlsStatus::Accepted)] {
            saved.mls = previous;
            saved.mls_at = previous.map(|_| listed);
            for mls_at in [None, Some(earlier)] {
                let mut detail = test_report(Sent, false, Some(MlsStatus::Rejected)).summary;
                detail.mls_at = mls_at;
                changes::include(Some(&saved), None, &mut detail).unwrap();
                assert_eq!(detail.mls, Some(MlsStatus::Rejected));
                assert_eq!(detail.mls_reason.as_deref(), Some("Receiver refused"));
                assert_eq!(detail.mls_at, mls_at);
            }
        }

        let mut saved = test_report(Sent, false, Some(MlsStatus::Accepted)).summary;
        saved.mls_at = Some(listed);
        let mut refused = test_report(Sent, false, Some(MlsStatus::Rejected)).summary;
        refused.mls_at = Some(earlier);
        changes::include(Some(&saved), None, &mut refused).unwrap();
        changes::include(Some(&refused), None, &mut saved).unwrap();
        assert_eq!(saved.mls, Some(MlsStatus::Rejected));

        let mut queued = test_report(Queued, false, None).summary;
        queued.provider_updated_at = Some(listed);
        let mut sent = test_report(Sent, false, Some(MlsStatus::Accepted)).summary;
        changes::include(Some(&queued), None, &mut sent).unwrap();
        assert_eq!(sent.transfer, Sent);
        assert_eq!(sent.mls, Some(MlsStatus::Accepted));
    }

    #[test]
    fn stale_transfer_details_are_ignored_without_losing_new_mls_information() {
        use TransferStatus::*;
        let saved_at = "2026-12-01T10:00:05Z".parse::<Timestamp>().unwrap();
        let later = "2026-12-01T10:00:06Z".parse::<Timestamp>().unwrap();
        for (old, back) in [(Failed, Sent), (Sent, Queued), (Sending, Queued)] {
            let mut saved = test_report(old, false, None).summary;
            saved.provider_updated_at = Some(saved_at);
            for time in [None, Some(saved_at), Some(later)] {
                let mut detail = test_report(back, false, Some(MlsStatus::Rejected)).summary;
                detail.provider_updated_at = time;
                changes::include(Some(&saved), None, &mut detail).unwrap();
                assert_eq!(detail.transfer, if time == Some(later) { back } else { old });
                assert_eq!(detail.failure.is_some(), old == Failed && time != Some(later));
                assert_eq!(detail.mls, Some(MlsStatus::Rejected));
            }
        }
    }

    #[test]
    fn older_detail_acceptance_cannot_reverse_a_late_refusal_without_mls_time() {
        let early = "2026-12-01T10:00:00Z".parse::<Timestamp>().unwrap();
        let refusal = "2026-12-03T10:00:00Z".parse::<Timestamp>().unwrap();
        let later = "2026-12-04T10:00:00Z".parse::<Timestamp>().unwrap();
        let mut saved = test_report(TransferStatus::Sent, false, Some(MlsStatus::Rejected)).summary;
        saved.provider_updated_at = Some(refusal);
        for (mls, updated, accepted) in [
            (Some(early), None, false),
            (Some(early), Some(later), false),
            (Some(refusal), None, false),
            (Some(later), None, true),
            (None, Some(later), true),
        ] {
            let mut detail = test_report(TransferStatus::Sent, false, Some(MlsStatus::Accepted)).summary;
            detail.mls_at = mls;
            detail.provider_updated_at = updated;
            changes::include(Some(&saved), None, &mut detail).unwrap();
            assert_eq!(detail.mls, Some(if accepted { MlsStatus::Accepted } else { MlsStatus::Rejected }));
            if !accepted {
                assert_eq!(detail.mls_at, None);
                assert_eq!(detail.mls_reason, saved.mls_reason);
                assert_eq!(detail.provider_updated_at, Some(refusal));
            }
        }
        saved.mls_at = Some(later);
        for updated in [None, Some(later), Some(later + jiff::SignedDuration::from_secs(1))] {
            let mut detail = test_report(TransferStatus::Sent, false, None).summary;
            detail.provider_updated_at = updated;
            changes::include(Some(&saved), None, &mut detail).unwrap();
            assert_eq!(detail.mls.is_none(), updated.is_some_and(|at| at > later));
        }
    }

    #[test]
    fn mls_rejection_preserves_transfer_and_receipt_integrity() {
        let mut sent = initial(accepted(false), Some(false)).tracking.unwrap();
        sent.transfer = TransferStatus::Sent;
        sent.receipt_received = Some(true);
        sent.evidence_sha256 = digest(b"{}");
        sent.receipt_sha256 = digest(b"<receipt/>");
        sent.verify("{}", b"<receipt/>").unwrap();
        assert!(sent.verify("{}", b"").is_err());
        assert!(sent.verify("changed", b"<receipt/>").is_err());
        let mut updated = Summary::read(&serde_json::to_vec(&sent).unwrap()).unwrap();
        updated.mls = Some(MlsStatus::Rejected);
        changes::include(Some(&sent), None, &mut updated).unwrap();
        for (mls, at) in [(None, None), (Some(MlsStatus::Accepted), None),
            (Some(MlsStatus::Accepted), Some(Timestamp::now()))] {
            let mut detail = test_report(TransferStatus::Sent, false, mls).summary;
            detail.provider_updated_at = at;
            changes::include(Some(&updated), None, &mut detail).unwrap();
            assert_eq!(detail.mls, Some(MlsStatus::Rejected));
        }
        let view = updated.to_proto();
        assert_eq!(view.transfer(), api::TransferStatus::Sent);
        assert_eq!(view.mls(), api::MlsStatus::Rejected);
        assert!(view.has_evidence && view.has_receipt);
    }
}

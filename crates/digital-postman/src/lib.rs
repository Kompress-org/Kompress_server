//! Typed document exchange for Peppol access points. The caller owns the
//! durable submission key, original XML, cursor and commitment of each page.
//! A provider never retries a submission on another route.

mod http;
mod ipostar;
mod sapi;
mod validation;

use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use tokio::time::Instant;
use uuid::Uuid;

pub use http::{Failure, FailureKind};
pub use ipostar::IPOSTAR_ENDPOINT;
pub use ipostar::answers;
pub use ipostar::services::*;
#[cfg(feature = "test-transport")]
pub use ipostar::IPOSTAR_TRANSPORT;
pub use validation::{Issue, Severity, ValidationResult};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    SapiSk,
    Ipostar,
}

#[derive(Clone, Copy, Debug)]
pub struct DocumentLimits {
    pub bytes: usize,
    pub lines: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct Capabilities {
    pub document_limits: Option<DocumentLimits>,
    pub acknowledgement: bool,
    pub durable_cursor: bool,
    pub outgoing_status: bool,
    pub evidence: bool,
    pub received_envelope: bool,
    pub invoice_answers: bool,
    pub invoice_warnings: bool,
    pub pdf: bool,
    pub download_history: bool,
    pub participant_lookup: bool,
    pub credit: bool,
    pub sandbox_inbox: bool,
    /// Reuse a key only with identical bytes and within this window from
    /// the first attempt. Reconcile unresolved submissions after expiry.
    pub idempotency_window: SignedDuration,
}

impl Kind {
    pub const fn capabilities(self) -> Capabilities {
        match self {
            Self::SapiSk => Capabilities {
                document_limits: None,
                acknowledgement: true,
                durable_cursor: false,
                outgoing_status: false,
                evidence: false,
                received_envelope: false,
                invoice_answers: false,
                invoice_warnings: false,
                pdf: false,
                download_history: false,
                participant_lookup: false,
                credit: false,
                sandbox_inbox: false,
                idempotency_window: SignedDuration::from_hours(24),
            },
            Self::Ipostar => Capabilities {
                document_limits: Some(ipostar::LIMITS),
                acknowledgement: false,
                durable_cursor: true,
                outgoing_status: true,
                evidence: true,
                received_envelope: true,
                invoice_answers: true,
                invoice_warnings: true,
                pdf: true,
                download_history: true,
                participant_lookup: true,
                credit: true,
                sandbox_inbox: true,
                idempotency_window: SignedDuration::from_hours(30 * 24),
            },
        }
    }
}

/// Routing extracted by the caller from the very document being submitted.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Metadata {
    pub document_id: String,
    pub document_type_id: String,
    pub process_id: String,
    pub sender_participant_id: String,
    pub receiver_participant_id: String,
    pub creation_date_time: Timestamp,
}

#[derive(Debug)]
pub struct Test {
    pub token_seconds: u64,
    pub inbox_readable: bool,
    pub company_id: String,
    pub company_name: String,
    pub participant_id: String,
    pub sandbox: Option<bool>,
}

/// Outcome of *submission* to an access point. Acceptance alone says
/// nothing about AS4 receipt, the recipient's MLS or tax reporting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryStatus {
    Accepted,
    Rejected,
    /// Retry only the original bytes with the original key.
    Failed,
    /// Reconciliation required.
    Unconfirmed,
}

/// The provider's reason for refusing a submission or requiring verification.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum SubmissionIssue {
    InvalidDocument,
    Unauthorized,
    Credit,
    SendPlan,
    Participant,
    Denied,
    Validation,
    QueueFull,
    ValidationBusy,
    RateLimit,
    /// The program kept a pause the provider asked for. The request never left.
    Paused,
    ValidatorUnavailable,
    /// No usable answer arrived, so the provider may have the document.
    LostAnswer,
    InProgress,
    KeyReused,
    DuplicateUnverified,
    NumberTaken,
}

#[derive(Debug)]
pub struct Outcome {
    pub receiver_not_in_peppol: bool,
    pub issue: Option<SubmissionIssue>,
    pub billing: Option<SubmissionBilling>,
    pub status: DeliveryStatus,
    pub http_status: i32,
    pub provider_document_id: String,
    pub response: String,
    pub sandbox: Option<bool>,
    pub replayed: bool,
    pub transfer: Option<TransferStatus>,
    pub retry_after_seconds: Option<u64>,
}

impl Outcome {
    fn new(status: DeliveryStatus, http_status: i32, response: String) -> Self {
        Self {
            status,
            http_status,
            billing: None,
            receiver_not_in_peppol: false,
            issue: None,
            response,
            provider_document_id: String::new(),
            sandbox: None,
            replayed: false,
            transfer: None,
            retry_after_seconds: None,
        }
    }

    /// A refusal answers only the request that got it. Once an earlier answer
    /// was lost, only a verdict on these very bytes proves that nothing was
    /// accepted. Credit, access and load may be checked before the key is, so
    /// they keep the original key.
    pub fn after_lost_answer(mut self) -> Self {
        use SubmissionIssue::*;
        if self.status == DeliveryStatus::Rejected && !(200..300).contains(&self.http_status) {
            self.status = match self.issue {
                Some(InvalidDocument | Validation | NumberTaken) => DeliveryStatus::Rejected,
                Some(KeyReused) => DeliveryStatus::Unconfirmed,
                _ => DeliveryStatus::Failed,
            };
        }
        self
    }
}

/// A change page can include repeat IDs. Commit the cursor only *after*
/// persisting every item, including the last page when has_more is false.
#[derive(Debug)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Approval {
    Pending,
    Approved,
    Rejected,
}

#[derive(Debug)]
pub struct InboxItem {
    pub download_state: DownloadState,
    pub warnings: Option<Vec<InvoiceWarning>>,
    pub id: String,
    /// None: the listing does not tell. Some(None): it is outside the approval workflow.
    pub approval: Option<Option<Approval>>,
    /// When it was approved or rejected, if the listing tells.
    pub approval_at: Option<Timestamp>,
    /// When the receiving postman took custody, independent of later changes.
    pub received_at: Option<Timestamp>,
    pub updated_at: Option<Timestamp>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum TransferStatus {
    Queued,
    Sending,
    /// The receiving access point acknowledged transfer (simulated in sandbox).
    Sent,
    Failed,
    /// A prepayment invoice stored locally by iPoštár with no transfer.
    Issued,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum MlsStatus {
    Accepted,
    Rejected,
    #[serde(rename = "AB")]
    Simulated,
}

#[derive(Debug)]
pub struct Outgoing {
    pub id: String,
    pub invoice_ref: Option<String>,
    pub status: TransferStatus,
    pub error: Option<String>,
    pub mls_status: Option<MlsStatus>,
    pub mls_reason: Option<String>,
    pub mls_at: Option<Timestamp>,
    pub sandbox: Option<bool>,
    pub updated_at: Option<Timestamp>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Direction {
    Incoming,
    Outgoing,
}

/// The provider's evidence, including the original UTF-8 JSON for archival.
/// Neither connector attests that a tax report was submitted.
#[derive(Debug)]
pub struct Evidence {
    pub sender_id: String,
    pub receiver_id: String,
    /// An identified inbound transfer may omit its environment.
    pub simulated: Option<bool>,
    pub receipt_received: Option<bool>,
    pub receipt_xml_available: bool,
    pub raw: String,
}

#[derive(Clone, Copy)]
enum Connector<'a> {
    Sapi(sapi::Sapi<'a>),
    Ipostar(ipostar::Ipostar<'a>),
}

/// A single explicitly chosen route. Credentials are borrowed and never
/// included in Debug output or passed to a redirected destination.
#[derive(Clone, Copy)]
pub struct Provider<'a>(Connector<'a>);

impl<'a> Provider<'a> {
    pub fn sapi(
        endpoint: &'a str,
        credentials: &'a BTreeMap<String, String>,
        headers: &'a BTreeMap<String, String>,
    ) -> Self {
        Self(Connector::Sapi(sapi::Sapi::new(
            endpoint,
            credentials,
            headers,
        )))
    }

    pub fn ipostar(api_key: &'a str) -> Result<Self, Failure> {
        Ok(Self(Connector::Ipostar(ipostar::Ipostar::new(api_key)?)))
    }

    pub fn kind(&self) -> Kind {
        match self.0 {
            Connector::Sapi(_) => Kind::SapiSk,
            Connector::Ipostar(_) => Kind::Ipostar,
        }
    }

    pub fn capabilities(&self) -> Capabilities {
        self.kind().capabilities()
    }

    fn native(&self) -> Result<ipostar::Ipostar<'a>, Failure> {
        match self.0 {
            Connector::Ipostar(provider) => Ok(provider),
            Connector::Sapi(_) => Err(Failure::unsupported()),
        }
    }

    /// Check the API key's account against a non-empty expected participant.
    /// Pin the environment and identity before continuing an existing sync.
    pub async fn account(&self, participant: &str) -> Result<Test, Failure> {
        self.native()?.account(participant).await
    }

    /// An empty participant requests identity discovery only, without
    /// fetching an inbox. Subsequent operations require the expected identity.
    pub async fn test(&self, participant: &str) -> Result<Test, Failure> {
        match self.0 {
            Connector::Sapi(provider) => provider.test(participant).await,
            Connector::Ipostar(provider) => provider.test(participant).await,
        }
    }

    pub async fn validate(
        &self,
        participant: &str,
        xml: &str,
    ) -> Result<ValidationResult, Failure> {
        if participant.is_empty() {
            return Err(Failure::account_mismatch());
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            match self.0 {
                Connector::Sapi(provider) => provider.validate(participant, xml).await,
                Connector::Ipostar(provider) => provider.validate(xml).await,
            }
        })
        .await
        .map_err(|_| Failure::unavailable())?
    }

    /// Freeze these exact bytes for hashing, reservation and keyed replay.
    pub fn submission(&self, metadata: &Metadata, xml: &str) -> String {
        match self.0 {
            Connector::Sapi(_) => metadata.submission(xml),
            Connector::Ipostar(_) => xml.into(),
        }
    }

    pub async fn send(
        &self,
        metadata: &Metadata,
        submission: &str,
        idempotency_key: Uuid,
        deadline: Instant,
    ) -> Outcome {
        if metadata.sender_participant_id.is_empty()
            || metadata.receiver_participant_id.is_empty()
            || idempotency_key.is_nil()
        {
            return Failure::local("Missing submission routing or idempotency key").outcome();
        }
        let call = async {
            match self.0 {
                Connector::Sapi(provider) => {
                    provider
                        .send(metadata, submission, idempotency_key, deadline)
                        .await
                }
                Connector::Ipostar(provider) => {
                    provider
                        .send(metadata, submission, idempotency_key, deadline)
                        .await
                }
            }
        };
        let mut outcome = tokio::time::timeout_at(deadline, call)
            .await
            .unwrap_or_else(|_| Failure::unavailable().outcome());
        // Whichever way the answer got lost, this provider can safely be sent
        // the same bytes with the same key again.
        if self.kind() == Kind::Ipostar && outcome.status == DeliveryStatus::Failed && outcome.issue.is_none() {
            outcome.issue = Some(SubmissionIssue::LostAnswer);
        }
        outcome
    }

    pub async fn inbox(
        &self,
        participant: &str,
        cursor: Option<&str>,
    ) -> Result<Page<InboxItem>, Failure> {
        if participant.is_empty() {
            return Err(Failure::account_mismatch());
        }
        match self.0 {
            Connector::Sapi(provider) => provider.inbox(participant, cursor).await,
            Connector::Ipostar(provider) => provider.inbox(cursor).await,
        }
    }

    /// Collect the transient SAPI listing before acknowledgements mutate it.
    /// Durable feeds require the caller to checkpoint each page instead.
    pub async fn waiting(&self, participant: &str) -> Result<Page<String>, Failure> {
        if self.capabilities().durable_cursor {
            return Err(Failure::unsupported());
        }
        let mut ids = Vec::new();
        let mut token = None;
        for _ in 0..20 {
            let page = self.inbox(participant, token.as_deref()).await?;
            ids.extend(page.items.into_iter().map(|item| item.id));
            token = page.next_cursor;
            if token.is_none() {
                break;
            }
        }
        Ok(Page { items: ids, has_more: token.is_some(), next_cursor: token })
    }

    /// Return the provider's routing metadata and original UTF-8 XML, without
    /// acknowledging, marking as read or changing any approval decision.
    pub async fn fetch(&self, participant: &str, id: &str) -> Result<(Value, String), Failure> {
        if participant.is_empty() {
            return Err(Failure::account_mismatch());
        }
        match self.0 {
            Connector::Sapi(provider) => provider.fetch(participant, id).await,
            Connector::Ipostar(provider) => provider.fetch(participant, id).await,
        }
    }

    pub async fn acknowledge(&self, participant: &str, id: &str) -> Result<(), Failure> {
        if participant.is_empty() {
            return Err(Failure::account_mismatch());
        }
        match self.0 {
            Connector::Sapi(provider) => provider.acknowledge(participant, id).await,
            Connector::Ipostar(_) => Ok(()),
        }
    }

    pub async fn outgoing(&self, cursor: Option<&str>) -> Result<Page<Outgoing>, Failure> {
        self.native()?.outgoing(cursor).await
    }

    pub async fn status(&self, id: &str) -> Result<Outgoing, Failure> {
        self.native()?.status(id).await
    }

    pub async fn received_envelope(&self, id: &str) -> Result<String, Failure> {
        self.native()?.received_envelope(id).await
    }

    pub async fn outgoing_xml(&self, id: &str) -> Result<String, Failure> {
        self.native()?.outgoing_xml(id).await
    }

    pub async fn evidence(&self, direction: Direction, id: &str) -> Result<Evidence, Failure> {
        self.native()?.evidence(direction, id).await
    }

    /// Original AS4 receipt. Sandbox samples are unsigned. This transport
    /// retrieves the XML without asserting signature validity.
    pub async fn receipt(&self, id: &str) -> Result<String, Failure> {
        self.native()?.receipt(id).await
    }
}

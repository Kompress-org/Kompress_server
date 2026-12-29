//! Customer REST API for buyer to supplier T111 messages. A saved portal
//! decision and the transport of its notification are independent results.

use super::{Request, Response, object, sync::provider_id};
use crate::{Approval, Failure, FailureKind, Provider, http::{JsonObject, contains_nul}};
use jiff::Timestamp;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::num::NonZeroU64;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum AnswerStatus {
    #[serde(rename = "AB")]
    Received,
    #[serde(rename = "IP")]
    InProcess,
    #[serde(rename = "UQ")]
    Disputed,
    #[serde(rename = "CA")]
    ConditionallyAccepted,
    #[serde(rename = "RE")]
    Rejected,
    #[serde(rename = "AP")]
    Accepted,
    #[serde(rename = "PD")]
    Paid,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum AnswerReason {
    #[serde(rename = "NON")]
    NoIssue,
    #[serde(rename = "REF")]
    Reference,
    #[serde(rename = "LEG")]
    LegalInformation,
    #[serde(rename = "REC")]
    UnknownRecipient,
    #[serde(rename = "QUA")]
    Quality,
    #[serde(rename = "DEL")]
    Delivery,
    #[serde(rename = "PRI")]
    Price,
    #[serde(rename = "QTY")]
    Quantity,
    #[serde(rename = "ITM")]
    Items,
    #[serde(rename = "PAY")]
    PaymentTerms,
    #[serde(rename = "PPD")]
    PartialPayment,
    #[serde(rename = "UNR")]
    UnrecognizedTransaction,
    #[serde(rename = "FIN")]
    FinanceTerms,
    #[serde(rename = "OTH")]
    Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum AnswerDelivery {
    #[serde(rename = "SENT")]
    Sent,
    #[serde(rename = "QUEUED")]
    Queued,
    #[serde(rename = "SANDBOX")]
    Sandbox,
    #[serde(rename = "FAILED")]
    Failed,
    #[serde(rename = "NOT_SUPPORTED")]
    NotSupported,
    #[serde(rename = "NOT_PEPPOL")]
    NotPeppol,
    #[serde(rename = "UNAVAILABLE")]
    Unavailable,
    #[serde(rename = "NOT_SENT")]
    NotSent,
    #[serde(rename = "UNKNOWN")]
    Unknown,
    #[serde(rename = "FORBIDDEN")]
    Forbidden,
    #[serde(rename = "INVALID")]
    Invalid,
    #[serde(rename = "CONFLICT")]
    Conflict,
    #[serde(rename = "BAD_REQUEST")]
    BadRequest,
    #[serde(rename = "RATE_LIMITED")]
    RateLimited,
    #[serde(rename = "UNAUTHORIZED")]
    Unauthorized,
    #[serde(rename = "NOT_FOUND")]
    NotFound,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Answer {
    pub status: AnswerStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason_code: Option<AnswerReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Decision {
    #[serde(default, deserialize_with = "crate::http::optional_enum_string")]
    pub approval: Option<Approval>,
    pub approval_at: Option<Timestamp>,
    pub approval_by: Option<String>,
    pub approval_note: Option<String>,
}

/// The present decision as the inbox list tells it, without a person or a note.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ListedDecision {
    /// None: the invoice is outside the approval workflow.
    pub approval: Option<Approval>,
    pub approval_at: Option<Timestamp>,
    /// The list keeps the row of a document whose content is gone.
    pub content_deleted: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct Receipt {
    pub delivery: AnswerDelivery,
    pub id: Option<NonZeroU64>,
    pub message_id: Option<String>,
    pub retry_after: Option<u64>,
}

impl Receipt {
    pub fn new(delivery: AnswerDelivery) -> Self {
        Self {
            delivery,
            id: None,
            message_id: None,
            retry_after: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Outcome {
    pub decision: Option<Decision>,
    pub receipt: Receipt,
}

/// One answer in the provider's own list, whoever sent it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ListedAnswer {
    pub id: NonZeroU64,
    pub answer: Answer,
    pub delivery: AnswerDelivery,
    pub created_at: Timestamp,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AnswerHistory {
    pub answers: Vec<ListedAnswer>,
    /// False: the provider has something this program can not read.
    pub complete: bool,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum Route {
    Approve,
    Reject,
    Respond,
}

impl Route {
    fn select(approval: Option<Approval>, status: AnswerStatus) -> Self {
        match (approval, status) {
            (Some(_), AnswerStatus::Accepted) => Self::Approve,
            (Some(_), AnswerStatus::Rejected) => Self::Reject,
            _ => Self::Respond,
        }
    }

    fn request(self, answer: &Answer, approval_note: Option<&str>) -> Result<(&'static str, String), Failure> {
        if approval_note.is_some() && self != Self::Approve {
            return Err(Failure::local("Only approval accepts a separate note"));
        }
        let (endpoint, body) = match self {
            Self::Approve => {
                if answer.reason_code.is_some() || answer.reason.is_some() {
                    return Err(Failure::local("Approval does not forward a reason"));
                }
                let mut body = json!({"notify_supplier": true});
                if let Some(note) = approval_note {
                    body["note"] = json!(note);
                }
                ("approve", body)
            }
            Self::Reject => {
                let mut body = json!({"notify_supplier": true, "reason_code": answer.reason_code.unwrap_or(AnswerReason::Other)});
                if let Some(reason) = &answer.reason {
                    body["note"] = json!(reason);
                }
                ("reject", body)
            }
            Self::Respond => ("response", json!(answer)),
        };
        let body = body.to_string();
        if body.len() > 10_000_000 {
            return Err(Failure::local("Answer exceeds the request size limit"));
        }
        Ok((endpoint, body))
    }
}

#[derive(Deserialize)]
struct Document {
    id: NonZeroU64,
    #[serde(flatten)]
    decision: Decision,
    response: Option<Value>,
}

fn document(body: &str, id: &str) -> Result<Document, Failure> {
    let doc: Document = object(body)?;
    if doc.id.to_string() != id {
        return Err(Failure::invalid_response());
    }
    Ok(doc)
}

#[derive(Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Dispatch {
    Sent,
    Queued,
    Sandbox,
    Failed,
    NotSent,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Cause {
    NotSupported,
    NotPeppol,
    Unavailable,
    #[serde(other)]
    Other,
}

impl Dispatch {
    fn delivery(self, error: Option<Cause>) -> AnswerDelivery {
        use AnswerDelivery::*;
        match self {
            Self::Sent => Sent,
            Self::Queued => Queued,
            Self::Sandbox => Sandbox,
            Self::Failed => Failed,
            Self::NotSent => match error {
                Some(Cause::NotSupported) => NotSupported,
                Some(Cause::NotPeppol) => NotPeppol,
                Some(Cause::Unavailable) => Unavailable,
                _ => NotSent,
            },
        }
    }
}

#[derive(Deserialize)]
struct Notification {
    #[serde(deserialize_with = "crate::http::enum_string")]
    status: Dispatch,
    id: Option<NonZeroU64>,
    message_id: Option<String>,
    #[serde(
        default,
        deserialize_with = "crate::http::optional_enum_string"
    )]
    error: Option<Cause>,
}

impl Notification {
    fn receipt(self) -> Receipt {
        Receipt {
            delivery: self.status.delivery(self.error),
            id: self.id,
            message_id: self.message_id,
            retry_after: None,
        }
    }
}

/// A row that names another invoice or a word this program does not know is
/// left out. The guide names no fields. These came from the live interface.
fn listed(row: Value, invoice: &str) -> Option<ListedAnswer> {
    #[derive(Deserialize)]
    struct Row {
        id: NonZeroU64,
        inbound_id: Option<NonZeroU64>,
        #[serde(deserialize_with = "crate::http::enum_string")]
        status_code: AnswerStatus,
        #[serde(default, deserialize_with = "crate::http::optional_enum_string")]
        reason_code: Option<AnswerReason>,
        reason: Option<String>,
        #[serde(deserialize_with = "crate::http::enum_string")]
        status: Dispatch,
        created_at: Timestamp,
    }
    if !row.is_object() || contains_nul(&row) {
        return None;
    }
    let row: Row = serde_json::from_value(row).ok()?;
    if row.inbound_id.is_some_and(|id| id.to_string() != invoice) {
        return None;
    }
    Some(ListedAnswer {
        id: row.id,
        answer: Answer {
            status: row.status_code,
            reason_code: row.reason_code,
            reason: row.reason.filter(|text| !text.trim().is_empty()),
        },
        delivery: row.status.delivery(None),
        created_at: row.created_at,
    })
}

fn outcome(route: Route, id: &str, response: Response) -> Result<Outcome, Failure> {
    use AnswerDelivery::*;
    let status = response.status;
    if status.is_success() {
        if route == Route::Respond {
            if status != StatusCode::ACCEPTED {
                return Err(Failure::invalid_response());
            }
            let receipt = object::<Notification>(&response.body)?.receipt();
            return Ok(Outcome {
                decision: None,
                receipt,
            });
        }
        let doc = document(&response.body, id)?;
        let expected = if route == Route::Approve {
            Approval::Approved
        } else {
            Approval::Rejected
        };
        if doc.decision.approval != Some(expected) {
            return Err(Failure::invalid_response());
        }
        // A missing or unfamiliar response does not undo the decision.
        let receipt = doc
            .response
            .and_then(|v| serde_json::from_value::<JsonObject<Notification>>(v).ok())
            .map(|n| n.0.receipt())
            .unwrap_or_else(|| Receipt::new(Unknown));
        return Ok(Outcome {
            decision: Some(doc.decision),
            receipt,
        });
    }
    let delivery = match status {
        StatusCode::CONFLICT if route == Route::Respond => {
            #[derive(Deserialize)]
            struct Refusal {
                #[serde(deserialize_with = "crate::http::enum_string")]
                error: Cause,
            }
            match object::<Refusal>(&response.body).map(|body| body.error) {
                Ok(Cause::NotSupported) => NotSupported,
                _ => Conflict,
            }
        }
        StatusCode::CONFLICT => Conflict,
        StatusCode::FORBIDDEN => Forbidden,
        StatusCode::UNAUTHORIZED => Unauthorized,
        StatusCode::NOT_FOUND | StatusCode::GONE => NotFound,
        StatusCode::BAD_REQUEST => BadRequest,
        StatusCode::UNPROCESSABLE_ENTITY => Invalid,
        StatusCode::TOO_MANY_REQUESTS => RateLimited,
        StatusCode::SERVICE_UNAVAILABLE if route == Route::Respond => Unavailable,
        _ => Unknown,
    };
    Ok(Outcome {
        decision: None,
        receipt: Receipt {
            retry_after: response.retry_after,
            ..Receipt::new(delivery)
        },
    })
}

impl Provider<'_> {
    /// The detail of an invoice leaves its approval out, so only the list is
    /// asked. `search` is the invoice number or the sender's Peppol ID. The
    /// newest matches come first. None: the list did not tell the approval.
    pub async fn invoice_decision(&self, id: &str, search: Option<&str>) -> Result<Option<ListedDecision>, Failure> {
        #[derive(Deserialize)]
        struct Listing {
            documents: Vec<Value>,
        }
        #[derive(Deserialize)]
        struct Row {
            #[serde(default, deserialize_with = "crate::http::told_enum_string")]
            approval: Option<Option<Approval>>,
            approval_at: Option<Timestamp>,
            content_deleted: Option<Value>,
        }
        let provider = self.native()?;
        let id = provider_id(id)?;
        let mut url = provider.url(&["inbox"]);
        if let Some(search) = search {
            url.query_pairs_mut().append_pair("q", search);
        }
        url.query_pairs_mut().append_pair("includePending", "true").append_pair("limit", "500");
        let listing: Listing = object(&provider.request(url, Request::Get).await?.body)?;
        let row = listing.documents.into_iter()
            .find(|row| row["id"].as_u64().is_some_and(|listed| listed.to_string() == id));
        let Some(row) = row else { return Ok(None) };
        let row: Row = serde_json::from_value(row).map_err(|_| Failure::invalid_response())?;
        let content_deleted = row.content_deleted.is_some_and(|deleted| deleted.as_bool() == Some(true));
        Ok(row.approval.map(|approval| ListedDecision { approval, approval_at: row.approval_at, content_deleted }))
    }

    pub async fn invoice_answers(&self, id: &str) -> Result<AnswerHistory, Failure> {
        let provider = self.native()?;
        let body = provider
            .get(&["inbox", provider_id(id)?, "responses"])
            .await?;
        // The live interface wraps the rows, also when there are none.
        let rows = match serde_json::from_str::<Value>(&body) {
            Ok(Value::Object(mut body)) => body.remove("responses"),
            rows => rows.ok(),
        };
        let Some(Value::Array(rows)) = rows else { return Ok(AnswerHistory::default()) };
        let count = rows.len();
        let answers: Vec<_> = rows.into_iter().filter_map(|row| listed(row, id)).collect();
        Ok(AnswerHistory { complete: answers.len() == count, answers })
    }

    /// Change the decision in the approval workflow without sending a T111.
    pub async fn decide_invoice(
        &self,
        id: &str,
        status: AnswerStatus,
        note: Option<&str>,
    ) -> Result<Decision, Failure> {
        let (endpoint, expected) = match status {
            AnswerStatus::Accepted => ("approve", Approval::Approved),
            AnswerStatus::Rejected => ("reject", Approval::Rejected),
            _ => return Err(Failure::local("Expected approval or rejection")),
        };
        let mut body = json!({"notify_supplier": false});
        if let Some(note) = note {
            body["note"] = json!(note);
        }
        let provider = self.native()?;
        let url = provider.url(&["inbox", provider_id(id)?, endpoint]);
        let response = provider.request(url, Request::Answer(&body.to_string())).await?;
        if !response.status.is_success() {
            return Err(response.failure());
        }
        let doc = document(&response.body, id)?;
        if doc.decision.approval != Some(expected) {
            return Err(Failure::invalid_response());
        }
        Ok(doc.decision)
    }

    /// One POST. A transport or decoding error after dispatch is indeterminate.
    pub async fn answer_invoice(
        &self,
        id: &str,
        approval: Option<Approval>,
        answer: &Answer,
        approval_note: Option<&str>,
    ) -> Result<Outcome, Failure> {
        let provider = self.native()?;
        let route = Route::select(approval, answer.status);
        let (endpoint, body) = route.request(answer, approval_note)?;
        let url = provider.url(&["inbox", provider_id(id)?, endpoint]);
        match provider.request(url, Request::Answer(&body)).await {
            Err(failure) if failure.kind == FailureKind::Paused => Ok(Outcome {
                decision: None,
                receipt: Receipt {
                    retry_after: failure.retry_after_seconds,
                    ..Receipt::new(AnswerDelivery::RateLimited)
                },
            }),
            response => outcome(route, id, response?),
        }
    }
}

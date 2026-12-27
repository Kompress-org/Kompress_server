//! Customer REST API for buyer to supplier T111 messages. A saved portal
//! decision and the transport of its notification are independent results.

use super::{Request, Response, object, sync::provider_id};
use crate::{Approval, Failure, Provider, http::JsonObject};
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

#[derive(Debug)]
pub struct Outcome {
    pub decision: Option<Decision>,
    pub receipt: Receipt,
}

#[derive(Debug)]
pub struct HistoryItem {
    pub created_at: Timestamp,
    pub answer: Answer,
    pub receipt: Receipt,
}

impl HistoryItem {
    // Without an identifier we can only associate an answer created during
    // the POST. Allow for provider timestamps truncated to whole seconds.
    pub fn within_request(&self, started: Timestamp) -> bool {
        let elapsed = self.created_at.duration_since(started);
        elapsed > jiff::SignedDuration::from_secs(-1)
            && elapsed <= jiff::SignedDuration::from_secs(super::REQUEST_TIMEOUT.as_secs() as i64)
    }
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

    fn request(self, answer: &Answer) -> Result<(&'static str, String), Failure> {
        let (endpoint, body) = match self {
            Self::Approve => {
                if answer.reason_code.is_some() || answer.reason.is_some() {
                    return Err(Failure::local("Approval does not forward a reason"));
                }
                ("approve", json!({"notify_supplier": true}))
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

#[derive(Deserialize)]
struct Notification {
    #[serde(deserialize_with = "crate::http::enum_string")]
    status: Dispatch,
    id: Option<NonZeroU64>,
    message_id: Option<String>,
    #[serde(
        alias = "code",
        alias = "error_code",
        default,
        deserialize_with = "crate::http::optional_enum_string"
    )]
    error: Option<Cause>,
}

impl Notification {
    fn receipt(self) -> Receipt {
        use AnswerDelivery::*;
        let delivery = match self.status {
            Dispatch::Sent => Sent,
            Dispatch::Queued => Queued,
            Dispatch::Sandbox => Sandbox,
            Dispatch::Failed => Failed,
            Dispatch::NotSent => match self.error {
                Some(Cause::NotSupported) => NotSupported,
                Some(Cause::NotPeppol) => NotPeppol,
                Some(Cause::Unavailable) => Unavailable,
                _ => NotSent,
            },
        };
        Receipt {
            delivery,
            id: self.id,
            message_id: self.message_id,
            retry_after: None,
        }
    }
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
                #[serde(alias = "code", deserialize_with = "crate::http::enum_string")]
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
        StatusCode::NOT_FOUND => NotFound,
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

// Keep recognizable rows even when the provider adds a different row shape.
#[derive(Debug, Default)]
pub struct AnswerHistory {
    pub items: Vec<HistoryItem>,
    pub incomplete: bool,
    pub fields: std::collections::BTreeSet<String>,
}

fn history(body: &str, key: &str) -> AnswerHistory {
    #[derive(Deserialize)]
    struct Row {
        #[serde(alias = "createdAt")]
        created_at: Timestamp,
        #[serde(alias = "responseCode", deserialize_with = "crate::http::enum_string")]
        response_code: AnswerStatus,
        #[serde(
            alias = "reasonCode",
            default,
            deserialize_with = "crate::http::optional_enum_string"
        )]
        reason_code: Option<AnswerReason>,
        reason: Option<String>,
        #[serde(flatten)]
        notification: Notification,
    }
    let mut result = AnswerHistory::default();
    let Ok(value) = serde_json::from_str::<Value>(body) else {
        result.incomplete = true;
        return result;
    };
    super::services::account::shape(&value, &mut result.fields, 0);
    result.fields.retain(|name| !name.contains(key));
    let Some(rows) = value.as_array().or_else(|| value["responses"].as_array())
        .or_else(|| value["items"].as_array()) else {
        result.incomplete = true;
        return result;
    };
    result.incomplete = value.get("hasMore").is_some_and(|more| more.as_bool() != Some(false));
    let mut ids = std::collections::BTreeSet::new();
    for item in rows {
        let Ok(JsonObject(row)) = serde_json::from_value::<JsonObject<Row>>(item.clone()) else {
            result.incomplete = true;
            continue;
        };
        let receipt = row.notification.receipt();
        if !receipt.id.is_some_and(|id| ids.insert(id)) || crate::http::contains_nul(item) {
            result.incomplete = true;
            continue;
        }
        result.items.push(HistoryItem {
            created_at: row.created_at,
            answer: Answer {
                status: row.response_code,
                reason_code: row.reason_code,
                reason: row.reason,
            },
            receipt,
        });
    }
    result.items.sort_by_key(|row| (row.created_at, row.receipt.id));
    result
}

impl Provider<'_> {
    pub async fn invoice_decision(&self, id: &str) -> Result<Decision, Failure> {
        serde_json::from_value(self.inbox_detail(id).await?).map_err(|_| Failure::invalid_response())
    }

    pub async fn invoice_answers(&self, id: &str) -> Result<AnswerHistory, Failure> {
        let provider = self.native()?;
        let body = provider
            .get(&["inbox", provider_id(id)?, "responses"])
            .await?;
        Ok(history(&body, provider.api_key))
    }

    /// One POST. A transport or decoding error after dispatch is indeterminate.
    pub async fn answer_invoice(
        &self,
        id: &str,
        approval: Option<Approval>,
        answer: &Answer,
    ) -> Result<Outcome, Failure> {
        let provider = self.native()?;
        let route = Route::select(approval, answer.status);
        let (endpoint, body) = route.request(answer)?;
        let url = provider.url(&["inbox", provider_id(id)?, endpoint]);
        let response = provider.request(url, Request::Answer(&body)).await?;
        outcome(route, id, response)
    }
}

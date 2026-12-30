use reqwest::StatusCode;
use serde::Deserialize;

use super::{Response, object};
use crate::Failure;

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum ErrorCode {
    IdempotencyKeyReused,
    IdempotencyInProgress,
    DuplicateInvoiceRef,
    ValidationFailed,
    ValidatorUnavailable,
    NotAuthorizedParticipant,
    NoSendPlan,
    XmlTooLarge,
    RateLimit,
    #[serde(rename = "queue_full")]
    QueueFull,
    #[serde(rename = "validation_busy")]
    ValidationBusy,
    #[serde(other)]
    Unknown,
}

impl ErrorCode {
    fn label(self) -> Option<&'static str> {
        Some(match self {
            Self::IdempotencyKeyReused => "IDEMPOTENCY_KEY_REUSED",
            Self::IdempotencyInProgress => "IDEMPOTENCY_IN_PROGRESS",
            Self::DuplicateInvoiceRef => "DUPLICATE_INVOICE_REF",
            Self::ValidationFailed => "VALIDATION_FAILED",
            Self::ValidatorUnavailable => "VALIDATOR_UNAVAILABLE",
            Self::NotAuthorizedParticipant => "NOT_AUTHORIZED_PARTICIPANT",
            Self::NoSendPlan => "NO_SEND_PLAN",
            Self::XmlTooLarge => "XML_TOO_LARGE",
            Self::RateLimit => "RATE_LIMIT",
            Self::QueueFull => "queue_full",
            Self::ValidationBusy => "validation_busy",
            Self::Unknown => return None,
        })
    }
}

// Decode the decision independently. Malformed optional details must not
// hide a known refusal.
#[derive(Deserialize)]
struct Refusal {
    #[serde(deserialize_with = "crate::http::enum_string")]
    error: ErrorCode,
}

#[derive(Deserialize)]
struct RefusalMessage {
    message: String,
}

impl Response {
    pub(super) fn failure(&self) -> Failure {
        let code = object::<Refusal>(&self.body)
            .map(|refusal| refusal.error)
            .unwrap_or(ErrorCode::Unknown);
        let code = if self.status == StatusCode::FORBIDDEN && code == ErrorCode::Unknown
            && object::<RefusalMessage>(&self.body).is_ok_and(|body| {
                body.message.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').any(|word| word == "NO_SEND_PLAN")
            })
        {
            ErrorCode::NoSendPlan
        } else {
            code
        };
        let pending = self.status == StatusCode::CONFLICT && code == ErrorCode::IdempotencyInProgress;
        Failure::http(
            self.status,
            code.label(),
            pending.then_some(true),
            self.retry_after,
        )
    }
}

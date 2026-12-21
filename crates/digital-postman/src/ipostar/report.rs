use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

use super::{Response, object};
use crate::http::JsonObject;
use crate::validation::{Findings, display_text, safe_context, validation_metadata};
use crate::{DeliveryStatus, Failure, Outcome, Severity, TransferStatus, ValidationResult};

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Flag {
    Fatal,
    Warning,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Finding {
    rule_id: String,
    message: String,
    location: Option<String>,
    #[serde(deserialize_with = "crate::http::enum_string")]
    flag: Flag,
    #[serde(flatten)]
    context: BTreeMap<String, Value>,
}

impl Finding {
    fn key(&self) -> (&str, Option<&str>, &str) {
        (&self.rule_id, self.location.as_deref(), &self.message)
    }

    fn safe(&self) -> bool {
        self.context
            .iter()
            .all(|(name, value)| safe_context(name, value))
    }

    fn record(&self, findings: &mut Findings) -> Option<()> {
        if !self.safe() {
            return None;
        }
        let severity = match self.flag {
            Flag::Fatal => Severity::Error,
            Flag::Warning => Severity::Warning,
        };
        findings.add(
            severity,
            &self.rule_id,
            self.location.as_deref(),
            &self.message,
        )
    }
}

pub(super) fn validation(body: &str) -> Option<ValidationResult> {
    #[derive(Deserialize)]
    struct Report {
        valid: bool,
        errors: u32,
        issues: Vec<JsonObject<Finding>>,
        #[serde(default)]
        warnings: Vec<JsonObject<Finding>>,
        validator: Option<JsonObject<Value>>,
        #[serde(flatten)]
        extra: BTreeMap<String, Value>,
    }
    let report: Report = object(body).ok()?;
    if !validation_metadata(&report.extra)
        || report
            .validator
            .as_ref()
            .is_some_and(|v| !safe_context("validator", &v.0))
    {
        return None;
    }
    let mut findings = Findings::new("iPoštár");
    let mut seen = HashSet::new();
    for JsonObject(issue) in &report.issues {
        issue.record(&mut findings)?;
        if issue.flag == Flag::Warning {
            seen.insert(issue.key());
        }
    }
    // /validate repeats warnings from issues. Check the duplicate list too:
    // no contradictory or malformed finding may authorize dispatch.
    for JsonObject(warning) in &report.warnings {
        if warning.flag != Flag::Warning || !warning.safe() {
            return None;
        }
        if seen.insert(warning.key()) {
            warning.record(&mut findings)?;
        }
    }
    Some(findings.finish(report.valid && report.errors == 0))
}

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

#[derive(Deserialize, Default)]
struct Refusal {
    #[serde(default, deserialize_with = "crate::http::optional_enum_string")]
    error: Option<ErrorCode>,
    id: Option<std::num::NonZeroU64>,
    #[serde(default)]
    issues: Vec<JsonObject<Finding>>,
}

impl Response {
    pub(super) fn failure(&self) -> Failure {
        self.refusal().0
    }

    fn refusal(&self) -> (Failure, Refusal) {
        let refusal: Refusal = object(&self.body).unwrap_or_default();
        let pending = self.status == StatusCode::CONFLICT
            && refusal.error == Some(ErrorCode::IdempotencyInProgress);
        let failure = Failure::http(
            self.status,
            refusal.error.and_then(ErrorCode::label),
            pending.then_some(true),
            self.retry_after,
        );
        (failure, refusal)
    }

    pub(super) fn outcome(self, invoice_number: &str) -> Outcome {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Answer {
            id: std::num::NonZeroU64,
            #[serde(deserialize_with = "crate::http::enum_string")]
            status: TransferStatus,
            invoice_ref: String,
            sandbox: bool,
            #[serde(default)]
            warnings: Vec<JsonObject<Finding>>,
            #[serde(flatten)]
            extra: BTreeMap<String, Value>,
        }
        let status = i32::from(self.status.as_u16());
        if !self.status.is_success() {
            let (failure, refusal) = self.refusal();
            let mut outcome = failure.outcome();
            if self.status == StatusCode::CONFLICT
                && refusal.error != Some(ErrorCode::IdempotencyInProgress)
            {
                // Duplicate reference and key reuse do not establish that
                // the earlier submission contained our exact document.
                outcome.status = DeliveryStatus::Unconfirmed;
                if refusal.error == Some(ErrorCode::DuplicateInvoiceRef)
                    && let Some(id) = refusal.id
                {
                    outcome.provider_document_id = id.to_string();
                }
            }
            if refusal.error == Some(ErrorCode::ValidationFailed) {
                if let Some(details) = details(&refusal.issues) {
                    outcome.response.push_str(&details);
                }
            }
            return outcome;
        }
        let mut outcome = Outcome::new(
            DeliveryStatus::Unconfirmed,
            status,
            "Unconfirmed iPoštár submission".into(),
        );
        outcome.replayed = self.replayed;
        let Ok(answer) = object::<Answer>(&self.body) else {
            return outcome;
        };
        if answer.invoice_ref != invoice_number {
            return outcome;
        }
        outcome.sandbox = Some(answer.sandbox);
        outcome.provider_document_id = answer.id.to_string();
        outcome.transfer = Some(answer.status);
        if matches!(self.status, StatusCode::ACCEPTED | StatusCode::OK)
            && answer.status == TransferStatus::Queued
            && answer
                .extra
                .iter()
                .all(|(name, value)| safe_context(name, value))
            && answer
                .warnings
                .iter()
                .all(|finding| finding.0.flag == Flag::Warning)
            && let Some(details) = details(&answer.warnings)
        {
            outcome.status = DeliveryStatus::Accepted;
            outcome.response = if self.replayed {
                format!("QUEUED (Idempotent-Replayed){details}")
            } else {
                format!("QUEUED{details}")
            };
        }
        outcome
    }
}

fn details(issues: &[JsonObject<Finding>]) -> Option<String> {
    let mut findings = Findings::new("iPoštár");
    for JsonObject(issue) in issues {
        issue.record(&mut findings)?;
    }
    let mut details = String::new();
    for issue in findings.finish(true).issues {
        details.push_str(&format!("\n{} {}", issue.path, issue.message));
        if details.len() > 3900 {
            // Leave room for the status and replay indicator.
            details = display_text(&details, 975);
            break;
        }
    }
    Some(details)
}

//! What the postman said about one submission, kept with the delivery so the
//! list can explain it later in the reader's own language.

use digital_postman::SubmissionIssue;
use serde::{Deserialize, Serialize};

use super::storage::DeliveryStatus;

#[derive(Default, Deserialize, Serialize)]
pub(crate) struct Submission {
    pub issue: Option<SubmissionIssue>,
    /// The end of the pause the provider asked for.
    pub wait_until: Option<jiff::Timestamp>,
    pub receiver_not_in_peppol: bool,
}

impl Submission {
    pub(super) fn of(outcome: &digital_postman::Outcome) -> Self {
        let wait = outcome.retry_after_seconds.and_then(|seconds| i64::try_from(seconds).ok());
        Self {
            issue: outcome.issue,
            wait_until: wait.and_then(|seconds| {
                jiff::Timestamp::now().checked_add(jiff::SignedDuration::from_secs(seconds)).ok()
            }),
            receiver_not_in_peppol: outcome.receiver_not_in_peppol,
        }
    }

    /// Whether the invoice can be sent again, when and why it was refused.
    /// Empty if the provider gave no typed reason. Its own words stay apart.
    pub(super) fn advice(&self, status: DeliveryStatus, now: jiff::Timestamp) -> String {
        use SubmissionIssue::*;
        let Some(issue) = self.issue else { return String::new() };
        let (plain, waiting) = match (status, issue) {
            (DeliveryStatus::Rejected, NumberTaken) => return crate::i18n::text("server-postman-number-used"),
            (DeliveryStatus::Unconfirmed, DuplicateUnverified) => return crate::i18n::text("server-postman-number-check"),
            (DeliveryStatus::Rejected, InProgress | DuplicateUnverified) => return String::new(),
            (DeliveryStatus::Rejected, _) => ("server-postman-not-sent", "server-postman-not-sent-wait"),
            (DeliveryStatus::Failed, _) => ("server-postman-uncertain", "server-postman-uncertain-wait"),
            _ => return String::new(),
        };
        let reason = match issue {
            InvalidDocument => "server-postman-why-unreadable",
            Validation => "server-postman-why-rules",
            Unauthorized => "server-postman-why-key",
            Credit => "server-postman-why-credit",
            SendPlan => "server-postman-why-plan",
            Participant => "server-postman-why-company",
            Denied => "server-postman-why-denied",
            QueueFull | ValidationBusy => "server-postman-why-busy",
            RateLimit => "server-postman-why-limit",
            ValidatorUnavailable => "server-postman-why-validator",
            InProgress => "server-postman-why-first",
            KeyReused | DuplicateUnverified | NumberTaken => "server-postman-why-other",
        };
        let left = self.wait_until.map_or(0, |until| until.duration_since(now).as_secs());
        let next = if left > 0 {
            crate::i18n::text_args(waiting, &[("seconds", left.to_string())])
        } else {
            crate::i18n::text(plain)
        };
        format!("{next}\n{}", crate::i18n::text(reason))
    }
}

#[test]
fn a_refusal_can_be_sent_again_and_keeps_the_whole_wait() {
    let now = jiff::Timestamp::UNIX_EPOCH;
    let submission = |issue, wait: Option<i64>| Submission {
        issue: Some(issue),
        wait_until: wait.map(|seconds| now + jiff::SignedDuration::from_secs(seconds)),
        receiver_not_in_peppol: false,
    };
    let busy = submission(SubmissionIssue::RateLimit, Some(3600));
    let text = busy.advice(DeliveryStatus::Rejected, now);
    assert!(text.starts_with("Not sent. You can send it again in 3600 s.\n"), "{text}");
    let later = busy.advice(DeliveryStatus::Rejected, now + jiff::SignedDuration::from_secs(3600));
    assert!(later.starts_with("Not sent. You can send it again.\n"), "{later}");
    let credit = submission(SubmissionIssue::Credit, None);
    assert!(credit.advice(DeliveryStatus::Rejected, now).contains("Credit"));
    // After a lost answer the same refusal must not claim that nothing was sent.
    assert!(!credit.advice(DeliveryStatus::Failed, now).contains("Not sent"));
    let used = submission(SubmissionIssue::NumberTaken, None).advice(DeliveryStatus::Rejected, now);
    assert!(used.contains("number"), "{used}");
    assert!(credit.advice(DeliveryStatus::Accepted, now).is_empty());
}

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
    /// Only a try. Its sandbox account was activated before it finished.
    #[serde(default)]
    pub let_go: bool,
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
            let_go: false,
        }
    }

    /// The refusal says nothing about the invoice, so nothing on it needs a change.
    pub(super) fn outside_invoice(&self) -> bool {
        use SubmissionIssue::*;
        matches!(self.issue, Some(Unauthorized | Credit | SendPlan | Participant | Denied | QueueFull
            | ValidationBusy | RateLimit | Paused | ValidatorUnavailable | LostAnswer))
    }

    /// The historical outcome, provider wait and reason for a refusal.
    /// Empty if the provider gave no typed reason. Its own words stay apart.
    pub(super) fn advice(&self, status: DeliveryStatus, now: jiff::Timestamp) -> String {
        use SubmissionIssue::*;
        if self.let_go {
            return crate::i18n::text("server-postman-let-go");
        }
        let Some(issue) = self.issue else { return String::new() };
        let (plain, waiting) = match (status, issue) {
            (DeliveryStatus::Rejected, NumberTaken) => return crate::i18n::text("server-postman-number-used"),
            (DeliveryStatus::Unconfirmed, DuplicateUnverified) => return crate::i18n::text("server-postman-number-check"),
            (DeliveryStatus::Rejected, InProgress | DuplicateUnverified) => return String::new(),
            (DeliveryStatus::Rejected, _) => ("server-postman-not-sent", "server-postman-not-sent-wait"),
            (DeliveryStatus::Failed, _) => ("server-postman-uncertain", "server-postman-uncertain-wait"),
            _ => return String::new(),
        };
        let left = self.wait_until.map(|until| until.duration_since(now)).filter(|left| left.is_positive());
        let next = match left {
            Some(left) => crate::i18n::text_args(waiting, &[
                ("seconds", (left.as_secs() + i64::from(left.subsec_nanos() > 0)).to_string()),
            ]),
            None => crate::i18n::text(plain),
        };
        let reason = match issue {
            // Whether the invoice is there is all that a lost answer leaves open.
            LostAnswer if status == DeliveryStatus::Failed => return next,
            LostAnswer => "server-postman-why-silent",
            Paused => return match self.wait_until.filter(|_| left.is_some()) {
                Some(until) => format!("{next}\n{}", super::postman::problem::paused(until)),
                None => next,
            },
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
        format!("{next}\n{}", crate::i18n::text(reason))
    }
}

#[test]
fn uncertain_submissions_require_verification_and_refusals_keep_the_provider_wait() {
    let now = jiff::Timestamp::UNIX_EPOCH;
    let submission = |issue, wait: Option<i64>| Submission {
        issue: Some(issue),
        wait_until: wait.map(|seconds| now + jiff::SignedDuration::from_secs(seconds)),
        ..Default::default()
    };
    let busy = submission(SubmissionIssue::RateLimit, Some(3600));
    let text = busy.advice(DeliveryStatus::Rejected, now);
    assert!(text.starts_with("Not sent. Review the provider’s response. The provider requested a pause of 3600 s.\n"), "{text}");
    let later = busy.advice(DeliveryStatus::Rejected, now + jiff::SignedDuration::from_secs(3600));
    assert!(later.starts_with("Not sent. Review the provider’s response.\n"), "{later}");
    let credit = submission(SubmissionIssue::Credit, None);
    assert!(credit.advice(DeliveryStatus::Rejected, now).contains("Credit"));
    // After a lost answer the same refusal must not claim that nothing was sent.
    assert!(!credit.advice(DeliveryStatus::Failed, now).contains("Not sent"));
    assert!(credit.outside_invoice() && !submission(SubmissionIssue::Validation, None).outside_invoice());
    // Nobody knows more than the one sentence, so nothing stands beside it.
    let lost = submission(SubmissionIssue::LostAnswer, None).advice(DeliveryStatus::Failed, now);
    assert_eq!(lost, crate::i18n::text("server-postman-uncertain"));
    assert!(lost.contains("verified outcome"));
    let delayed = busy.advice(DeliveryStatus::Failed, now);
    assert!(delayed.starts_with(&lost) && delayed.contains("3600 s."));
    for message in [&text, &later, &lost, &delayed] {
        assert!(!message.contains("send it again") && !message.contains("cannot go out twice"));
    }
    let paused = submission(SubmissionIssue::Paused, Some(3600));
    assert!(paused.advice(DeliveryStatus::Rejected, now).ends_with("until 1970-01-01T01:00:00Z. The program keeps to it."));
    let over = paused.advice(DeliveryStatus::Rejected, now + jiff::SignedDuration::from_secs(3600));
    assert_eq!(over, crate::i18n::text("server-postman-not-sent"));
    let used = submission(SubmissionIssue::NumberTaken, None).advice(DeliveryStatus::Rejected, now);
    assert!(used.contains("number"), "{used}");
    assert!(credit.advice(DeliveryStatus::Accepted, now).is_empty());
}

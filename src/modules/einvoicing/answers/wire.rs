use super::{
    history::{Entry, Journal},
    invalid, rules,
};
use crate::modules::einvoicing::postman;
use common::proto::kompress::einvoicing as api;
use digital_postman::{Approval, answers::*};
use jiff::Timestamp;
use tonic::Status;
use uuid::Uuid;

fn read_status(value: i32) -> Result<AnswerStatus, Status> {
    Ok(
        match api::AnswerStatus::try_from(value).map_err(|_| invalid())? {
            api::AnswerStatus::Received => AnswerStatus::Received,
            api::AnswerStatus::InProcess => AnswerStatus::InProcess,
            api::AnswerStatus::Disputed => AnswerStatus::Disputed,
            api::AnswerStatus::ConditionallyAccepted => AnswerStatus::ConditionallyAccepted,
            api::AnswerStatus::Rejected => AnswerStatus::Rejected,
            api::AnswerStatus::Accepted => AnswerStatus::Accepted,
            api::AnswerStatus::Paid => AnswerStatus::Paid,
            api::AnswerStatus::Unspecified => return Err(invalid()),
        },
    )
}

fn read_reason(value: i32) -> Result<AnswerReason, Status> {
    Ok(
        match api::AnswerReason::try_from(value).map_err(|_| invalid())? {
            api::AnswerReason::NoIssue => AnswerReason::NoIssue,
            api::AnswerReason::Reference => AnswerReason::Reference,
            api::AnswerReason::LegalInformation => AnswerReason::LegalInformation,
            api::AnswerReason::UnknownRecipient => AnswerReason::UnknownRecipient,
            api::AnswerReason::Quality => AnswerReason::Quality,
            api::AnswerReason::Delivery => AnswerReason::Delivery,
            api::AnswerReason::Price => AnswerReason::Price,
            api::AnswerReason::Quantity => AnswerReason::Quantity,
            api::AnswerReason::Items => AnswerReason::Items,
            api::AnswerReason::PaymentTerms => AnswerReason::PaymentTerms,
            api::AnswerReason::PartialPayment => AnswerReason::PartialPayment,
            api::AnswerReason::UnrecognizedTransaction => AnswerReason::UnrecognizedTransaction,
            api::AnswerReason::FinanceTerms => AnswerReason::FinanceTerms,
            api::AnswerReason::Other => AnswerReason::Other,
            api::AnswerReason::Unspecified => return Err(invalid()),
        },
    )
}

pub(super) fn read(value: &api::InvoiceAnswer) -> Result<Answer, Status> {
    let mut answer = Answer {
        status: read_status(value.status)?,
        reason_code: value.reason_code.map(read_reason).transpose()?,
        reason: (!value.reason.trim().is_empty()).then(|| value.reason.clone()),
    };
    // A sentence alone is a valid reason, including for RE, UQ and CA.
    if answer.reason.is_some() && answer.reason_code.is_none() {
        answer.reason_code = Some(AnswerReason::Other);
    }
    if !rules::valid(&answer) {
        return Err(invalid());
    }
    Ok(answer)
}

pub(super) fn private_decision(value: &api::InvoiceAnswer) -> Result<Answer, Status> {
    let status = read_status(value.status)?;
    if !matches!(status, AnswerStatus::Accepted | AnswerStatus::Rejected) {
        return Err(invalid());
    }
    if value.reason_code.is_some() || !value.reason.is_empty() {
        return read(value);
    }
    Ok(Answer { status, reason_code: None, reason: None })
}

fn status(value: AnswerStatus) -> i32 {
    let code = match value {
        AnswerStatus::Received => api::AnswerStatus::Received,
        AnswerStatus::InProcess => api::AnswerStatus::InProcess,
        AnswerStatus::Disputed => api::AnswerStatus::Disputed,
        AnswerStatus::ConditionallyAccepted => api::AnswerStatus::ConditionallyAccepted,
        AnswerStatus::Rejected => api::AnswerStatus::Rejected,
        AnswerStatus::Accepted => api::AnswerStatus::Accepted,
        AnswerStatus::Paid => api::AnswerStatus::Paid,
    };
    code.into()
}

fn reason(value: AnswerReason) -> i32 {
    let code = match value {
        AnswerReason::NoIssue => api::AnswerReason::NoIssue,
        AnswerReason::Reference => api::AnswerReason::Reference,
        AnswerReason::LegalInformation => api::AnswerReason::LegalInformation,
        AnswerReason::UnknownRecipient => api::AnswerReason::UnknownRecipient,
        AnswerReason::Quality => api::AnswerReason::Quality,
        AnswerReason::Delivery => api::AnswerReason::Delivery,
        AnswerReason::Price => api::AnswerReason::Price,
        AnswerReason::Quantity => api::AnswerReason::Quantity,
        AnswerReason::Items => api::AnswerReason::Items,
        AnswerReason::PaymentTerms => api::AnswerReason::PaymentTerms,
        AnswerReason::PartialPayment => api::AnswerReason::PartialPayment,
        AnswerReason::UnrecognizedTransaction => api::AnswerReason::UnrecognizedTransaction,
        AnswerReason::FinanceTerms => api::AnswerReason::FinanceTerms,
        AnswerReason::Other => api::AnswerReason::Other,
    };
    code.into()
}

fn delivery(value: AnswerDelivery) -> i32 {
    let code = match value {
        AnswerDelivery::Sent => api::AnswerDelivery::Sent,
        AnswerDelivery::Queued => api::AnswerDelivery::Queued,
        AnswerDelivery::Sandbox => api::AnswerDelivery::Sandbox,
        AnswerDelivery::Failed => api::AnswerDelivery::Failed,
        AnswerDelivery::NotSupported => api::AnswerDelivery::NotSupported,
        AnswerDelivery::NotPeppol => api::AnswerDelivery::NotPeppol,
        AnswerDelivery::Unavailable => api::AnswerDelivery::Unavailable,
        AnswerDelivery::NotSent => api::AnswerDelivery::NotSent,
        AnswerDelivery::Unknown => api::AnswerDelivery::Unknown,
        AnswerDelivery::Forbidden => api::AnswerDelivery::Forbidden,
        AnswerDelivery::Invalid => api::AnswerDelivery::Invalid,
        AnswerDelivery::Conflict => api::AnswerDelivery::Conflict,
        AnswerDelivery::BadRequest => api::AnswerDelivery::BadRequest,
        AnswerDelivery::RateLimited => api::AnswerDelivery::RateLimited,
        AnswerDelivery::Unauthorized => api::AnswerDelivery::Unauthorized,
        AnswerDelivery::NotFound => api::AnswerDelivery::NotFound,
    };
    code.into()
}

pub(super) fn approval(value: Option<Approval>) -> api::ProviderApproval {
    match value {
        Some(Approval::Approved) => api::ProviderApproval::Approved,
        Some(Approval::Rejected) => api::ProviderApproval::Rejected,
        Some(Approval::Pending) => api::ProviderApproval::Pending,
        None => api::ProviderApproval::Unspecified,
    }
}

fn decision(value: &Decision) -> api::InvoiceDecision {
    api::InvoiceDecision {
        approval: approval(value.approval).into(),
        decided_at: value
            .approval_at
            .map(|at| at.to_string())
            .unwrap_or_default(),
        decided_by: value.approval_by.clone().unwrap_or_default(),
        note: value.approval_note.clone().unwrap_or_default(),
    }
}

/// A decision made here has the time it was made, not the one the postman took it.
fn made_at(decision: api::InvoiceDecision, entry: Option<&Entry>) -> api::InvoiceDecision {
    match entry.filter(|entry| entry.decision_only) {
        Some(entry) => api::InvoiceDecision { decided_at: entry.created_at.to_string(), ..decision },
        None => decision,
    }
}

impl Entry {
    fn to_proto(&self) -> api::InvoiceAnswerEntry {
        api::InvoiceAnswerEntry {
            answer: Some(api::InvoiceAnswer {
                status: status(self.answer.status),
                reason_code: self.answer.reason_code.map(reason),
                reason: self.answer.reason.clone().unwrap_or_default(),
            }),
            created_at: self.created_at.to_string(),
            delivery: delivery(self.receipt.delivery),
            provider_id: self.receipt.id.map(|id| id.to_string()).unwrap_or_default(),
            message_id: self.receipt.message_id.clone().unwrap_or_default(),
            saved_decision: self.saved_decision.as_ref().map(|saved| made_at(decision(saved), Some(self))),
            retry_after_seconds: self.receipt.retry_after,
            resolution: self.resolution.as_ref().map(|record| api::InvoiceAnswerResolution {
                finding: match record.finding {
                    super::history::Finding::Sent => api::InvoiceAnswerFinding::Sent,
                    super::history::Finding::NotSent => api::InvoiceAnswerFinding::NotSent,
                }.into(),
                recorded_by: record.name.clone(),
                recorded_at: record.recorded_at.to_string(),
            }),
            from_postman: self.attempt.is_none(),
            decision_only: self.decision_only,
        }
    }
}

impl Journal {
    /// The decision that counts, for the checklist, with its entry when it was
    /// made here. The person of a mere answer to the supplier is not known by name.
    pub fn local(&self) -> Option<(Option<Uuid>, api::LocalDecision)> {
        let decided = self.decided()?;
        let own = self.own();
        let (at, by, note) = if self.decision.approval == Some(decided) {
            let at = own.map(|entry| entry.created_at).or(self.decision.approval_at);
            (at, self.decision.approval_by.clone(), self.decision.approval_note.clone())
        } else {
            let answered = |entry: &&Entry| match entry.answer.status {
                AnswerStatus::Rejected => decided == Approval::Rejected,
                AnswerStatus::Accepted | AnswerStatus::Paid => decided == Approval::Approved,
                _ => false,
            };
            (self.entries.iter().rev().find(answered).map(|entry| entry.created_at), None, None)
        };
        Some((own.and_then(|entry| entry.attempt), api::LocalDecision {
            approval: approval(Some(decided)).into(),
            decided_at: at.map(|at| at.to_string()).unwrap_or_default(),
            decided_by: by.unwrap_or_default(),
            note: note.unwrap_or_default(),
            postman_waiting: false,
            postman_refused: String::new(),
            verified_ibans: self.verified_ibans().to_vec(),
        }))
    }

    pub fn summary(&self, received: Option<Timestamp>) -> Result<api::InvoiceAnswerSummary, Status> {
        Ok(api::InvoiceAnswerSummary {
            latest: self.latest().map(Entry::to_proto),
            answer_by: match received {
                Some(at) if !self.entries.iter().any(Entry::communicated) => rules::answer_by(at)?.to_string(),
                _ => String::new(),
            },
            environment: postman::environment(self.sandbox).into(),
        })
    }

    pub fn view(
        &self,
        received: Option<Timestamp>,
        revision: Option<Uuid>,
        state: api::AnswerViewState,
        may_answer: bool,
    ) -> Result<api::InvoiceAnswers, Status> {
        let fresh = matches!(
            state,
            api::AnswerViewState::Current | api::AnswerViewState::Changed | api::AnswerViewState::LimitedHistory
                // While the present decision is not read, the pending one blocks.
                | api::AnswerViewState::DecisionNotSaved | api::AnswerViewState::DecisionUncertain
        );
        let allowed = rules::ALL
            .into_iter()
            .filter(|&next| may_answer && fresh && revision.is_some() && self.allows(next))
            .map(status)
            .collect();
        Ok(api::InvoiceAnswers {
            summary: Some(self.summary(received)?),
            decision: Some(made_at(decision(&self.decision), self.own())),
            history: self.entries.iter().map(Entry::to_proto).collect(),
            allowed,
            revision: revision.map(|id| id.to_string()).unwrap_or_default(),
            state: state.into(),
            history_read: api::InvoiceHistoryRead::Unspecified.into(),
            can_decide: may_answer && revision.is_some() && match state {
                api::AnswerViewState::NotFound => self.can_keep(),
                _ => fresh && self.can_decide(),
            },
            can_resolve: may_answer && self.resolvable().is_some_and(|id| !super::sending::active(id)),
            problem: None,
        })
    }
}

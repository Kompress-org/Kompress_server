//! A buyer's answer belongs to one settled invoice and its original account.
mod history;
mod rules;
mod store;
#[cfg(test)]
mod tests;
mod wire;

use super::{postman, sending};
use crate::db::DatabaseContext;
use common::proto::kompress::einvoicing::{self as api, AnswerViewState as State};
use digital_postman::{
    Failure, FailureKind, Provider,
    answers::{Answer, AnswerDelivery, AnswerHistory, AnswerStatus, Outcome, Receipt},
};
use jiff::Timestamp;
use sqlx::Row;
use store::Invoice;
use api::InvoiceHistoryRead as HistoryRead;
use tonic::{Code, Status};
use uuid::Uuid;

pub(super) fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-invoice-answer-invalid")
}

pub(super) fn rejected(row: &sqlx::postgres::PgRow) -> Result<bool, Status> {
    let approval = row.get::<Option<i32>, _>("provider_approval")
        .map(api::ProviderApproval::try_from).transpose().map_err(crate::error::internal)?;
    let mut journal = store::journal(row)?;
    if let Some(approval) = approval {
        journal.decision.approval = (approval == api::ProviderApproval::Rejected)
            .then_some(digital_postman::Approval::Rejected);
    }
    Ok(journal.rejected())
}

pub(super) fn summary(
    row: &sqlx::postgres::PgRow,
    received: Option<Timestamp>,
) -> Result<Option<api::InvoiceAnswerSummary>, Status> {
    let protocol = super::protocol::Protocol::parse(row.get("answer_protocol"))?;
    if !protocol.postman().capabilities().invoice_answers || !row.get::<bool, _>("settled") || !row.get::<bool, _>("fetched") {
        return Ok(None);
    }
    let mut journal = store::journal(row)?;
    if journal.sandbox.is_none() {
        journal.sandbox = row.get("answer_sandbox");
    }
    journal.summary(received).map(Some)
}

fn account_error(error: Failure) -> Status {
    match error.http_status {
        401 => crate::i18n::status(Code::Unauthenticated, "server-postman-key"),
        403 => crate::i18n::status(Code::PermissionDenied, "server-invoice-answer-forbidden"),
        _ => super::provider_failed(error),
    }
}

fn failure(error: Failure) -> State {
    match error.http_status {
        401 => State::Unauthorized,
        403 => State::Forbidden,
        404 => State::NotFound,
        429 => State::RateLimited,
        _ if error.kind == FailureKind::InvalidResponse => State::Incomplete,
        _ => State::Offline,
    }
}

impl Invoice {
    fn view(&self, state: State, may_answer: bool) -> Result<api::InvoiceAnswers, Status> {
        let mut view = self.journal.view(self.received, self.revision, state, may_answer)?;
        view.history_read = self.history_read.into();
        Ok(view)
    }

    async fn refresh(
        &mut self,
        db: &DatabaseContext,
        profile: &str,
        provider: Provider<'_>,
        sandbox: Option<bool>,
    ) -> Result<State, Status> {
        if self.journal.sandbox.is_some() && self.journal.sandbox != sandbox {
            return Ok(State::Incomplete);
        }
        let mut next = self.journal.clone();
        next.sandbox = sandbox;
        self.history_read = match provider.invoice_answers(&self.remote).await {
            Ok(AnswerHistory::Empty) => HistoryRead::Complete,
            Ok(AnswerHistory::Unrecognized) => HistoryRead::Incomplete,
            Err(error) if error.http_status == 403 => HistoryRead::Forbidden,
            // Treat a missing route as such only if the invoice itself exists.
            Err(error) if matches!(error.http_status, 404 | 405) => HistoryRead::NotOffered,
            Err(error) => {
                // Transport failures, throttling and upstream outages can hide
                // a newer portal decision. Never proceed to the POST.
                let state = match error.http_status {
                    401 => State::Unauthorized,
                    429 => State::RateLimited,
                    _ => State::Offline,
                };
                self.history_read = HistoryRead::TemporaryFailure;
                return Ok(state);
            }
        };
        next.decision = match provider.invoice_decision(&self.remote).await {
            Ok(decision) => decision,
            Err(error) => {
                if self.history_read == HistoryRead::NotOffered {
                    self.history_read = HistoryRead::Unspecified;
                }
                return Ok(failure(error));
            }
        };
        // A private decision never creates an unresolved supplier message.
        // After a lost reply, read the decision before another person can edit it.
        if next.pending_decision.is_some_and(|id| !sending::active(id)) {
            next.pending_decision = None;
        }
        self.replace(db, profile, next).await?;
        Ok(if self.history_read == HistoryRead::Complete {
            State::Current
        } else {
            State::LimitedHistory
        })
    }
}

pub(super) struct Confirmation {
    revision: Uuid,
    actor: Uuid,
    answer: Answer,
    notify_supplier: bool,
    approval_note: Option<String>,
}

impl Confirmation {
    pub fn read(input: &api::SendInvoiceAnswerRequest, actor: Uuid) -> Result<Self, Status> {
        let value = input.answer.as_ref().ok_or_else(invalid)?;
        let answer = if input.notify_supplier {
            wire::read(value)?
        } else {
            wire::private_decision(value)?
        };
        let note = input.approval_note.trim();
        if note.contains('\0') || (input.notify_supplier && answer.status != AnswerStatus::Accepted && !note.is_empty()) {
            return Err(invalid());
        }
        Ok(Self {
            revision: input.revision.parse().map_err(|_| invalid())?,
            actor,
            answer,
            notify_supplier: input.notify_supplier,
            approval_note: (!note.is_empty()).then(|| note.to_owned()),
        })
    }
}

pub(super) async fn open(
    db: &DatabaseContext,
    input: &api::GetReceivedDocumentRequest,
    may_answer: bool,
    confirmed: Option<Confirmation>,
) -> Result<api::InvoiceAnswers, Status> {
    let mut invoice = Invoice::load(db, input).await?;
    let profile = &input.profile_name;
    let channel = invoice.channel.clone();
    let (provider, sandbox) =
        match postman::authenticate_with(db, profile, invoice.schema, &channel, account_error).await {
            Ok(account) => account,
            Err(status) => {
                let state = match status.code() {
                    Code::PermissionDenied => State::Forbidden,
                    Code::Unauthenticated => State::Unauthorized,
                    Code::Aborted => return Err(status),
                    _ => State::Offline,
                };
                return invoice.view(state, may_answer);
            }
        };
    let state = invoice.refresh(db, profile, provider, sandbox).await?;
    let Some(confirmation) = confirmed else {
        return invoice.view(state, may_answer);
    };
    if !matches!(state, State::Current | State::LimitedHistory) || !may_answer {
        return invoice.view(state, may_answer);
    }
    if invoice.revision != Some(confirmation.revision) {
        return invoice.view(State::Changed, true);
    }
    let mut next = invoice.journal.clone();
    if !confirmation.notify_supplier {
        if !next.can_decide() {
            return Err(invalid());
        }
        let attempt = Uuid::new_v4();
        let sending = sending::Guard::start(attempt);
        next.pending_decision = Some(attempt);
        invoice.replace(db, profile, next).await?;
        let result = provider.decide_invoice(
            &invoice.remote, confirmation.answer.status, confirmation.approval_note.as_deref(),
        ).await;
        match result {
            Ok(decision) => {
                let mut saved = invoice.journal.clone();
                saved.decision = decision;
                saved.pending_decision = None;
                invoice.replace(db, profile, saved).await?;
                return invoice.view(state, true);
            }
            Err(error) => {
                drop(sending);
                if matches!(error.http_status, 401 | 403 | 404 | 429) {
                    return invoice.view(failure(error), true);
                }
                // A conflict or lost decision reply requires a fresh view.
                // Do not change the route or repeat the request.
                let current = invoice.refresh(db, profile, provider, sandbox).await?;
                return invoice.view(match current {
                    State::Current | State::LimitedHistory => State::Changed,
                    other => other,
                }, true);
            }
        }
    }
    if !next.can_send(&confirmation.answer)
        || (confirmation.approval_note.is_some() && !next.can_decide())
    {
        return Err(invalid());
    }

    let attempt = next.reserve(confirmation.actor, confirmation.answer.clone());
    let _sending = sending::Guard::start(attempt);
    invoice.replace(db, profile, next).await?;
    let outcome = provider
        .answer_invoice(
            &invoice.remote,
            invoice.journal.decision.approval,
            &confirmation.answer,
            confirmation.approval_note.as_deref(),
        )
        .await
        .unwrap_or_else(|error| Outcome {
            decision: None,
            receipt: Receipt::new(if error.kind == FailureKind::Configuration {
                AnswerDelivery::BadRequest
            } else {
                AnswerDelivery::Unknown
            }),
        });
    let conflict = outcome.receipt.delivery == AnswerDelivery::Conflict;
    let reread = conflict || (outcome.decision.is_none()
        && outcome.receipt.delivery == AnswerDelivery::NotSupported);
    invoice.finish(db, attempt, outcome).await?;
    drop(_sending);
    if reread {
        let previous = invoice.revision;
        let state = invoice.refresh(db, profile, provider, sandbox).await?;
        return invoice.view(
            if matches!(state, State::Current | State::LimitedHistory) && (conflict || invoice.revision != previous) {
                State::Changed
            } else {
                state
            },
            true,
        );
    }
    invoice.view(state, true)
}

pub(super) async fn resolve(
    db: &DatabaseContext,
    input: &api::ResolveInvoiceAnswerRequest,
    actor: Uuid,
) -> Result<api::InvoiceAnswers, Status> {
    let document = input.document.as_ref().ok_or_else(invalid)?;
    let finding = match input.finding() {
        api::InvoiceAnswerFinding::Sent => history::Finding::Sent,
        api::InvoiceAnswerFinding::NotSent => history::Finding::NotSent,
        api::InvoiceAnswerFinding::Unspecified => return Err(invalid()),
    };
    let revision: Uuid = input.revision.parse().map_err(|_| invalid())?;
    // Recheck the portal before accepting a manual finding.
    let mut latest = open(db, document, true, None).await?;
    if latest.revision != input.revision || !latest.can_resolve {
        if matches!(latest.state(), State::Current | State::LimitedHistory) {
            latest.state = State::Changed.into();
        }
        return Ok(latest);
    }
    let mut invoice = Invoice::load(db, document).await?;
    if invoice.revision != Some(revision) {
        return Err(postman::changed());
    }
    let name = sqlx::query_scalar::<_, String>("SELECT username FROM users WHERE id = $1")
        .bind(actor).fetch_one(db.pool()).await.map_err(crate::error::database)?;
    let mut next = invoice.journal.clone();
    next.resolve(history::Resolution { actor, name, recorded_at: Timestamp::now(), finding })?;
    invoice.replace_history(db, &document.profile_name, next).await?;
    invoice.history_read = latest.history_read();
    invoice.view(latest.state(), true)
}

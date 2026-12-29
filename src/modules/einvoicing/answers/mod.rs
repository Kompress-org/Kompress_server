//! A buyer's answer belongs to one settled invoice and its original account.
pub(super) mod decide;
mod history;
mod rules;
mod states;
mod store;
#[cfg(test)]
mod tests;
mod wire;

use super::{postman::{self, problem::Problem}, sending};
use crate::db::DatabaseContext;
use common::proto::kompress::einvoicing::{self as api, AnswerViewState as State, PostmanProblemKind as ProblemKind};
use digital_postman::{
    Approval, Failure, FailureKind, Provider,
    answers::{Answer, AnswerDelivery, AnswerStatus, Decision, Outcome, Receipt},
};
use jiff::Timestamp;
use sqlx::Row;
use store::Invoice;
use api::InvoiceHistoryRead as HistoryRead;
use tonic::{Code, Status};
use uuid::Uuid;

pub(super) use states::decided as decided_sql;

pub(super) fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-invoice-answer-invalid")
}

/// The newest decision known here, the same the views go by.
pub(super) fn approval(row: &sqlx::postgres::PgRow) -> Result<api::ProviderApproval, Status> {
    Ok(wire::approval(store::journal(row)?.decision.approval))
}

pub(super) fn rejected(row: &sqlx::postgres::PgRow) -> Result<bool, Status> {
    Ok(store::journal(row)?.decided() == Some(Approval::Rejected))
}

/// The decision that counts, with its entry in the journal when it was made here.
pub(super) fn decision(row: &sqlx::postgres::PgRow) -> Result<Option<(Option<Uuid>, api::LocalDecision)>, Status> {
    Ok(store::journal(row)?.local())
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

fn account_state(problem: Option<Problem>) -> State {
    match problem.map(|problem| problem.kind) {
        Some(ProblemKind::Key) => State::Unauthorized,
        Some(ProblemKind::Access) => State::Forbidden,
        Some(ProblemKind::Wait) => State::RateLimited,
        _ => State::Offline,
    }
}

fn failure(error: &Failure) -> State {
    match error.http_status {
        404 => State::Incomplete,
        _ if Problem::of(error).is_some() => account_state(Problem::of(error)),
        _ if error.kind == FailureKind::InvalidResponse => State::Incomplete,
        _ => State::Offline,
    }
}

impl Invoice {
    fn view(&self, state: State, may_answer: bool) -> Result<api::InvoiceAnswers, Status> {
        let mut view = self.journal.view(self.received, self.revision, state, may_answer)?;
        view.history_read = self.history_read.into();
        view.problem = self.problem.map(Problem::to_proto);
        // The postman keeps only the row of the document and already answered
        // that it does not have it. No message can ever go out.
        if self.content_deleted && self.journal.not_found() {
            view.allowed.clear();
        }
        Ok(view)
    }

    async fn refresh(
        &mut self,
        db: &DatabaseContext,
        profile: &str,
        provider: Provider<'_>,
        sandbox: Option<bool>,
    ) -> Result<State, Status> {
        self.problem = None;
        if self.journal.sandbox.is_some() && self.journal.sandbox != sandbox {
            return Ok(State::Incomplete);
        }
        let mut next = self.journal.clone();
        next.sandbox = sandbox;
        let mut missing = false;
        self.history_read = match provider.invoice_answers(&self.remote).await {
            Ok(history) => {
                next.include(history.answers);
                if history.complete { HistoryRead::Complete } else { HistoryRead::Incomplete }
            }
            Err(error) if error.http_status == 403 => HistoryRead::Forbidden,
            // Treat a missing route as such only if the invoice itself exists.
            Err(error) if matches!(error.http_status, 404 | 405 | 410) => {
                missing = error.http_status != 405;
                HistoryRead::NotOffered
            }
            Err(error) => {
                // Transport failures, throttling and upstream outages can hide
                // a newer portal decision. Never proceed to the POST.
                self.problem = Problem::of(&error);
                self.history_read = HistoryRead::TemporaryFailure;
                return Ok(account_state(self.problem));
            }
        };
        let told = provider.invoice_decision(&self.remote, self.search.as_deref()).await;
        // Without the content and outside the approvals nobody can ever decide
        // about the document there. It is as good as gone, only its row is left.
        let emptied = matches!(&told, Ok(Some(told)) if told.content_deleted && told.approval.is_none());
        match told {
            Ok(Some(told)) if !emptied => {
                self.told = told.approval;
                self.content_deleted = told.content_deleted;
                next.tell(told);
            }
            // The saved decision stays and is shown, but it may be an old one.
            // Nothing is offered until the present one is known.
            told => {
                let gone = emptied || (missing && provider.lacks_document(&self.remote).await);
                // Nobody will ever tell what became of a lost decision.
                if gone && next.pending_decision.is_some_and(|id| !sending::active(id)) {
                    next.pending_decision = None;
                }
                self.replace_history(db, profile, next).await?;
                if self.history_read == HistoryRead::NotOffered {
                    self.history_read = HistoryRead::Unspecified;
                }
                if gone {
                    return Ok(State::NotFound);
                }
                let Err(error) = told else { return Ok(State::Incomplete) };
                self.problem = Problem::of(&error);
                return Ok(failure(&error));
            }
        }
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

    /// Nobody can decide about the document at the postman, because it lost it
    /// for good or takes no decisions. This one counts here and nothing is sent.
    async fn keep(
        &mut self,
        db: &DatabaseContext,
        profile: &str,
        confirmation: Confirmation,
        state: State,
    ) -> Result<api::InvoiceAnswers, Status> {
        let mut next = self.journal.clone();
        if !next.can_keep() {
            return Err(invalid());
        }
        let name = username(db.pool(), confirmation.actor).await?;
        if next.own().is_none() {
            let earlier = next.decision.clone();
            let at = earlier.approval_at.or(self.updated).unwrap_or_else(Timestamp::now);
            next.remember(earlier, at);
        }
        next.keep(confirmation.actor, name, confirmation.answer, confirmation.approval_note);
        self.replace(db, profile, next).await?;
        self.view(state, true)
    }
}

pub(super) async fn username(executor: impl sqlx::PgExecutor<'_>, id: Uuid) -> Result<String, Status> {
    sqlx::query_scalar("SELECT username FROM users WHERE id = $1")
        .bind(id).fetch_one(executor).await.map_err(crate::error::database)
}

/// A message whose end nobody knows, unless it never left.
fn unanswered(error: Failure) -> Outcome {
    Outcome {
        decision: None,
        receipt: Receipt::new(if error.kind == FailureKind::Configuration {
            AnswerDelivery::BadRequest
        } else {
            AnswerDelivery::Unknown
        }),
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

    fn decides(&self, decision: &Decision) -> bool {
        match self.answer.status {
            AnswerStatus::Accepted => decision.approval == Some(Approval::Approved),
            AnswerStatus::Rejected => decision.approval == Some(Approval::Rejected),
            _ => false,
        }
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
        match postman::authenticate(db, profile, invoice.schema, &channel).await {
            Ok(account) => account,
            Err(status) if status.code() == Code::Aborted => return Err(status),
            Err(status) => {
                invoice.problem = Problem::in_status(&status);
                return invoice.view(account_state(invoice.problem), may_answer);
            }
        };
    let state = invoice.refresh(db, profile, provider, sandbox).await?;
    let Some(confirmation) = confirmed else {
        return invoice.view(state, may_answer);
    };
    let gone = state == State::NotFound;
    if !(gone || matches!(state, State::Current | State::LimitedHistory)) || !may_answer {
        return invoice.view(state, may_answer);
    }
    if invoice.revision != Some(confirmation.revision) {
        return invoice.view(State::Changed, true);
    }
    if gone {
        return match confirmation.notify_supplier {
            // Whoever wants the supplier to know has to hear that nobody can pass it on.
            true => invoice.view(state, true),
            false => invoice.keep(db, profile, confirmation, state).await,
        };
    }
    let mut next = invoice.journal.clone();
    // The document is back, but outside the approvals. The postman refuses every
    // decision there, so the one kept here is changed here.
    let ours = next.kept.is_some() && invoice.told.is_none();
    if !confirmation.notify_supplier {
        if ours {
            return invoice.keep(db, profile, confirmation, state).await;
        }
        // With a reason or outside the approvals it was meant to be kept here. The postman has the document again.
        if confirmation.answer.reason_code.is_some() || next.decision.approval.is_none() {
            return invoice.view(State::Changed, true);
        }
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
                saved.kept = None;
                invoice.replace(db, profile, saved).await?;
                return invoice.view(state, true);
            }
            Err(error) => {
                drop(sending);
                let gone = error.http_status == 410 || error.http_status == 404
                    && (invoice.content_deleted || provider.lacks_document(&invoice.remote).await);
                if gone {
                    let mut same = invoice.journal.clone();
                    same.pending_decision = None;
                    invoice.replace(db, profile, same).await?;
                    return invoice.keep(db, profile, confirmation, State::NotFound).await;
                }
                let problem = Problem::of(&error);
                let lost = error.kind == FailureKind::InvalidResponse
                    || problem.is_some_and(|problem| problem.kind == ProblemKind::NoAnswer);
                if problem.is_some() && !lost {
                    // Refused before the decision was looked at. The state shown still holds.
                    let mut same = invoice.journal.clone();
                    same.pending_decision = None;
                    invoice.replace(db, profile, same).await?;
                    invoice.problem = problem;
                    return invoice.view(State::DecisionNotSaved, true);
                }
                // A conflict or lost decision reply requires a fresh view.
                // Do not change the route or repeat the request.
                let before = invoice.journal.decision.clone();
                let read = invoice.refresh(db, profile, provider, sandbox).await?;
                if read == State::NotFound {
                    return invoice.view(read, true);
                }
                let changed = matches!(read, State::Current | State::LimitedHistory) && invoice.journal.decision != before;
                let state = match (lost, changed) {
                    (true, true) if confirmation.decides(&invoice.journal.decision) => return invoice.view(read, true),
                    (true, _) => State::DecisionUncertain,
                    (false, true) => State::Changed,
                    (false, false) => State::DecisionNotSaved,
                };
                invoice.problem = invoice.problem.or(problem);
                return invoice.view(state, true);
            }
        }
    }
    if !next.can_send(&confirmation.answer)
        || (confirmation.approval_note.is_some() && !next.can_decide())
    {
        return Err(invalid());
    }

    let name = if ours { Some(username(db.pool(), confirmation.actor).await?) } else { None };
    let attempt = next.reserve(confirmation.actor, confirmation.answer.clone());
    if let Some(name) = name {
        next.decide(attempt, name, confirmation.approval_note.clone());
    }
    let _sending = sending::Guard::start(attempt);
    invoice.replace(db, profile, next).await?;
    let outcome = provider
        .answer_invoice(
            &invoice.remote,
            // Not our own decision, or a message would take the way of an approval that is not there.
            invoice.told,
            &confirmation.answer,
            // The note belongs to the decision, and that one stays here.
            confirmation.approval_note.as_deref().filter(|_| !ours),
        )
        .await
        .unwrap_or_else(unanswered);
    let conflict = outcome.receipt.delivery == AnswerDelivery::Conflict;
    let reread = conflict || outcome.receipt.delivery == AnswerDelivery::NotFound || (outcome.decision.is_none()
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
    let name = username(db.pool(), actor).await?;
    let mut next = invoice.journal.clone();
    next.resolve(history::Resolution { actor, name, recorded_at: Timestamp::now(), finding })?;
    invoice.replace_history(db, &document.profile_name, next).await?;
    invoice.history_read = latest.history_read();
    invoice.view(latest.state(), true)
}

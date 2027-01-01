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
    answers::{AnswerDelivery, Outcome, Receipt},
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
        let mut view = self.journal.view(self.received, self.answer_token, state, may_answer)?;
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
        self.replace(db, profile, next).await?;
        Ok(if self.history_read == HistoryRead::Complete {
            State::Current
        } else {
            State::LimitedHistory
        })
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

pub(super) async fn open(
    db: &DatabaseContext,
    input: &api::GetReceivedDocumentRequest,
    may_answer: bool,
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
    invoice.view(state, may_answer)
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
    let answer_token: Uuid = input.answer_token.parse().map_err(|_| invalid())?;
    // Recheck the portal before accepting a manual finding.
    let mut latest = open(db, document, true).await?;
    if latest.answer_token != input.answer_token || !latest.can_resolve {
        if matches!(latest.state(), State::Current | State::LimitedHistory) {
            latest.state = State::Changed.into();
        }
        return Ok(latest);
    }
    let mut invoice = Invoice::load(db, document).await?;
    if invoice.answer_token != Some(answer_token) {
        return Err(postman::changed());
    }
    let name = username(db.pool(), actor).await?;
    let mut next = invoice.journal.clone();
    next.resolve(history::Resolution { actor, name, recorded_at: Timestamp::now(), finding })?;
    invoice.replace_history(db, &document.profile_name, next).await?;
    invoice.history_read = latest.history_read();
    invoice.view(latest.state(), true)
}

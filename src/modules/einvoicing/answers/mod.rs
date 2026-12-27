//! A buyer's answer belongs to one settled invoice and its original account.
mod history;
mod rules;
mod store;
#[cfg(test)]
mod tests;
mod wire;

use super::postman;
use crate::db::DatabaseContext;
use common::proto::kompress::einvoicing::{self as api, AnswerViewState as State};
use digital_postman::{
    Failure, FailureKind, Provider,
    answers::{Answer, AnswerDelivery, Outcome, Receipt},
};
use jiff::Timestamp;
use sqlx::Row;
use store::Invoice;
use tonic::{Code, Status};
use uuid::Uuid;

pub(super) fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-invoice-answer-invalid")
}

pub(super) fn summary(
    row: &sqlx::postgres::PgRow,
    received: Timestamp,
) -> Result<Option<api::InvoiceAnswerSummary>, Status> {
    let protocol = super::protocol::Protocol::parse(row.get("answer_protocol"))?;
    if !protocol.postman().capabilities().invoice_answers || !row.get::<bool, _>("settled") {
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
        self.journal
            .view(self.received, self.revision, state, may_answer)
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
        let rows = match provider.invoice_answers(&self.remote).await {
            Ok(rows) => rows,
            Err(error) => return Ok(failure(error)),
        };
        let mut next = self.journal.clone();
        next.sandbox = sandbox;
        if next.reconcile(rows).is_err() {
            return Ok(State::Incomplete);
        }
        next.decision = match provider.invoice_decision(&self.remote).await {
            Ok(decision) => decision,
            Err(error) => return Ok(failure(error)),
        };
        self.replace(db, profile, next).await?;
        Ok(State::Current)
    }
}

pub(super) struct Confirmation {
    revision: Uuid,
    actor: Uuid,
    answer: Answer,
}

impl Confirmation {
    pub fn read(input: &api::SendInvoiceAnswerRequest, actor: Uuid) -> Result<Self, Status> {
        Ok(Self {
            revision: input.revision.parse().map_err(|_| invalid())?,
            actor,
            answer: wire::read(input.answer.as_ref().ok_or_else(invalid)?)?,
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
                return invoice.view(state, false);
            }
        };
    let state = invoice.refresh(db, profile, provider, sandbox).await?;
    let Some(confirmation) = confirmed else {
        return invoice.view(state, may_answer);
    };
    if state != State::Current || !may_answer {
        return invoice.view(state, false);
    }
    if invoice.revision != Some(confirmation.revision) {
        return invoice.view(State::Changed, true);
    }
    if !invoice.journal.can_send(&confirmation.answer) {
        return Err(invalid());
    }

    let mut next = invoice.journal.clone();
    let attempt = next.reserve(confirmation.actor, confirmation.answer.clone());
    invoice.replace(db, profile, next).await?;
    let outcome = provider
        .answer_invoice(
            &invoice.remote,
            invoice.journal.decision.approval,
            &confirmation.answer,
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
    let conflict = outcome.decision.is_none()
        && matches!(
            outcome.receipt.delivery,
            AnswerDelivery::Conflict | AnswerDelivery::NotSupported
        );
    invoice.finish(db, attempt, outcome).await?;
    if conflict {
        let state = invoice.refresh(db, profile, provider, sandbox).await?;
        return invoice.view(
            if state == State::Current {
                State::Changed
            } else {
                state
            },
            true,
        );
    }
    invoice.view(State::Current, true)
}

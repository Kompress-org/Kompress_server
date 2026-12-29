//! A decision counts here the moment a person saves it, for every document and
//! every postman. The postman is told afterwards, as often as it takes. The
//! supplier is told only when the person asked for it, and only once.

use common::proto::kompress::einvoicing::{self as api, PostmanProblemKind as ProblemKind};
use digital_postman::{
    Approval, FailureKind,
    answers::{Answer, AnswerStatus},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Row, types::Json};
use tonic::{Code, Status};
use uuid::Uuid;

use super::super::postman::{self, problem::Problem};
use super::super::{protocol::Protocol, sending};
use super::history::Journal;
use super::store::{self, Invoice};
use super::{State, invalid, unanswered, username, wire};
use crate::db::DatabaseContext;

/// What a person decided about a document.
pub(in crate::modules::einvoicing) struct Decision {
    approval: Approval,
    note: Option<String>,
    message: Option<Answer>,
}

/// A message to the supplier that nobody tried to send yet.
#[derive(Clone, Deserialize, Serialize)]
pub(in crate::modules::einvoicing) struct Message {
    actor: Uuid,
    answer: Answer,
}

pub(in crate::modules::einvoicing) struct Saved {
    /// The entry of the decision that counts now, if a person made it here.
    pub entry: Option<Uuid>,
    /// False: exactly this decision counted before.
    pub new: bool,
    pub message: Option<Message>,
    /// Something is left to tell a postman that can still be asked.
    pub tell: bool,
}

fn status(approval: Approval) -> AnswerStatus {
    match approval {
        Approval::Rejected => AnswerStatus::Rejected,
        Approval::Approved | Approval::Pending => AnswerStatus::Accepted,
    }
}

fn refused(key: &'static str) -> Status {
    crate::i18n::status(Code::FailedPrecondition, key)
}

impl Decision {
    pub fn read(input: &api::DecideReceivedInvoiceRequest) -> Result<Self, Status> {
        let approval = match input.decision() {
            api::ProviderApproval::Approved => Approval::Approved,
            api::ProviderApproval::Rejected => Approval::Rejected,
            api::ProviderApproval::Pending | api::ProviderApproval::Unspecified => {
                return Err(crate::i18n::status(
                    Code::InvalidArgument,
                    "server-checklist-decision",
                ));
            }
        };
        let note = input.note.trim();
        let message = input.tell_supplier.as_ref().map(wire::read).transpose()?;
        let fits = message
            .as_ref()
            .is_none_or(|answer| answer.status == status(approval));
        if note.contains('\0') || !fits {
            return Err(invalid());
        }
        Ok(Self {
            approval,
            note: (!note.is_empty()).then(|| note.to_owned()),
            message,
        })
    }

    pub fn approves(&self) -> bool {
        self.approval == Approval::Approved
    }
}

/// Saves the decision in the journal and in the row of the list. The caller
/// keeps the rest of it in the same transaction. A message that can not go out
/// is refused before anything is saved.
pub(in crate::modules::einvoicing) async fn save(
    connection: &mut PgConnection,
    inbox: i64,
    actor: Uuid,
    decision: Decision,
) -> Result<Saved, Status> {
    let row = sqlx::query(
        "SELECT inbox.provider_approval, inbox.provider_updated_at, answers.journal, channel.protocol, channel.sandbox,
                channel.activated, inbox.settled_at IS NOT NULL AND inbox.fetched AS finished,
                decided.message IS NOT NULL AS waiting
         FROM e_inbox inbox JOIN einvoicing_channels channel ON channel.id = inbox.channel_id
         LEFT JOIN einvoicing_invoice_answers answers ON answers.inbox_id = inbox.id
         LEFT JOIN einvoicing_received_decisions decided ON decided.inbox_id = inbox.id
         WHERE inbox.id = $1 FOR UPDATE OF inbox",
    )
    .bind(inbox)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    let mut journal = store::journal(&row)?;
    if journal.sandbox.is_none() {
        journal.sandbox = row.get("sandbox");
    }
    let protocol = Protocol::parse(row.get("protocol"))?;
    let reachable =
        protocol.postman().capabilities().invoice_answers && !row.get::<bool, _>("activated");
    if decision.message.is_some() && !(reachable && row.get::<bool, _>("finished")) {
        return Err(refused("server-checklist-tell"));
    }
    let Decision {
        approval,
        note,
        message,
    } = decision;
    let message = message.map(|answer| Message { actor, answer });

    if journal.decided() == Some(approval)
        && (note.is_none() || note == journal.decision.approval_note)
    {
        // Clicked twice or by two people. The first message is on its way.
        let known = row.get::<bool, _>("waiting") || journal.told(status(approval));
        let message = message.filter(|_| !known);
        if message
            .as_ref()
            .is_some_and(|message| !journal.can_send(&message.answer))
        {
            return Err(refused("server-checklist-told"));
        }
        return Ok(Saved {
            entry: journal.own().and_then(|entry| entry.attempt),
            new: false,
            tell: reachable && (message.is_some() || journal.kept.is_some()),
            message,
        });
    }

    let name = username(&mut *connection, actor).await?;
    let listed = row
        .get::<Option<jiff_sqlx::Timestamp>, _>("provider_updated_at")
        .map(|at| at.to_jiff());
    let entry = journal.record(actor, name, status(approval), note, listed);
    if message
        .as_ref()
        .is_some_and(|message| !journal.can_send(&message.answer))
    {
        return Err(refused("server-checklist-told"));
    }
    sqlx::query("UPDATE e_inbox SET provider_approval = $2 WHERE id = $1")
        .bind(inbox)
        .bind(wire::approval(Some(approval)) as i32)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::database)?;
    sqlx::query(
        "INSERT INTO einvoicing_invoice_answers (inbox_id, revision, journal) VALUES ($1, $2, $3)
         ON CONFLICT (inbox_id) DO UPDATE SET revision = EXCLUDED.revision, journal = EXCLUDED.journal",
    )
    .bind(inbox)
    .bind(Uuid::new_v4())
    .bind(Json(&journal))
    .execute(connection)
    .await
    .map_err(crate::error::database)?;
    Ok(Saved {
        entry: Some(entry),
        new: true,
        message,
        tell: reachable,
    })
}

/// How telling the postman ended.
pub(in crate::modules::einvoicing) enum Told {
    /// Nothing is left to tell.
    Done,
    /// It will never take it. Our decision stays as it is.
    Refused(String),
    /// Once more later. With a problem the whole connection has to wait.
    Later(Option<Problem>, String),
}

/// Tells the postman the decision with this entry, and the supplier what
/// waits beside it. A decision made there meanwhile counts when it is newer.
pub(in crate::modules::einvoicing) async fn tell(
    db: &DatabaseContext,
    document: &api::GetReceivedDocumentRequest,
    entry: Option<Uuid>,
    message: Option<Message>,
) -> Result<Told, Status> {
    let profile = &document.profile_name;
    let mut invoice = Invoice::read(db, document, true).await?;
    // Otherwise the postman knows it already, or another decision counts now.
    let untold = |journal: &Journal| entry.is_some() && journal.kept == entry;
    if message.is_none() && !untold(&invoice.journal) {
        return Ok(Told::Done);
    }
    let channel = invoice.channel.clone();
    let (provider, sandbox) =
        match postman::authenticate(db, profile, invoice.schema, &channel).await {
            Ok(account) => account,
            Err(error) => {
                let Some(problem) = Problem::in_status(&error) else {
                    return Err(error);
                };
                // The connection of an activated sandbox account can never be asked again.
                return Ok(match problem.kind {
                    ProblemKind::Activated | ProblemKind::Unspecified => {
                        Told::Refused(problem.message())
                    }
                    _ => Told::Later(Some(problem), problem.message()),
                });
            }
        };
    match invoice.refresh(db, profile, provider, sandbox).await? {
        State::Current | State::LimitedHistory => {}
        State::NotFound => {
            return Ok(Told::Refused(crate::i18n::text("server-checklist-gone")));
        }
        _ => {
            let reason = invoice.problem.map(|problem| problem.message());
            return Ok(Told::Later(invoice.problem, reason.unwrap_or_default()));
        }
    }

    // A person can have answered meanwhile. Then this message comes too late.
    if let Some(Message { actor, answer }) = message
        && invoice.journal.can_send(&answer)
    {
        // Only an approval of the postman takes our note along.
        let note = match (answer.status, invoice.told) {
            (AnswerStatus::Accepted, Some(_)) => invoice.journal.decision.approval_note.clone(),
            _ => None,
        };
        let mut next = invoice.journal.clone();
        let attempt = next.reserve(actor, answer.clone());
        let _sending = sending::Guard::start(attempt);
        invoice.replace_message(db, profile, next).await?;
        let outcome = provider
            .answer_invoice(&invoice.remote, invoice.told, &answer, note.as_deref())
            .await
            .unwrap_or_else(unanswered);
        invoice.finish(db, attempt, outcome).await?;
        return Ok(match invoice.told {
            // The message did not carry the decision. What the postman knows is
            // read again before it is told without one.
            Some(_) if untold(&invoice.journal) => Told::Later(None, String::new()),
            _ => Told::Done,
        });
    }

    let decision = invoice.journal.decision.clone();
    let approval = match (invoice.told, decision.approval) {
        // Outside its approvals the postman takes no decisions.
        (None, _) | (_, None) => return Ok(Told::Done),
        (Some(told), Some(ours)) if told == ours || !untold(&invoice.journal) => {
            return Ok(Told::Done);
        }
        (_, Some(ours)) => ours,
    };
    let note = decision.approval_note.as_deref();
    match provider
        .decide_invoice(&invoice.remote, status(approval), note)
        .await
    {
        Ok(told) => {
            let mut next = invoice.journal.clone();
            next.confirm(told);
            invoice.replace(db, profile, next).await?;
            Ok(Told::Done)
        }
        Err(error) => match Problem::of(&error) {
            // An answered failure of its own server concerns this document.
            Some(_) if error.kind == FailureKind::Http && error.http_status >= 500 => {
                Ok(Told::Later(None, error.message))
            }
            Some(problem) => Ok(Told::Later(Some(problem), problem.message())),
            // Nobody knows whether it was taken. The next look tells.
            None if error.kind == FailureKind::InvalidResponse => {
                Ok(Told::Later(None, error.message))
            }
            None => {
                // Somebody can have decided there at the same time.
                invoice.refresh(db, profile, provider, sandbox).await?;
                Ok(Told::Refused(error.message))
            }
        },
    }
}

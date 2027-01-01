//! Every external write is preceded by a committed, unresolved attempt.
//! Never keep a database lock across a call to the postman.
use super::{decide::Message, history::Journal, wire};
use crate::db::DatabaseContext;
use crate::modules::einvoicing::{
    postman::{self, problem::Problem}, service,
    storage::{self, Channel},
};
use common::proto::kompress::einvoicing as api;
use digital_postman::{Approval, answers::{AnswerDelivery, Decision, Outcome}};
use jiff::Timestamp;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Row, types::Json};
use tonic::{Code, Status};
use uuid::Uuid;

pub(super) struct Invoice {
    pub schema: i64,
    id: i64,
    pub channel: Channel,
    pub remote: String,
    /// What finds the invoice in the postman's list.
    pub search: Option<String>,
    pub received: Option<Timestamp>,
    pub answer_token: Option<Uuid>,
    pub journal: Journal,
    pub history_read: api::InvoiceHistoryRead,
    /// Why the postman could not be asked.
    pub problem: Option<Problem>,
    /// What the postman itself told now, also when a decision kept here outweighs
    /// it. None: the invoice is outside its approvals.
    pub told: Option<Approval>,
    /// The postman keeps only the row of the document in its list.
    pub content_deleted: bool,
    approval: Option<i32>,
    /// The postman's time of the row in its list.
    pub updated: Option<Timestamp>,
}

enum Save<'a> {
    WithDecision,
    HistoryOnly,
    /// The only try of this message, which waits beside a decision, is reserved now.
    Message(&'a Message),
}

/// What became of something the person decided. It goes into the journal as
/// that stands by then.
enum End<'a> {
    /// The answer to the message of this attempt.
    Answered(Uuid, Outcome),
    /// The postman has the decision of this entry.
    Taken(Uuid, Decision),
    /// The waiting message can never go out.
    Unsent(&'a Message, AnswerDelivery),
}

/// Somebody can hold the invoice for long, and every wait for it ends after some
/// seconds. What the postman did can not be asked for again, so it is not given up.
const TRIES: usize = 20;
const PAUSE: std::time::Duration = std::time::Duration::from_millis(500);

impl Invoice {
    pub async fn load(
        db: &DatabaseContext,
        request: &api::GetReceivedDocumentRequest,
    ) -> Result<Self, Status> {
        Self::read(db, request, false).await
    }

    /// `unfinished`: also one that could not be fetched. It can be decided too.
    pub async fn read(
        db: &DatabaseContext,
        request: &api::GetReceivedDocumentRequest,
        unfinished: bool,
    ) -> Result<Self, Status> {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        let schema = service::require_enabled(&mut connection, &request.profile_name).await?;
        // Never resolve the current/default postman for an older invoice.
        let row = sqlx::query(
            "SELECT i.channel_id, c.name, c.sandbox, i.receiver, i.provider_document_id, i.metadata, i.invoice_number,
                    i.provider_approval, i.provider_updated_at, a.revision, a.journal
             FROM e_inbox i
             JOIN einvoicing_channels c ON c.schema_id = i.schema_id AND c.id = i.channel_id
             LEFT JOIN einvoicing_invoice_answers a ON a.inbox_id = i.id
             WHERE i.schema_id = $1 AND i.id = $2 AND ($4 OR i.settled_at IS NOT NULL AND i.fetched) AND c.name = $3",
        ).bind(schema).bind(request.id).bind(&request.channel).bind(unfinished)
         .fetch_optional(&mut *connection).await.map_err(crate::error::database)?
         .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-5e2a9c7d1b84"))?;
        let channel = storage::load_channel(&mut connection, schema, row.get("name")).await?;
        if channel.id != row.get::<i64, _>("channel_id")
            || !channel.protocol.postman().capabilities().invoice_answers
        {
            return Err(super::invalid());
        }
        let approval: Option<i32> = row.get("provider_approval");
        let mut journal = journal(&row)?;
        if journal.sandbox.is_none() {
            journal.sandbox = row.get("sandbox");
        }
        if !row
            .get::<&str, _>("receiver")
            .eq_ignore_ascii_case(&channel.participant_id)
        {
            return Err(postman::changed());
        }
        let metadata: serde_json::Value = row.get("metadata");
        let number = row.get::<Option<String>, _>("invoice_number");
        let search = [number.as_deref(), metadata["senderParticipantId"].as_str()].into_iter().flatten()
            .map(str::trim).find(|text| !text.is_empty()).map(str::to_owned);
        Ok(Self {
            schema,
            id: request.id,
            channel,
            remote: row.get("provider_document_id"),
            search,
            received: super::super::received::receipt_time(&metadata),
            answer_token: row.get("revision"),
            journal,
            history_read: api::InvoiceHistoryRead::Unspecified,
            problem: None,
            told: None,
            content_deleted: false,
            approval,
            updated: row
                .get::<Option<jiff_sqlx::Timestamp>, _>("provider_updated_at")
                .map(|at| at.to_jiff()),
        })
    }

    pub async fn replace(
        &mut self,
        db: &DatabaseContext,
        profile: &str,
        journal: Journal,
    ) -> Result<(), Status> {
        self.write(db, profile, journal, Save::WithDecision).await
    }

    pub async fn replace_message(
        &mut self,
        db: &DatabaseContext,
        profile: &str,
        journal: Journal,
        message: &Message,
    ) -> Result<(), Status> {
        self.write(db, profile, journal, Save::Message(message)).await
    }

    pub async fn replace_history(
        &mut self,
        db: &DatabaseContext,
        profile: &str,
        journal: Journal,
    ) -> Result<(), Status> {
        self.write(db, profile, journal, Save::HistoryOnly).await
    }

    async fn write(
        &mut self,
        db: &DatabaseContext,
        profile: &str,
        journal: Journal,
        save: Save<'_>,
    ) -> Result<(), Status> {
        let mut tx = db.begin().await.map_err(crate::error::internal)?;
        if service::require_enabled(&mut tx, profile).await? != self.schema {
            return Err(postman::changed());
        }
        storage::lock_receiver(&mut tx, self.schema, &self.channel).await?;
        let (approval, updated) = self.lock(&mut tx).await?;
        let answer_token = sqlx::query_scalar::<_, Uuid>(
            "SELECT revision FROM einvoicing_invoice_answers WHERE inbox_id = $1",
        )
        .bind(self.id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::error::database)?;
        if answer_token != self.answer_token || approval != self.approval || updated != self.updated {
            return Err(postman::changed());
        }
        let decided = !matches!(save, Save::HistoryOnly)
            && approval != Some(wire::approval(journal.decision.approval) as i32);
        if answer_token.is_none() || journal != self.journal || decided {
            match save {
                Save::WithDecision | Save::Message(_) => self.persist(&mut tx, journal).await?,
                Save::HistoryOnly => self.save_history(&mut tx, journal).await?,
            }
        }
        // A person can have decided anew or corrected the message meanwhile.
        if let Save::Message(message) = save && !self.take_message(&mut tx, message).await? {
            return Err(postman::changed());
        }
        tx.commit().await.map_err(crate::error::database)
    }

    /// False: this message does not wait any more.
    async fn take_message(&self, connection: &mut PgConnection, message: &Message) -> Result<bool, Status> {
        let taken = sqlx::query("UPDATE einvoicing_received_decisions SET message = NULL WHERE inbox_id = $1 AND message = $2")
            .bind(self.id).bind(Json(message)).execute(connection).await.map_err(crate::error::database)?;
        Ok(taken.rows_affected() == 1)
    }

    // Finalize by attempt id even if the person left the page, the account
    // changed or another reader refreshed the history during the POST.
    pub async fn finish(
        &mut self,
        db: &DatabaseContext,
        attempt: Uuid,
        outcome: Outcome,
    ) -> Result<(), Status> {
        self.end(db, End::Answered(attempt, outcome)).await
    }

    /// The postman took the decision of this entry.
    pub async fn taken(&mut self, db: &DatabaseContext, entry: Uuid, told: Decision) -> Result<(), Status> {
        self.end(db, End::Taken(entry, told)).await
    }

    /// Nobody will ever try this message again. It is told in the history
    /// instead of going away, unless another one took its place.
    pub async fn give_up(&mut self, db: &DatabaseContext, message: &Message, delivery: AnswerDelivery) -> Result<(), Status> {
        self.end(db, End::Unsent(message, delivery)).await
    }

    async fn end(&mut self, db: &DatabaseContext, end: End<'_>) -> Result<(), Status> {
        let read = (self.approval, self.updated);
        for _ in 1..TRIES {
            match self.save_end(db, &end, read).await {
                Err(error) if error.code() == Code::DeadlineExceeded => tokio::time::sleep(PAUSE).await,
                saved => return saved,
            }
        }
        self.save_end(db, &end, read).await
    }

    /// `read` is the state of the row when the postman was asked.
    async fn save_end(
        &mut self,
        db: &DatabaseContext,
        end: &End<'_>,
        read: (Option<i32>, Option<Timestamp>),
    ) -> Result<(), Status> {
        let mut tx = db.begin().await.map_err(crate::error::internal)?;
        let (approval, updated) = self.lock(&mut tx).await?;
        let mut journal = sqlx::query_scalar::<_, Json<Journal>>(
            "SELECT journal FROM einvoicing_invoice_answers WHERE inbox_id = $1",
        )
        .bind(self.id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(crate::error::database)?
        .map(|journal| journal.0)
        .unwrap_or_default();
        let (known, decided) = match end {
            End::Answered(attempt, outcome) => (
                journal.finish(*attempt, outcome.clone()),
                outcome.decision.as_ref().map(|decision| decision.approval_at),
            ),
            End::Taken(entry, told) => (journal.taken(*entry, told), Some(told.approval_at)),
            End::Unsent(message, delivery) => {
                if !self.take_message(&mut tx, message).await? {
                    return Ok(());
                }
                message.unsent(&mut journal, *delivery);
                (true, None)
            }
        };
        if !known {
            return Err(postman::changed());
        }
        // The list may have moved on during the POST. The newer decision stays, and
        // so does one a person made here meanwhile.
        let update_decision = match end {
            End::Unsent(..) => false,
            _ => read == (approval, updated)
                || decided.is_some_and(|at| at.is_none() || at > updated || journal.kept.is_some()),
        };
        self.approval = approval;
        self.updated = updated;
        if update_decision {
            self.persist(&mut tx, journal).await?;
        } else {
            self.save_history(&mut tx, with_listed(journal, approval, updated)?).await?;
        }
        tx.commit().await.map_err(crate::error::database)
    }

    async fn lock(
        &self,
        connection: &mut PgConnection,
    ) -> Result<(Option<i32>, Option<Timestamp>), Status> {
        let (approval, updated) = sqlx::query_as::<_, (Option<i32>, Option<jiff_sqlx::Timestamp>)>(
            "SELECT provider_approval, provider_updated_at FROM e_inbox
             WHERE schema_id = $1 AND id = $2 AND channel_id = $3 AND provider_document_id = $4 FOR UPDATE",
        ).bind(self.schema).bind(self.id).bind(self.channel.id).bind(&self.remote)
         .fetch_optional(connection).await.map_err(crate::error::database)?.ok_or_else(postman::changed)?;
        Ok((approval, updated.map(|at| at.to_jiff())))
    }

    async fn persist(
        &mut self,
        connection: &mut PgConnection,
        journal: Journal,
    ) -> Result<(), Status> {
        let approval = wire::approval(journal.decision.approval) as i32;
        // The time of the row is the postman's. What it tells later must not
        // look older than a decision it never got.
        let at = journal.decision.approval_at.filter(|_| journal.kept.is_none());
        if self.approval != Some(approval) || at > self.updated {
            sqlx::query(
                "UPDATE e_inbox SET provider_approval = $3, provider_updated_at = GREATEST(provider_updated_at, $4)
                 WHERE schema_id = $1 AND id = $2",
            ).bind(self.schema).bind(self.id).bind(approval).bind(at.map(|at| at.to_sqlx()))
             .execute(&mut *connection).await.map_err(crate::error::database)?;
            self.approval = Some(approval);
            self.updated = self.updated.max(at);
        }
        self.save_history(connection, journal).await
    }

    async fn save_history(
        &mut self,
        connection: &mut PgConnection,
        journal: Journal,
    ) -> Result<(), Status> {
        let answer_token = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO einvoicing_invoice_answers (inbox_id, revision, journal) VALUES ($1, $2, $3)
             ON CONFLICT (inbox_id) DO UPDATE SET revision = EXCLUDED.revision, journal = EXCLUDED.journal",
        ).bind(self.id).bind(answer_token).bind(Json(&journal))
         .execute(connection).await.map_err(crate::error::database)?;
        self.answer_token = Some(answer_token);
        self.journal = journal;
        Ok(())
    }
}

/// The saved answers with the newest decision known here. The journal holds
/// decisions made or read with the answers. Those made on the postman's website
/// arrive with the list and stand in the inbox row.
pub(super) fn journal(row: &sqlx::postgres::PgRow) -> Result<Journal, Status> {
    let journal = row
        .try_get::<Option<Json<Journal>>, _>("journal")
        .map_err(crate::error::database)?
        .map(|value| value.0)
        .unwrap_or_default();
    let updated = row.get::<Option<jiff_sqlx::Timestamp>, _>("provider_updated_at").map(|at| at.to_jiff());
    with_listed(journal, row.get("provider_approval"), updated)
}

fn with_listed(mut journal: Journal, listed: Option<i32>, updated: Option<Timestamp>) -> Result<Journal, Status> {
    let listed = listed.map(api::ProviderApproval::try_from).transpose().map_err(crate::error::internal)?;
    if let Some(listed) = listed {
        let approval = match listed {
            api::ProviderApproval::Pending => Some(Approval::Pending),
            api::ProviderApproval::Approved => Some(Approval::Approved),
            api::ProviderApproval::Rejected => Some(Approval::Rejected),
            api::ProviderApproval::Unspecified => None,
        };
        // Beside a decision kept here alone, only a newer one from the list gets into the row.
        let newer = match journal.kept {
            Some(_) => approval.is_some(),
            None => journal.decision.approval_at <= updated,
        };
        if approval != journal.decision.approval && newer {
            // Who decided and why belongs to the older one.
            journal.decision = Decision { approval, ..Default::default() };
            journal.kept = None;
        }
    }
    Ok(journal)
}

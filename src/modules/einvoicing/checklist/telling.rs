//! Tells the postmen what was decided here. It runs on its own, so nobody waits
//! for it, and it goes on after a restart because what is left to tell is kept
//! in the database.

use std::collections::BTreeSet;
use std::time::Duration;

use common::proto::kompress::einvoicing as api;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, types::Json};
use tokio::sync::Notify;
use tonic::Status;
use uuid::Uuid;

use super::super::answers::decide::{self, Message, Told};
use super::super::postman::problem::Problem;
use super::super::{ID, storage};
use crate::db::DatabaseContext;
use crate::modules::xml;

/// Decisions told in one round. The rest follows in the next one.
const ROUND: i64 = 50;
const PAUSE: Duration = Duration::from_secs(60);

static SAVED: Notify = Notify::const_new();

/// A decision was saved. The postman is told right away.
pub(super) fn wake() {
    SAVED.notify_one();
}

pub(in crate::modules::einvoicing) async fn run(db: &DatabaseContext) {
    loop {
        if let Err(error) = round(db).await {
            tracing::warn!(?error, "Could not tell the postmen what was decided");
        }
        let _ = tokio::time::timeout(PAUSE, SAVED.notified()).await;
    }
}

#[derive(sqlx::FromRow)]
struct Due {
    inbox_id: i64,
    schema_id: i64,
    profile: String,
    channel: String,
    channel_id: i64,
    entry: Option<Uuid>,
    message: Option<Json<Message>>,
    /// Another decision or message meanwhile sets a new time, and then this
    /// round may not end it.
    tell_at: jiff_sqlx::Timestamp,
}

/// Previous connections count too, as long as they can still be asked.
pub(in crate::modules::einvoicing) async fn round(db: &DatabaseContext) -> Result<(), Status> {
    let due = sqlx::query_as::<_, Due>(
        "SELECT decided.inbox_id, inbox.schema_id, owner.name AS profile, channel.name AS channel, channel.id AS channel_id,
                decided.entry, decided.message, decided.tell_at
         FROM einvoicing_received_decisions decided JOIN e_inbox inbox ON inbox.id = decided.inbox_id
         JOIN einvoicing_channels channel ON channel.id = inbox.channel_id JOIN schemas owner ON owner.id = inbox.schema_id
         WHERE decided.tell_at <= CURRENT_TIMESTAMP
           AND (SELECT count(*) FROM profile_modules WHERE scope_name = owner.name AND module_id = ANY($1)) = $2
         ORDER BY decided.tell_at, decided.inbox_id LIMIT $3",
    )
    .bind([ID, xml::ID])
    .bind(2_i64)
    .bind(ROUND)
    .fetch_all(db.pool())
    .await
    .map_err(crate::error::database)?;
    let mut stopped = BTreeSet::new();
    for mut row in due {
        // The key or the postman itself stands in the way, so the others wait too.
        if stopped.contains(&row.channel_id) {
            continue;
        }
        let document = api::GetReceivedDocumentRequest {
            profile_name: row.profile.clone(),
            channel: row.channel.clone(),
            id: row.inbox_id,
        };
        let message = row.message.take().map(|message| message.0);
        let told = decide::tell(db, &document, row.entry, message).await;
        // An error of our own, also a wait that ran out, says nothing about the
        // decision. Only the postman can refuse it, so this is tried again.
        let told = told.unwrap_or_else(|error| {
            Told::Later(Problem::in_status(&error), error.message().to_owned())
        });
        match told {
            Told::Done => end(db, &row, "").await?,
            Told::Refused(reason) => {
                tracing::warn!(
                    id = row.inbox_id,
                    reason,
                    "The postman does not take a decision"
                );
                end(db, &row, &reason).await?;
            }
            Told::Later(problem, reason) => {
                if problem.is_some() {
                    stopped.insert(row.channel_id);
                }
                later(db, &row, problem, &reason).await?;
            }
        }
    }
    Ok(())
}

/// The message stands in the history by now, whether it went out or not.
async fn end(db: &DatabaseContext, row: &Due, reason: &str) -> Result<(), Status> {
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    sqlx::query(
        "UPDATE einvoicing_received_decisions SET tell_at = NULL, failures = 0, failure = $3
         WHERE inbox_id = $1 AND tell_at = $2",
    )
    .bind(row.inbox_id)
    .bind(row.tell_at)
    .bind(reason)
    .execute(&mut *tx)
    .await
    .map_err(crate::error::database)?;
    storage::announce_received(&mut tx, row.schema_id).await?;
    tx.commit().await.map_err(crate::error::database)
}

/// Each failure in a row waits twice as long, from a minute to four hours, and
/// never less than the postman asked for.
async fn later(
    db: &DatabaseContext,
    row: &Due,
    problem: Option<Problem>,
    reason: &str,
) -> Result<(), Status> {
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    sqlx::query(
        "UPDATE einvoicing_received_decisions decided
         SET failures = failures + 1, failure = $4,
             tell_at = GREATEST($5, CURRENT_TIMESTAMP
                 + LEAST(INTERVAL '4 hours', INTERVAL '1 minute' * power(2, LEAST(failures, 8))))
         FROM e_inbox inbox
         WHERE inbox.id = decided.inbox_id
           AND (decided.inbox_id = $1 AND decided.tell_at = $2
                OR $6 AND inbox.channel_id = $3 AND decided.inbox_id <> $1 AND decided.tell_at <= CURRENT_TIMESTAMP)",
    )
    .bind(row.inbox_id)
    .bind(row.tell_at)
    .bind(row.channel_id)
    .bind(reason)
    .bind(problem.and_then(|problem| problem.until).map(|until| until.to_sqlx()))
    .bind(problem.is_some())
    .execute(&mut *tx)
    .await
    .map_err(crate::error::database)?;
    // A message can have gone out before the rest failed.
    storage::announce_received(&mut tx, row.schema_id).await?;
    tx.commit().await.map_err(crate::error::database)
}

/// A new key may be allowed what the previous one was refused, and may see a
/// document that seemed to be gone.
pub(in crate::modules::einvoicing) async fn ask_again(
    connection: &mut PgConnection,
    channel: i64,
) -> Result<(), Status> {
    sqlx::query(
        "UPDATE einvoicing_received_decisions decided SET tell_at = CURRENT_TIMESTAMP, failures = 0
         FROM e_inbox inbox
         WHERE inbox.id = decided.inbox_id AND inbox.channel_id = $1
           AND (decided.tell_at IS NOT NULL OR decided.failure <> '')",
    )
    .bind(channel)
    .execute(connection)
    .await
    .map_err(crate::error::database)?;
    Ok(())
}

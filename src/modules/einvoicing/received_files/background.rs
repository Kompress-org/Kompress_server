//! Copies the files of finished documents, new ones first and then the oldest,
//! because a postman deletes by age. Nothing here runs inside a receive.

use std::collections::HashMap;
use std::time::Duration;

use common::proto::kompress::einvoicing::{CopyKind, PostmanProblemKind};
use digital_postman::{Direction, FailureKind, PdfSource};
use jiff::Timestamp;
use tokio::sync::Notify;
use tonic::Status;

use super::super::postman::{self, Backoff, problem::Problem};
use super::super::storage::Channel;
use super::super::{ID, RECEIVED_TABLE, received_list, service};
use super::File;
use crate::db::DatabaseContext;
use crate::modules::xml;

/// Files of one connection in one round. A round every five minutes is 240 of
/// the 3000 requests iPoštár allows in an hour. Receiving and following need them more.
const ROUND: i64 = 20;
/// Between two rounds, however often new documents arrive.
const GAP: Duration = Duration::from_secs(60);
/// A round without a new document.
const PAUSE: Duration = Duration::from_secs(300);

static FINISHED: Notify = Notify::const_new();

/// A receive has ended with new documents. Their files are copied right away.
pub(in crate::modules::einvoicing) fn wake() {
    FINISHED.notify_one();
}

/// Failures by connection. A saved change, such as a new key, starts over.
#[derive(Default)]
pub(in crate::modules::einvoicing) struct Failures(HashMap<i64, Backoff>);

pub(in crate::modules::einvoicing) async fn run(db: &DatabaseContext) {
    let mut failures = Failures::default();
    loop {
        if let Err(error) = received_list::details::fill(db).await {
            tracing::warn!(?error, "Could not read the details of received documents");
        }
        if let Err(error) = copy(db, &mut failures).await {
            tracing::warn!(?error, "Could not list the connections to copy files from");
        }
        tokio::time::sleep(GAP).await;
        let _ = tokio::time::timeout(PAUSE - GAP, FINISHED.notified()).await;
    }
}

/// Previous connections count too, as long as they can still be asked. An
/// activated sandbox account can not.
pub(in crate::modules::einvoicing) async fn copy(
    db: &DatabaseContext,
    failures: &mut Failures,
) -> sqlx::Result<()> {
    let connections = sqlx::query_as::<_, (String, String, i64, jiff_sqlx::Timestamp)>(
        "SELECT s.name, c.name, c.id, c.updated_at
         FROM einvoicing_channels c JOIN schemas s ON s.id = c.schema_id
         WHERE NOT c.activated AND c.endpoint <> '' AND c.participant_id <> ''
           AND EXISTS (SELECT 1 FROM e_inbox WHERE channel_id = c.id)
           AND (SELECT count(*) FROM profile_modules WHERE scope_name = s.name AND module_id = ANY($1)) = $2
         ORDER BY c.disabled, c.id",
    )
    .bind([ID, xml::ID]).bind(2_i64)
    .fetch_all(db.pool()).await?;
    let mut previous = std::mem::take(&mut failures.0);
    for (profile, channel, id, revision) in connections {
        let revision = revision.to_jiff();
        let last = previous
            .remove(&id)
            .filter(|last| last.revision == revision);
        if let Some(last) = last
            && last.waiting(Timestamp::now())
        {
            failures.0.insert(id, last);
            continue;
        }
        let (last, until) = match round(db, &profile, &channel).await {
            Ok(Round { stopped: None, .. }) => continue,
            Ok(Round {
                copied,
                stopped: Some(problem),
            }) => (last.filter(|_| !copied), problem.until),
            Err(error) => {
                tracing::warn!(id, code = ?error.code(), "Could not copy the files of received documents");
                (
                    last,
                    Problem::in_status(&error).and_then(|problem| problem.until),
                )
            }
        };
        failures.0.insert(
            id,
            Backoff::failed(last, revision, Timestamp::now()).no_sooner(until),
        );
    }
    Ok(())
}

#[derive(Default)]
struct Round {
    copied: bool,
    /// The account or the connection. The other files wait with this one.
    stopped: Option<Problem>,
}

async fn round(db: &DatabaseContext, profile: &str, channel: &str) -> Result<Round, Status> {
    let (schema, channel) = service::load_channel(db, profile, channel).await?;
    let missing = missing(db, &channel).await?;
    let mut round = Round::default();
    if missing.is_empty() {
        return Ok(round);
    }
    let (provider, _) = postman::authenticate(db, profile, schema, &channel).await?;
    for (id, remote, kind) in missing {
        let failure = match kind {
            CopyKind::Pdf => match provider
                .pdf(Direction::Incoming, &remote, PdfSource::Auto)
                .await
            {
                Ok(file) => {
                    super::store(db, id, File::Pdf(PdfSource::Auto, &file.bytes)).await?;
                    round.copied = true;
                    continue;
                }
                Err(failure) => failure,
            },
            _ => match provider.received_envelope(&remote).await {
                Ok(xml) => {
                    super::store(db, id, File::Envelope(&xml)).await?;
                    round.copied = true;
                    continue;
                }
                Err(failure) => failure,
            },
        };
        let problem = Problem::of(&failure);
        // A file that is refused or takes too long must not hold the ones
        // behind it. A dead key and a pause say nothing about the file.
        if !problem.is_some_and(|problem| {
            matches!(
                problem.kind,
                PostmanProblemKind::Key | PostmanProblemKind::Wait
            )
        }) {
            let lasting = matches!(failure.http_status, 404 | 410);
            super::note_failure(db, id, kind, &failure.message, lasting).await?;
        }
        // An answered failure of the postman's own server concerns this file.
        let answered = failure.kind == FailureKind::Http;
        round.stopped =
            problem.filter(|problem| !(answered && problem.kind == PostmanProblemKind::NoAnswer));
        if round.stopped.is_some() {
            break;
        }
    }
    if round.copied {
        show(db, schema).await?;
    }
    Ok(round)
}

async fn missing(
    db: &DatabaseContext,
    channel: &Channel,
) -> Result<Vec<(i64, String, CopyKind)>, Status> {
    let kinds = super::offered(channel.protocol)
        .into_iter()
        .map(i32::from)
        .collect::<Vec<_>>();
    let rows = sqlx::query_as::<_, (i64, String, i32)>(
        "SELECT inbox.id, inbox.provider_document_id, wanted.kind
         FROM e_inbox inbox CROSS JOIN unnest($2::INTEGER[]) AS wanted(kind)
         LEFT JOIN einvoicing_received_copies saved ON saved.inbox_id = inbox.id AND saved.kind = wanted.kind
         LEFT JOIN einvoicing_received_details details ON details.inbox_id = inbox.id
         WHERE inbox.channel_id = $1 AND lower(inbox.receiver) = lower($3) AND inbox.provider_document_id <> ''
           AND inbox.fetched AND inbox.settled_at IS NOT NULL
           AND (saved.inbox_id IS NULL OR (saved.content IS NULL AND saved.retry_at <= CURRENT_TIMESTAMP))
         ORDER BY inbox.settled_at > CURRENT_TIMESTAMP - INTERVAL '1 hour' DESC, wanted.kind,
                  COALESCE(details.received_at, inbox.received_at), inbox.id
         LIMIT $4",
    )
    .bind(channel.id).bind(&kinds).bind(&channel.participant_id).bind(ROUND)
    .fetch_all(db.pool()).await.map_err(crate::error::database)?;
    rows.into_iter()
        .map(|(id, remote, kind)| {
            Ok((
                id,
                remote,
                CopyKind::try_from(kind).map_err(crate::error::internal)?,
            ))
        })
        .collect()
}

/// An open list shows the new copies without Refresh.
async fn show(db: &DatabaseContext, schema: i64) -> Result<(), Status> {
    let table = crate::catalog::repo::tables::id_in_schema(db.pool(), schema, RECEIVED_TABLE)
        .await
        .map_err(crate::error::database)?;
    sqlx::query("SELECT public.notify_record_change($1, 0) WHERE $1 IS NOT NULL")
        .bind(table)
        .execute(db.pool())
        .await
        .map_err(crate::error::database)?;
    Ok(())
}

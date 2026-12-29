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
use super::{File, KINDS, Refusal};
use crate::db::DatabaseContext;
use crate::modules::xml;

/// Files of one connection in one round. iPoštár allows 3 requests in a second
/// from one address, and the connector spaces them for all connections
/// together. A longer round would hold up a person and the other work.
const ROUND: i64 = 20;
/// Of these at most so many that the postman said it does not have, asked with
/// the present key. They come last, so a large inbox with many deleted documents
/// holds up nothing.
const REPEATED: i64 = 4;
/// Between two rounds, however often new documents arrive.
const GAP: Duration = Duration::from_secs(60);
/// A round without a new document.
const PAUSE: Duration = Duration::from_secs(300);

static FINISHED: Notify = Notify::const_new();

/// A receive has ended with new documents. Their files are copied right away.
pub(in crate::modules::einvoicing) fn wake() {
    FINISHED.notify_one();
}

/// Failures by connection, and by the kind of file when only that kind is
/// refused. A saved change, such as a new key, starts over.
#[derive(Default)]
pub(in crate::modules::einvoicing) struct Failures(HashMap<(i64, Option<CopyKind>), Backoff>);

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
    let step = db.setup_pause.step().await;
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
    drop(step);
    failures.0.retain(|(id, _), last| {
        connections
            .iter()
            .any(|(_, _, known, revision)| known == id && revision.to_jiff() == last.revision)
    });
    for (profile, channel, id, revision) in connections {
        let waits = |kind| {
            let last = failures.0.get(&(id, kind));
            last.is_some_and(|last| last.waiting(Timestamp::now()))
        };
        if waits(None) {
            continue;
        }
        let kinds = KINDS
            .into_iter()
            .filter(|kind| !waits(Some(*kind)))
            .collect::<Vec<_>>();
        let round = round(db, &profile, &channel, revision.to_jiff(), &kinds)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(id, code = ?error.code(), "Could not copy the files of received documents");
                let problem = Problem::in_status(&error);
                Round {
                    failed: vec![(None, problem.and_then(|problem| problem.until))],
                    ..Default::default()
                }
            });
        if !round.copied.is_empty() || round.failed.iter().all(|(kind, _)| kind.is_some()) {
            failures.0.remove(&(id, None));
        }
        for kind in round.copied {
            failures.0.remove(&(id, Some(kind)));
        }
        for (kind, until) in round.failed {
            let last = failures.0.remove(&(id, kind));
            let next = Backoff::failed(last, revision.to_jiff(), Timestamp::now()).no_sooner(until);
            failures.0.insert((id, kind), next);
        }
    }
    Ok(())
}

#[derive(Default)]
struct Round {
    copied: Vec<CopyKind>,
    /// What waits, and until when if the postman said so. None is the whole
    /// connection. A key may be refused one kind of file and still get the other.
    failed: Vec<(Option<CopyKind>, Option<Timestamp>)>,
}

async fn round(
    db: &DatabaseContext,
    profile: &str,
    channel: &str,
    revision: Timestamp,
    kinds: &[CopyKind],
) -> Result<Round, Status> {
    let step = db.setup_pause.step().await;
    let (schema, channel) = service::load_channel(db, profile, channel).await?;
    let missing = missing(db, &channel, kinds).await?;
    drop(step);
    let mut round = Round::default();
    if missing.is_empty() {
        return Ok(round);
    }
    let (provider, _) = postman::authenticate(db, profile, schema, &channel).await?;
    for (id, remote, kind) in missing {
        if round.failed.iter().any(|(failed, _)| *failed == Some(kind)) {
            continue;
        }
        let failure = match kind {
            CopyKind::Pdf => match provider
                .pdf(Direction::Incoming, &remote, PdfSource::Auto)
                .await
            {
                Ok(file) => {
                    let _step = db.setup_pause.step().await;
                    super::store(db, id, File::Pdf(PdfSource::Auto, &file.bytes)).await?;
                    round.copied.push(kind);
                    continue;
                }
                Err(failure) => failure,
            },
            _ => match provider.received_envelope(&remote).await {
                Ok(xml) => {
                    let _step = db.setup_pause.step().await;
                    super::store(db, id, File::Envelope(&xml)).await?;
                    round.copied.push(kind);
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
            let refusal = match failure.http_status {
                404 => Refusal::Missing,
                410 => Refusal::Gone,
                _ => Refusal::Passing,
            };
            let _step = db.setup_pause.step().await;
            super::note_failure(db, id, kind, &failure.message, refusal, revision).await?;
        }
        match problem {
            // An answered failure of the postman's own server concerns this file.
            Some(problem)
                if failure.kind == FailureKind::Http
                    && problem.kind == PostmanProblemKind::NoAnswer => {}
            Some(problem)
                if matches!(
                    problem.kind,
                    PostmanProblemKind::Access | PostmanProblemKind::Credit
                ) =>
            {
                round.failed.push((Some(kind), problem.until));
            }
            Some(problem) => {
                round.failed.push((None, problem.until));
                break;
            }
            None => {}
        }
    }
    if !round.copied.is_empty() {
        let _step = db.setup_pause.step().await;
        show(db, schema).await?;
    }
    Ok(round)
}

/// New files first, then the oldest, then those only a previous key could not
/// see, and at the end some of those the postman did not have, the longest due
/// first.
async fn missing(
    db: &DatabaseContext,
    channel: &Channel,
    kinds: &[CopyKind],
) -> Result<Vec<(i64, String, CopyKind)>, Status> {
    let kinds = super::offered(channel.protocol)
        .into_iter()
        .filter(|kind| kinds.contains(kind))
        .map(i32::from)
        .collect::<Vec<_>>();
    let rows = sqlx::query_as::<_, (i64, String, i32)>(
        "SELECT id, provider_document_id, kind FROM (
             SELECT inbox.id, inbox.provider_document_id, wanted.kind, COALESCE(saved.missing AND saved.failures > 0, FALSE) AS repeated,
                    row_number() OVER (PARTITION BY COALESCE(saved.missing AND saved.failures > 0, FALSE)
                        ORDER BY inbox.settled_at > CURRENT_TIMESTAMP - INTERVAL '1 hour' DESC, COALESCE(saved.missing, FALSE),
                                 CASE WHEN saved.missing THEN saved.retry_at END, wanted.kind,
                                 COALESCE(details.received_at, inbox.received_at), inbox.id) AS place
             FROM e_inbox inbox CROSS JOIN unnest($2::INTEGER[]) AS wanted(kind)
             LEFT JOIN einvoicing_received_copies saved ON saved.inbox_id = inbox.id AND saved.kind = wanted.kind
             LEFT JOIN einvoicing_received_details details ON details.inbox_id = inbox.id
             WHERE inbox.channel_id = $1 AND lower(inbox.receiver) = lower($3) AND inbox.provider_document_id <> ''
               AND inbox.fetched AND inbox.settled_at IS NOT NULL
               AND (saved.inbox_id IS NULL OR (saved.content IS NULL AND saved.retry_at <= CURRENT_TIMESTAMP))
         ) due
         WHERE NOT repeated OR place <= $5
         ORDER BY repeated, place LIMIT $4",
    )
    .bind(channel.id).bind(&kinds).bind(&channel.participant_id).bind(ROUND).bind(REPEATED)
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

//! Received invoices arrive by themselves. They land only in the eFaktúra
//! tables, the archive and the Received list, like after a person's Refresh.

use std::collections::HashMap;
use std::time::Duration;

use common::proto::kompress::einvoicing as api;
use jiff::Timestamp;
use tokio::sync::mpsc;
use tonic::Status;

use super::super::super::{ID, service};
use super::super::tracking::poll::Backoff;
use super::super::Protocol;
use crate::db::DatabaseContext;
use crate::modules::{legal_archive, xml};
use crate::search::IndexCommand;

/// Between two looks at a working connection. Refresh looks at once.
const PAUSE: Duration = Duration::from_secs(300);

/// Failures by connection. A saved change, such as a new key, starts over.
#[derive(Default)]
pub(in crate::modules::einvoicing) struct Failures(pub(super) HashMap<i64, Backoff>);

pub(in crate::modules::einvoicing::postman) async fn run(db: &DatabaseContext, indexer: &mpsc::Sender<IndexCommand>) {
    let mut failures = Failures::default();
    let mut unasked = Failures::default();
    loop {
        if let Err(error) = collect(db, indexer, &mut failures).await {
            tracing::warn!(?error, "Could not list the connections to receive from");
        }
        if let Err(error) = super::warnings::collect(db, &mut unasked).await {
            tracing::warn!(?error, "Could not list the invoices to ask about again");
        }
        // A connection that failed waits a minute first, then longer.
        let pause = if failures.0.is_empty() { PAUSE } else { Duration::from_secs(60) };
        tokio::time::sleep(pause).await;
    }
}

pub(in crate::modules::einvoicing) async fn collect(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    failures: &mut Failures,
) -> sqlx::Result<()> {
    let step = db.setup_pause.step().await;
    let connections = sqlx::query_as::<_, (String, String, i64, String, jiff_sqlx::Timestamp)>(
        "SELECT s.name, c.name, c.id, c.protocol, c.updated_at
         FROM einvoicing_channels c JOIN schemas s ON s.id = c.schema_id
         WHERE NOT c.disabled AND c.endpoint <> '' AND c.participant_id <> ''
           AND (SELECT count(*) FROM profile_modules WHERE scope_name = s.name AND module_id = ANY($1)) = $2
         ORDER BY c.id",
    )
    .bind([ID, xml::ID, legal_archive::ID]).bind(3_i64)
    .fetch_all(db.pool()).await?;
    drop(step);
    let mut previous = std::mem::take(&mut failures.0);
    for (profile, channel, id, protocol, revision) in connections {
        // Without a durable cursor a listing holds only what still waits to be
        // acknowledged, so a person decides when to take it.
        if !Protocol::parse(&protocol).is_ok_and(|protocol| protocol.postman().capabilities().durable_cursor) {
            continue;
        }
        let revision = revision.to_jiff();
        let last = previous.remove(&id).filter(|last| last.revision == revision);
        if let Some(last) = last && last.waiting(Timestamp::now()) {
            failures.0.insert(id, last);
            continue;
        }
        let until = match receive(db, indexer, profile, channel).await {
            Ok(received) if received.failures.is_empty() && !received.has_more => continue,
            // The page with an unfinished document is read again next time.
            Ok(received) => received.problem.and_then(|problem| problem.until.parse().ok()),
            Err(error) => {
                tracing::warn!(id, code = ?error.code(), "Could not receive invoices in the background");
                None
            }
        };
        failures.0.insert(id, Backoff::failed(last, revision, Timestamp::now()).no_sooner(until));
    }
    Ok(())
}

async fn receive(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    profile_name: String,
    channel: String,
) -> Result<api::ReceiveDocumentsResponse, Status> {
    let request = api::ReceiveDocumentsRequest { profile_name, channel };
    // A receive can span many pages. Each transaction takes its own step.
    service::receive_documents(db, indexer, &xml::Writer::system(), &request).await
}

//! A cursor belongs to one pinned account. Commit its page together with the
//! verifications it schedules so one unavailable invoice cannot hold up others.

use std::collections::{BTreeMap, HashMap, HashSet};

use digital_postman::{MlsStatus, Outgoing, TransferStatus};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use tonic::{Code, Status};

use super::poll::Backoff;
use super::super::problem::{self, Problem, Work};
use super::{
    Channel, DatabaseContext, Protocol, Summary, changed, provider_failed, service, storage,
    transport,
};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Change {
    updated: Option<Timestamp>,
    transfer: TransferStatus,
    failure: Option<String>,
    mls: Option<MlsStatus>,
    reason: Option<String>,
    mls_at: Option<Timestamp>,
}

impl From<&Summary> for Change {
    fn from(summary: &Summary) -> Self {
        Self {
            updated: summary.provider_updated_at,
            transfer: summary.transfer,
            failure: summary.failure.clone(),
            mls: summary.mls,
            reason: summary.mls_reason.clone(),
            mls_at: summary.mls_at,
        }
    }
}

impl Change {
    fn read(bytes: &[u8]) -> Result<Self, Status> {
        serde_json::from_slice(bytes).map_err(|_| super::damaged())
    }

    // The transfer and the recipient's MLS are independent. Detail can bring
    // either one forward with no time, or with a different provider's clock.
    // Only undo a known result when the incoming event itself proves it is later.
    fn merge(&mut self, next: Self) {
        use TransferStatus::*;
        let saved_at = self.updated.max(self.mls_at);
        let later = |at| saved_at.zip(at).is_some_and(|(saved, new)| new > saved);
        let transfer_back = match self.transfer {
            Queued => false,
            Sending => next.transfer == Queued,
            Sent => !matches!(next.transfer, Sent | Failed),
            Failed | Issued => next.transfer != self.transfer,
        };
        let mls_back = (self.mls.is_some() && next.mls.is_none())
            || (self.mls == Some(MlsStatus::Rejected) && next.mls != self.mls);
        let keep_transfer = transfer_back && !later(next.updated);
        let keep_mls = mls_back && !later(next.mls_at.or(next.updated));
        let changed = (!keep_transfer && self.transfer != next.transfer)
            || (!keep_mls && self.mls != next.mls);

        if !keep_transfer {
            if self.transfer != next.transfer || self.failure.is_none()
                || (next.failure.is_some() && next.updated >= self.updated)
            {
                self.failure = next.failure;
            }
            self.transfer = next.transfer;
        }
        if !keep_mls {
            if self.mls != next.mls {
                self.mls = next.mls;
                self.reason = next.reason;
                self.mls_at = next.mls_at;
            } else {
                if self.reason.is_none() || (next.reason.is_some()
                    && next.mls_at.or(next.updated) >= self.mls_at.or(self.updated))
                {
                    self.reason = next.reason;
                }
                self.mls_at = self.mls_at.max(next.mls_at);
            }
        }
        // Remember the latest known time even if a new rejection carries
        // an earlier MLS time. A replay of the old acceptance must stay stale.
        if changed {
            self.updated = saved_at.max(next.updated);
        } else if !keep_transfer && !keep_mls {
            self.updated = self.updated.max(next.updated);
        }
    }
}

// Apply the saved state, verified listing and detail in that order. Never
// assign the listing's timestamp to a detail before comparing the two.
pub(super) fn include(
    previous: Option<&Summary>,
    pending: Option<&[u8]>,
    detail: &mut Summary,
) -> Result<(), Status> {
    let listed = pending.map(Change::read).transpose()?;
    let mut state = match (previous, listed) {
        (Some(previous), listed) => {
            let mut state = Change::from(previous);
            if let Some(listed) = listed {
                state.merge(listed);
            }
            state
        }
        (None, Some(listed)) => listed,
        (None, None) => return Ok(()),
    };
    state.merge(Change::from(&*detail));
    detail.transfer = state.transfer;
    detail.failure = state.failure;
    detail.mls = state.mls;
    detail.mls_reason = state.reason;
    detail.mls_at = state.mls_at;
    detail.provider_updated_at = state.updated;
    Ok(())
}

#[derive(Clone, Copy)]
enum Stage {
    Account,
    Listing,
}

#[derive(Default)]
pub(super) struct Accounts(HashMap<i64, (Backoff, Stage)>);

impl Accounts {
    // A revoked key would fail again for every delivery. An unavailable
    // change list, on the other hand, need not prevent ordinary detail reads.
    pub(super) fn blocked(&self, id: i64, revision: Timestamp) -> bool {
        matches!(self.0.get(&id), Some((retry, Stage::Account)) if retry.revision == revision)
    }
}

/// Connections with something to follow. An activated sandbox account can not
/// report on its tries any more.
const FOLLOWED: &str = "NOT c.activated
    AND EXISTS (SELECT 1 FROM einvoicing_deliveries d
                WHERE d.channel_id = c.id AND NOT d.retried AND d.provider_document_id <> ''
                  AND d.status IN ('submitted', 'accepted', 'tested'))";

/// The same, but an earlier connection only for as long as its last invoices
/// are asked about one by one. Later nobody misses its news.
pub(in crate::modules::einvoicing::postman) const UNSETTLED: &str = "NOT c.activated
    AND EXISTS (SELECT 1 FROM einvoicing_deliveries d
                WHERE d.channel_id = c.id AND NOT d.retried AND d.provider_document_id <> ''
                  AND (d.status = 'submitted' OR (d.status IN ('accepted', 'tested')
                       AND (NOT c.disabled OR d.created_at > CURRENT_TIMESTAMP - INTERVAL '168 hours'))))";

pub(super) async fn collect(
    db: &DatabaseContext, profiles: &[String], failures: &mut Accounts,
) -> sqlx::Result<()> {
    let step = db.setup_pause.step().await;
    let accounts = sqlx::query_as::<_, (String, String, i64, Option<String>, jiff_sqlx::Timestamp)>(sqlx::AssertSqlSafe(format!(
        "SELECT s.name, c.name, c.id, c.outgoing_cursor, c.updated_at
         FROM einvoicing_channels c JOIN schemas s ON c.schema_id = s.id
         WHERE s.name = ANY($1) AND c.protocol = $2 AND {FOLLOWED}"
    )))
    .bind(profiles)
    .bind(Protocol::Ipostar.as_str())
    .fetch_all(db.pool())
    .await?;
    drop(step);
    let mut previous = std::mem::take(&mut failures.0);
    for (profile, name, id, cursor, revision) in accounts {
        let revision = revision.to_jiff();
        let last = previous.remove(&id).filter(|(retry, _)| retry.revision == revision);
        if let Some((retry, stage)) = last && retry.waiting(Timestamp::now()) {
            failures.0.insert(id, (retry, stage));
            continue;
        }
        if let Err((stage, error)) = refresh(db, &profile, &name, id, cursor).await {
            let retry = Backoff::failed(last.map(|(retry, _)| retry), revision, Timestamp::now())
                .no_sooner(Problem::in_status(&error).and_then(|problem| problem.until));
            failures.0.insert(id, (retry, stage));
            tracing::warn!(id, code = ?error.code(), "Could not synchronize outgoing iPoštár changes");
        }
    }
    Ok(())
}

async fn refresh(
    db: &DatabaseContext,
    profile: &str,
    name: &str,
    id: i64,
    cursor: Option<String>,
) -> Result<(), (Stage, Status)> {
    let account = |error| (Stage::Account, error);
    let step = db.setup_pause.step().await;
    let (schema, channel) = service::load_channel(db, profile, name).await.map_err(account)?;
    drop(step);
    if channel.id != id || !channel.protocol.postman().capabilities().outgoing_status {
        return Err(account(changed()));
    }
    let followed = async {
        let (provider, sandbox) = super::super::authenticate(db, profile, schema, &channel).await.map_err(account)?;
        let sandbox = sandbox.ok_or_else(|| account(changed()))?;
        pages(db, schema, &channel, &provider, sandbox, cursor).await.map_err(|error| (Stage::Listing, error))
    }.await;
    // A change of the connection meanwhile is no fault.
    match &followed {
        Ok(()) => { Work::Following.note(db, schema, &channel, None).await; }
        Err((_, error)) if error.code() != Code::Aborted => {
            Work::Following.note(db, schema, &channel, Some(problem::of_status(error))).await;
        }
        Err(_) => {}
    }
    followed
}

async fn pages(
    db: &DatabaseContext,
    schema: i64,
    channel: &Channel,
    provider: &digital_postman::Provider<'_>,
    sandbox: bool,
    mut cursor: Option<String>,
) -> Result<(), Status> {
    let mut seen = HashSet::new();
    // Bound a catch-up pass so other accounts and queued transfers get a turn.
    // The connector paces every request, including the next page, and obeys 429.
    for _ in 0..10 {
        if !seen.insert(cursor.clone()) {
            return Err(changed());
        }
        let page = provider
            .outgoing(cursor.as_deref())
            .await
            .map_err(provider_failed)?;
        if page.next_cursor == cursor && page.items.is_empty() {
            break;
        }
        if seen.contains(&page.next_cursor) {
            return Err(changed());
        }
        let mut changes = BTreeMap::<String, Change>::new();
        for Outgoing {
            id,
            status,
            error,
            mls_status,
            mls_reason,
            mls_at,
            updated_at,
            sandbox: reported,
            ..
        } in page.items
        {
            if reported.is_some_and(|value| value != sandbox)
                || (!sandbox && mls_status == Some(MlsStatus::Simulated))
            {
                return Err(super::wrong_account());
            }
            // The provider returns updates in chronological order, including repeats.
            let change = Change {
                updated: Some(updated_at.ok_or_else(changed)?),
                transfer: status,
                failure: error.map(transport::truncate),
                mls: mls_status,
                reason: mls_reason.map(transport::truncate),
                mls_at,
            };
            if let Some(earlier) = changes.get_mut(&id) {
                earlier.merge(change);
            } else {
                changes.insert(id, change);
            }
        }
        checkpoint(
            db,
            schema,
            channel,
            sandbox,
            cursor.as_deref(),
            page.next_cursor.as_deref(),
            changes,
        )
        .await?;
        cursor = page.next_cursor;
        if !page.has_more {
            break;
        }
    }
    Ok(())
}

async fn checkpoint(
    db: &DatabaseContext,
    schema: i64,
    channel: &Channel,
    sandbox: bool,
    cursor: Option<&str>,
    next: Option<&str>,
    changes: BTreeMap<String, Change>,
) -> Result<(), Status> {
    let _step = db.setup_pause.step().await;
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let advanced = sqlx::query(
        "UPDATE einvoicing_channels SET outgoing_cursor = $4
         WHERE schema_id = $1 AND id = $2 AND outgoing_cursor IS NOT DISTINCT FROM $3 AND sandbox = $5",
    ).bind(schema).bind(channel.id).bind(cursor).bind(next).bind(sandbox)
        .execute(&mut *tx).await.map_err(crate::error::database)?;
    if advanced.rows_affected() != 1 {
        return Err(changed());
    }
    storage::lock_receiver(&mut tx, schema, channel).await?;
    let ids = changes.keys().cloned().collect::<Vec<_>>();
    let rows = sqlx::query(
        "SELECT d.id, d.provider_document_id, d.pending_change,
                (SELECT summary FROM einvoicing_tracking WHERE delivery_id = d.id ORDER BY id DESC LIMIT 1) AS summary
         FROM einvoicing_deliveries d
         WHERE d.schema_id = $1 AND d.channel_id = $2 AND d.sandbox = $3
           AND NOT d.retried AND d.provider_document_id <> '' AND d.provider_document_id = ANY($4)
           AND d.status IN ('submitted', 'accepted', 'tested')
           AND d.route->>'protocol' = $5 AND d.route->>'endpoint' = $6
           AND lower(d.route->>'participant_id') = lower($7)
         ORDER BY d.id FOR UPDATE OF d",
    ).bind(schema).bind(channel.id).bind(sandbox).bind(&ids)
        .bind(channel.protocol.as_str()).bind(&channel.endpoint).bind(&channel.participant_id)
        .fetch_all(&mut *tx).await.map_err(crate::error::database)?;
    for row in rows {
        let mut change = changes[row.get::<&str, _>("provider_document_id")].clone();
        if let Some(bytes) = row.get::<Option<Vec<u8>>, _>("pending_change") {
            let mut pending = Change::read(&bytes)?;
            pending.merge(change);
            change = pending;
        } else if let Some(bytes) = row.get::<Option<Vec<u8>>, _>("summary") {
            let saved = Change::from(&Summary::read(&bytes)?);
            let mut merged = saved.clone();
            merged.merge(change.clone());
            if merged == saved {
                continue;
            }
        }
        sqlx::query("UPDATE einvoicing_deliveries SET pending_change = $2 WHERE id = $1")
            .bind(row.get::<i64, _>("id"))
            .bind(serde_json::to_vec(&change).map_err(crate::error::internal)?)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::database)?;
    }
    tx.commit().await.map_err(crate::error::database)
}

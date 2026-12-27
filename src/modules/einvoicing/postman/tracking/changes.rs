//! A cursor belongs to one pinned account. Commit its page together with the
//! verifications it schedules so one unavailable invoice cannot hold up others.

use std::collections::{BTreeMap, HashSet};

use digital_postman::{MlsStatus, Outgoing, TransferStatus};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use tonic::Status;

use super::{
    Channel, DatabaseContext, Protocol, Summary, changed, provider_failed, service, storage,
    transport,
};

#[derive(Serialize, Deserialize)]
struct Change {
    updated: Timestamp,
    transfer: TransferStatus,
    mls: Option<MlsStatus>,
    reason: Option<String>,
    mls_at: Option<Timestamp>,
}

impl Change {
    fn read(bytes: &[u8]) -> Result<Self, Status> {
        serde_json::from_slice(bytes).map_err(|_| super::damaged())
    }

    fn observed(&self, summary: &Summary) -> bool {
        summary
            .provider_updated_at
            .is_some_and(|at| at > self.updated)
            || (self.transfer == summary.transfer
                && self.mls == summary.mls
                && self.reason == summary.mls_reason
                && self.mls_at == summary.mls_at)
    }
}

// Called only after checking the account, original XML and current transfer.
// The list can already contain the MLS while the detail still lacks it.
pub(super) fn include(bytes: &[u8], summary: &mut Summary) -> Result<(), Status> {
    let change = Change::read(bytes)?;
    if summary
        .provider_updated_at
        .is_some_and(|at| at > change.updated)
        || summary
            .mls_at
            .is_some_and(|at| at > change.mls_at.unwrap_or(change.updated))
    {
        return Ok(());
    }
    if change.mls.is_some() {
        if change.transfer != summary.transfer {
            return Err(changed());
        }
        let same = summary.mls == change.mls;
        summary.mls = change.mls;
        if change.reason.is_some() || !same {
            summary.mls_reason = change.reason;
        }
        if change.mls_at.is_some() || !same {
            summary.mls_at = change.mls_at;
        }
        summary.provider_updated_at = Some(change.updated);
    }
    Ok(())
}

pub(super) async fn collect(db: &DatabaseContext, profiles: &[String]) -> sqlx::Result<()> {
    let accounts = sqlx::query_as::<_, (String, String, i64, Option<String>)>(
        "SELECT s.name, c.name, c.id, c.outgoing_cursor
         FROM einvoicing_channels c JOIN schemas s ON c.schema_id = s.id
         WHERE s.name = ANY($1) AND c.protocol = $2
           AND EXISTS (SELECT 1 FROM einvoicing_deliveries d
                       WHERE d.channel_id = c.id AND NOT d.retried AND d.provider_document_id <> ''
                         AND d.status IN ('submitted', 'accepted', 'tested'))",
    )
    .bind(profiles)
    .bind(Protocol::Ipostar.as_str())
    .fetch_all(db.pool())
    .await?;
    for (profile, name, id, cursor) in accounts {
        if let Err(error) = pages(db, &profile, &name, id, cursor).await {
            tracing::warn!(id, code = ?error.code(), "Could not synchronize outgoing iPoštár changes");
        }
    }
    Ok(())
}

async fn pages(
    db: &DatabaseContext,
    profile: &str,
    name: &str,
    id: i64,
    mut cursor: Option<String>,
) -> Result<(), Status> {
    let (schema, channel) = service::load_channel(db, profile, name).await?;
    if channel.id != id || !channel.protocol.postman().capabilities().outgoing_status {
        return Err(changed());
    }
    let (provider, sandbox) = super::super::authenticate(db, profile, schema, &channel).await?;
    let sandbox = sandbox.ok_or_else(changed)?;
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
        let mut changes = BTreeMap::new();
        for Outgoing {
            id,
            status,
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
            changes.insert(
                id,
                Change {
                    updated: updated_at.ok_or_else(changed)?,
                    transfer: status,
                    mls: mls_status,
                    reason: mls_reason.map(transport::truncate),
                    mls_at,
                },
            );
        }
        checkpoint(
            db,
            schema,
            &channel,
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
        let change = &changes[row.get::<&str, _>("provider_document_id")];
        let pending = row.get::<Option<Vec<u8>>, _>("pending_change");
        if let Some(bytes) = pending {
            if Change::read(&bytes)?.updated > change.updated {
                continue;
            }
        } else if let Some(bytes) = row.get::<Option<Vec<u8>>, _>("summary")
            && change.observed(&Summary::read(&bytes)?)
        {
            continue;
        }
        sqlx::query("UPDATE einvoicing_deliveries SET pending_change = $2 WHERE id = $1")
            .bind(row.get::<i64, _>("id"))
            .bind(serde_json::to_vec(change).map_err(crate::error::internal)?)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::database)?;
    }
    tx.commit().await.map_err(crate::error::database)
}

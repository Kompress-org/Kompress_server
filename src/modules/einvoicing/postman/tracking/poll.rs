use std::collections::HashMap;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use tokio::time::sleep;

use super::{DatabaseContext, DeliveryStatus, Protocol, Summary, api, storage, sync};
use crate::modules::{einvoicing, xml};

fn due(
    status: DeliveryStatus,
    has_mls: bool,
    age: SignedDuration,
    elapsed: SignedDuration,
) -> bool {
    let active = match status {
        DeliveryStatus::Submitted => true,
        DeliveryStatus::Accepted | DeliveryStatus::Tested => {
            !has_mls && age < SignedDuration::from_hours(168)
        }
        _ => false,
    };
    active && elapsed >= SignedDuration::from_secs(10).max(age / 4)
}

#[derive(sqlx::FromRow)]
struct Candidate {
    id: i64,
    status: String,
    created_at: jiff_sqlx::Timestamp,
    summary: Option<Vec<u8>>,
}

impl Candidate {
    fn is_due(&self, failed_at: Option<Timestamp>) -> Result<bool, tonic::Status> {
        let created = self.created_at.to_jiff();
        let now = Timestamp::now();
        let status = DeliveryStatus::parse(&self.status)?;
        let age = now.duration_since(created);
        if failed_at.is_some_and(|at| !due(status, false, age, now.duration_since(at))) {
            return Ok(false);
        }
        let summary = self.summary.as_deref().map(Summary::read).transpose()?;
        let last = summary.as_ref().map(|s| s.synced_at).unwrap_or(created);
        Ok(due(
            status,
            summary.is_some_and(|s| s.mls.is_some()),
            age,
            now.duration_since(last),
        ))
    }
}

pub(in crate::modules::einvoicing) async fn poll(
    db: &DatabaseContext,
    failures: &mut HashMap<i64, Timestamp>,
) -> sqlx::Result<()> {
    let profiles = sqlx::query_scalar::<_, String>(
        "SELECT s.name FROM schemas s
         JOIN profile_modules m ON m.scope_name = s.name AND m.module_id = $1
         WHERE EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = s.name AND module_id = $2)",
    )
    .bind(einvoicing::ID)
    .bind(xml::ID)
    .fetch_all(db.pool())
    .await?;
    let mut next = HashMap::new();
    for profile in profiles {
        storage::retry_pending(db, &profile).await;
        let candidates = sqlx::query_as::<_, Candidate>(
            "SELECT d.id, d.status, d.created_at,
                    (SELECT summary FROM einvoicing_tracking WHERE delivery_id = d.id ORDER BY id DESC LIMIT 1) AS summary
             FROM einvoicing_deliveries d
             JOIN schemas s ON s.id = d.schema_id
             JOIN einvoicing_channels c ON c.schema_id = d.schema_id AND c.id = d.channel_id
             WHERE s.name = $1 AND NOT c.disabled AND c.protocol = $2 AND d.route->>'protocol' = c.protocol
               AND NOT d.retried AND d.provider_document_id <> ''
               AND (d.status = 'submitted' OR (d.status IN ('accepted', 'tested')
                    AND d.created_at > CURRENT_TIMESTAMP - INTERVAL '168 hours'))
             ORDER BY d.status <> 'submitted', d.id",
        ).bind(&profile).bind(Protocol::Ipostar.as_str()).fetch_all(db.pool()).await?;
        for candidate in candidates {
            let id = candidate.id;
            let failed = failures.get(&id).copied();
            let input = api::SyncDeliveryRequest {
                profile_name: profile.clone(),
                delivery_id: id,
            };
            let result = match candidate.is_due(failed) {
                Ok(false) => {
                    if let Some(at) = failed {
                        next.insert(id, at);
                    }
                    continue;
                }
                Ok(true) => {
                    let result = sync(db, &input).await;
                    // The connector also spaces individual requests, including manual refreshes.
                    sleep(Duration::from_secs(2)).await;
                    result
                }
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                next.insert(id, Timestamp::now());
                if error.code() != tonic::Code::Aborted {
                    tracing::warn!(id, code = ?error.code(), "Could not refresh iPoštár delivery");
                }
            }
        }
    }
    *failures = next;
    Ok(())
}

pub(crate) fn spawn_tracking(db: DatabaseContext) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut failures = HashMap::new();
        loop {
            sleep(Duration::from_secs(10)).await;
            if let Err(error) = poll(&db, &mut failures).await {
                tracing::warn!(?error, "Could not list iPoštár deliveries");
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use DeliveryStatus::*;

    #[test]
    fn tracking_schedule_backs_off_until_transfer_or_mls_deadline() {
        let seconds = SignedDuration::from_secs;
        for status in [Submitted, Accepted, Tested] {
            assert!(!due(status, false, seconds(20), seconds(9)));
            assert!(due(status, false, seconds(20), seconds(10)));
            assert!(!due(status, false, seconds(100), seconds(24)));
            assert!(due(status, false, seconds(100), seconds(25)));
            assert_eq!(
                due(status, true, seconds(100), seconds(25)),
                status == Submitted
            );
            let week = SignedDuration::from_hours(168);
            assert_eq!(due(status, false, week, week), status == Submitted);
        }
        assert!(!due(Rejected, false, seconds(20), seconds(15)));
    }
}

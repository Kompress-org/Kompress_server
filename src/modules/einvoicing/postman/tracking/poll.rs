use std::collections::HashMap;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use tokio::time::{Instant, sleep};

use super::{DatabaseContext, DeliveryStatus, Protocol, Summary, TransferStatus, storage, sync};
use crate::modules::{einvoicing, xml};

#[derive(sqlx::FromRow)]
struct Candidate {
    profile: String,
    id: i64,
    status: String,
    created_at: jiff_sqlx::Timestamp,
    summary: Option<Vec<u8>>,
    changed: bool,
}

impl Candidate {
    fn priority(
        &self, now: Timestamp, failed: Option<Timestamp>,
    ) -> Result<Option<(bool, Timestamp, i64)>, tonic::Status> {
        let created = self.created_at.to_jiff();
        let age = now.duration_since(created);
        let last = failed.unwrap_or(created);
        let status = DeliveryStatus::parse(&self.status)?;
        // A new cursor entry takes precedence over the age of the invoice,
        // including a late refusal after an earlier positive MLS.
        if self.changed {
            return Ok(failed.is_none_or(|at| now.duration_since(at) >= SignedDuration::from_secs(60))
                .then_some((true, last, self.id)));
        }
        let mut interval = SignedDuration::from_secs(10).max(age / 4);
        if status == DeliveryStatus::Submitted {
            interval = interval.min(SignedDuration::from_hours(1));
        }
        if now.duration_since(last) < interval {
            return Ok(None);
        }
        let summary = self.summary.as_deref().map(Summary::read).transpose()?;
        let last = summary.as_ref().map_or(last, |s| s.synced_at.max(last));
        let waiting = match status {
            DeliveryStatus::Submitted => true,
            DeliveryStatus::Accepted | DeliveryStatus::Tested => {
                if age >= SignedDuration::from_hours(168) || summary.is_some_and(|s| {
                    s.mls.is_some() && s.evidence_sha256.is_some()
                        && (s.transfer == TransferStatus::Failed || s.receipt_sha256.is_some())
                }) {
                    return Ok(None);
                }
                false
            }
            _ => return Ok(None),
        };
        Ok((now.duration_since(last) >= interval).then_some((!waiting, last, self.id)))
    }
}

fn due(
    candidates: Vec<Candidate>,
    failures: &mut HashMap<i64, Timestamp>,
    now: Timestamp,
) -> Vec<(String, i64)> {
    let mut previous = std::mem::take(failures);
    let mut ready = Vec::new();
    for candidate in candidates {
        let id = candidate.id;
        let failed = previous.remove(&id);
        if let Some(at) = failed {
            failures.insert(id, at);
        }
        match candidate.priority(now, failed) {
            Ok(Some(key)) => ready.push((key, (candidate.profile, id))),
            Ok(None) => {}
            Err(error) => {
                failures.insert(id, now);
                tracing::warn!(id, code = ?error.code(), "Invalid iPoštár tracking data");
            }
        }
    }
    ready.sort_unstable_by_key(|(key, _)| *key);
    ready.truncate(ready.partition_point(|((settled, _, _), _)| !*settled) + 10);
    ready.into_iter().map(|(_, input)| input).collect()
}

pub(in crate::modules::einvoicing) async fn poll(
    db: &DatabaseContext,
    failures: &mut HashMap<i64, Timestamp>,
    retry: bool,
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
    if retry {
        for profile in &profiles {
            storage::retry_pending(db, profile).await;
        }
        super::changes::collect(db, &profiles).await?;
    }
    let candidates = sqlx::query_as::<_, Candidate>(
        "SELECT s.name AS profile, d.id, d.status, d.created_at, d.pending_change IS NOT NULL AS changed,
                (SELECT summary FROM einvoicing_tracking WHERE delivery_id = d.id ORDER BY id DESC LIMIT 1) AS summary
         FROM einvoicing_deliveries d
         JOIN schemas s ON s.id = d.schema_id
         JOIN einvoicing_channels c ON c.schema_id = d.schema_id AND c.id = d.channel_id
         WHERE s.name = ANY($1) AND c.protocol = $2 AND d.route->>'protocol' = c.protocol
           AND NOT d.retried AND d.provider_document_id <> ''
           AND (d.status = 'submitted' OR (d.status IN ('accepted', 'tested')
                AND (d.pending_change IS NOT NULL OR d.created_at > CURRENT_TIMESTAMP - INTERVAL '168 hours')))",
    ).bind(&profiles).bind(Protocol::Ipostar.as_str()).fetch_all(db.pool()).await?;
    for (profile, id) in due(candidates, failures, Timestamp::now()) {
        failures.remove(&id);
        if let Err(error) = sync(db, &profile, id).await {
            failures.insert(id, Timestamp::now());
            if error.code() != tonic::Code::Aborted {
                tracing::warn!(id, code = ?error.code(), "Could not refresh iPoštár delivery");
            }
        }
        // The connector also spaces individual requests.
        sleep(Duration::from_secs(2)).await;
    }
    Ok(())
}

pub(crate) fn spawn_tracking(db: DatabaseContext) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut failures = HashMap::new();
        let mut next_retry = Instant::now();
        loop {
            sleep(Duration::from_secs(10)).await;
            let retry = Instant::now() >= next_retry;
            if retry {
                next_retry = Instant::now() + Duration::from_secs(60);
            }
            if let Err(error) = poll(&db, &mut failures, retry).await {
                tracing::warn!(?error, "Could not list iPoštár deliveries");
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use DeliveryStatus::*;
    use jiff_sqlx::ToSqlx;

    #[test]
    fn tracking_schedule_backs_off_until_transfer_or_mls_deadline() {
        let now = Timestamp::now();
        let ago = |seconds| now - SignedDuration::from_secs(seconds);
        let candidate = |id, status: DeliveryStatus, age| Candidate {
            id, profile: format!("profile{}", id % 2), status: status.as_str().into(),
            created_at: ago(age).to_sqlx(), summary: None, changed: false,
        };
        let mut candidates: Vec<_> = (1..=15).map(|id| candidate(id, Accepted, 100 + id)).collect();
        candidates.extend([candidate(16, Submitted, 10), candidate(17, Submitted, 100),
            candidate(18, Submitted, 9), candidate(19, Submitted, 100)]);
        let mut failures = HashMap::from([(19, ago(24))]);
        let ready = due(candidates, &mut failures, now);
        assert_eq!(ready.iter().map(|(_, id)| *id).collect::<Vec<_>>(),
            [17, 16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6]);
        assert_ne!(ready[0].0, ready[1].0);
        assert_eq!(failures[&19], ago(24));
        assert_eq!(due(vec![candidate(19, Submitted, 100)], &mut failures, now + SignedDuration::from_secs(2)).len(), 1);
        for status in [Submitted, Accepted, Tested, Rejected] {
            let item = candidate(1, status, 7 * 86400);
            assert_eq!(item.priority(now, None).unwrap().is_some(), status == Submitted);
        }
        let mut late = candidate(20, Accepted, 90 * 86400);
        late.changed = true;
        assert!(late.priority(now, None).unwrap().is_some());
        assert!(late.priority(now, Some(ago(59))).unwrap().is_none());
        assert!(late.priority(now, Some(ago(60))).unwrap().is_some());
        let waiting = candidate(1, Submitted, 86400);
        assert!(waiting.priority(now, Some(ago(3599))).unwrap().is_none());
        assert!(waiting.priority(now, Some(ago(3600))).unwrap().is_some());
        assert!(candidate(1, Accepted, 86400).priority(now, Some(ago(3600))).unwrap().is_none());
        let mut item = candidate(1, Accepted, 100);
        let mut summary = super::super::test_report(TransferStatus::Sent, false, None).summary;
        summary.synced_at = ago(25);
        summary.mls = Some(digital_postman::MlsStatus::Accepted);
        for (transfer, json, receipt, expected) in [
            (TransferStatus::Sent, None, None, true),
            (TransferStatus::Sent, Some("json"), None, true),
            (TransferStatus::Sent, Some("json"), Some("receipt"), false),
            (TransferStatus::Failed, Some("json"), None, false),
        ] {
            summary.transfer = transfer;
            summary.evidence_sha256 = json.map(String::from);
            summary.receipt_sha256 = receipt.map(String::from);
            item.summary = Some(serde_json::to_vec(&summary).unwrap());
            assert_eq!(item.priority(now, None).unwrap().is_some(), expected);
        }
    }
}

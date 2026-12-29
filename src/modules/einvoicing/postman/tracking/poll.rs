use std::collections::HashMap;
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use tokio::time::{Instant, sleep};

use super::{DatabaseContext, DeliveryStatus, Protocol, Summary, TransferStatus, storage, sync};
use crate::modules::{einvoicing, xml};

// Configuration saves (including key rotation) advance updated_at. Cursor
// checkpoints and account probes leave it alone. Never cache the credentials.
#[derive(Clone, Copy)]
pub(in crate::modules::einvoicing) struct Backoff {
    pub(in crate::modules::einvoicing) revision: Timestamp,
    failed_at: Timestamp,
    delay: SignedDuration,
}

impl Backoff {
    pub(in crate::modules::einvoicing) fn failed(previous: Option<Self>, revision: Timestamp, now: Timestamp) -> Self {
        let delay = previous.filter(|last| last.revision == revision)
            .map_or(SignedDuration::from_secs(60), |last| {
                (last.delay + last.delay).min(SignedDuration::from_hours(4))
            });
        Self { revision, failed_at: now, delay }
    }

    /// A pause the postman asked for is kept in full and not much longer.
    pub(in crate::modules::einvoicing) fn no_sooner(mut self, until: Option<Timestamp>) -> Self {
        if let Some(until) = until {
            self.delay = until.duration_since(self.failed_at).max(SignedDuration::from_secs(60));
        }
        self
    }

    pub(in crate::modules::einvoicing) fn waiting(self, now: Timestamp) -> bool {
        now.duration_since(self.failed_at) < self.delay
    }
}

#[derive(Default)]
pub(in crate::modules::einvoicing) struct Schedule {
    accounts: super::changes::Accounts,
    deliveries: HashMap<i64, Backoff>,
}

#[derive(sqlx::FromRow)]
struct Candidate {
    profile: String,
    id: i64,
    channel_id: i64,
    revision: jiff_sqlx::Timestamp,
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
            return Ok(Some((true, last, self.id)));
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
    schedule: &mut Schedule,
    now: Timestamp,
) -> Vec<(String, i64, Timestamp)> {
    let mut previous = std::mem::take(&mut schedule.deliveries);
    let mut ready = Vec::new();
    for candidate in candidates {
        let id = candidate.id;
        let revision = candidate.revision.to_jiff();
        let failed = previous.remove(&id).filter(|last| last.revision == revision);
        if let Some(last) = failed {
            schedule.deliveries.insert(id, last);
            if last.waiting(now) {
                continue;
            }
        }
        if schedule.accounts.blocked(candidate.channel_id, revision) {
            continue;
        }
        match candidate.priority(now, failed.map(|last| last.failed_at)) {
            Ok(Some(key)) => ready.push((key, (candidate.profile, id, revision))),
            Ok(None) => {}
            Err(error) => {
                schedule.deliveries.insert(id, Backoff::failed(failed, revision, now));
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
    schedule: &mut Schedule,
    retry: bool,
) -> sqlx::Result<()> {
    let step = db.setup_pause.step().await;
    let profiles = sqlx::query_scalar::<_, String>(
        "SELECT s.name FROM schemas s
         JOIN profile_modules m ON m.scope_name = s.name AND m.module_id = $1
         WHERE EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = s.name AND module_id = $2)",
    )
    .bind(einvoicing::ID)
    .bind(xml::ID)
    .fetch_all(db.pool())
    .await?;
    drop(step);
    if retry {
        for profile in &profiles {
            let _step = db.setup_pause.step().await;
            storage::retry_pending(db, profile).await;
        }
        super::changes::collect(db, &profiles, &mut schedule.accounts).await?;
    }
    let step = db.setup_pause.step().await;
    let candidates = sqlx::query_as::<_, Candidate>(
        "SELECT s.name AS profile, d.id, d.channel_id, c.updated_at AS revision,
                d.status, d.created_at, d.pending_change IS NOT NULL AS changed,
                (SELECT summary FROM einvoicing_tracking WHERE delivery_id = d.id ORDER BY id DESC LIMIT 1) AS summary
         FROM einvoicing_deliveries d
         JOIN schemas s ON s.id = d.schema_id
         JOIN einvoicing_channels c ON c.schema_id = d.schema_id AND c.id = d.channel_id
         WHERE s.name = ANY($1) AND c.protocol = $2 AND d.route->>'protocol' = c.protocol
           AND NOT c.activated AND NOT d.retried AND d.provider_document_id <> ''
           AND (d.status = 'submitted' OR (d.status IN ('accepted', 'tested')
                AND (d.pending_change IS NOT NULL OR d.created_at > CURRENT_TIMESTAMP - INTERVAL '168 hours')))",
    ).bind(&profiles).bind(Protocol::Ipostar.as_str()).fetch_all(db.pool()).await?;
    drop(step);
    for (profile, id, revision) in due(candidates, schedule, Timestamp::now()) {
        let previous = schedule.deliveries.remove(&id);
        // Each delivery and change page releases its step during provider calls.
        if let Err(error) = sync(db, &profile, id).await {
            let retry = Backoff::failed(previous, revision, Timestamp::now());
            schedule.deliveries.insert(id, retry);
            tracing::warn!(id, code = ?error.code(), delay = ?retry.delay, "Could not refresh iPoštár delivery");
        }
        // The connector also spaces individual requests.
        sleep(Duration::from_secs(2)).await;
    }
    Ok(())
}

/// Follows sent invoices, brings in received ones, copies their files and tells
/// what was decided about them. A long catch-up of the inbox must not hold up
/// the news about what was sent.
pub(crate) fn spawn_tracking(
    db: DatabaseContext,
    indexer: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        tokio::join!(
            follow(&db),
            super::super::inbox::background::run(&db, &indexer),
            alone(&db, "Copying the files of received documents", |db| async move {
                einvoicing::received_files::background::run(&db).await
            }),
            alone(&db, "Telling the postmen what was decided", |db| async move {
                einvoicing::checklist::telling::run(&db).await
            }),
        );
    })
}

/// Work of its own, so an error in the program there can not end the others. It
/// starts again after a pause and ends together with them, because a dropped
/// set stops its tasks.
async fn alone<Work, Running>(db: &DatabaseContext, name: &'static str, work: Work)
where
    Work: Fn(DatabaseContext) -> Running,
    Running: Future<Output = ()> + Send + 'static,
{
    loop {
        let mut task = tokio::task::JoinSet::new();
        task.spawn(work(db.clone()));
        if let Some(Err(error)) = task.join_next().await {
            tracing::error!(name, ?error, "A part of the work with the postmen has stopped");
        }
        sleep(Duration::from_secs(300)).await;
    }
}

async fn follow(db: &DatabaseContext) {
    let mut schedule = Schedule::default();
    let mut next_retry = Instant::now();
    loop {
        sleep(Duration::from_secs(10)).await;
        let retry = Instant::now() >= next_retry;
        if retry {
            next_retry = Instant::now() + Duration::from_secs(60);
        }
        if let Err(error) = poll(db, &mut schedule, retry).await {
            tracing::warn!(?error, "Could not list iPoštár deliveries");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use DeliveryStatus::*;
    use jiff_sqlx::ToSqlx;

    #[test]
    fn tracking_failures_double_to_four_hours_and_reset_after_success_or_key_rotation() {
        let version = Timestamp::now();
        let mut now = version;
        let mut last = None;
        for minutes in [1, 2, 4, 8, 16, 32, 64, 128, 240, 240] {
            let retry = Backoff::failed(last, version, now);
            now += SignedDuration::from_secs(minutes * 60);
            assert!(retry.waiting(now - SignedDuration::from_secs(1)));
            assert!(!retry.waiting(now));
            last = Some(retry);
        }
        let mut schedule = Schedule::default();
        let pending = |revision: Timestamp| Candidate {
            id: 8, channel_id: 7, profile: "global".into(), status: Accepted.as_str().into(),
            revision: revision.to_sqlx(), created_at: version.to_sqlx(), summary: None, changed: true,
        };
        schedule.deliveries.insert(8, Backoff::failed(last, version, now));
        assert!(due(vec![pending(version)], &mut schedule, now).is_empty());
        assert_eq!(due(vec![pending(now)], &mut schedule, now).len(), 1);
        assert!(schedule.deliveries.is_empty());
        let first = Backoff::failed(last, now, now);
        assert_eq!(first.delay, SignedDuration::from_secs(60));
        schedule.deliveries.insert(8, first);
        let ready = due(vec![pending(now)], &mut schedule, now + first.delay);
        assert_eq!(ready.len(), 1);
        schedule.deliveries.remove(&8);
        assert_eq!(due(vec![pending(now)], &mut schedule, now + first.delay).len(), 1);
    }

    #[test]
    fn tracking_schedule_backs_off_until_transfer_or_mls_deadline() {
        let now = Timestamp::now();
        let ago = |seconds| now - SignedDuration::from_secs(seconds);
        let candidate = |id, status: DeliveryStatus, age| Candidate {
            id, profile: format!("profile{}", id % 2), status: status.as_str().into(),
            channel_id: 1, revision: now.to_sqlx(), created_at: ago(age).to_sqlx(), summary: None, changed: false,
        };
        let mut candidates: Vec<_> = (1..=15).map(|id| candidate(id, Accepted, 100 + id)).collect();
        candidates.extend([candidate(16, Submitted, 10), candidate(17, Submitted, 100),
            candidate(18, Submitted, 9), candidate(19, Submitted, 100)]);
        let mut schedule = Schedule::default();
        schedule.deliveries.insert(19, Backoff::failed(None, now, ago(59)));
        let ready = due(candidates, &mut schedule, now);
        assert_eq!(ready.iter().map(|(_, id, _)| *id).collect::<Vec<_>>(),
            [17, 16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6]);
        assert_ne!(ready[0].0, ready[1].0);
        assert_eq!(schedule.deliveries[&19].failed_at, ago(59));
        assert_eq!(due(vec![candidate(19, Submitted, 100)], &mut schedule, now + SignedDuration::from_secs(2)).len(), 1);
        for status in [Submitted, Accepted, Tested, Rejected] {
            let item = candidate(1, status, 7 * 86400);
            assert_eq!(item.priority(now, None).unwrap().is_some(), status == Submitted);
        }
        let mut late = candidate(20, Accepted, 90 * 86400);
        late.changed = true;
        assert!(late.priority(now, None).unwrap().is_some());
        schedule.deliveries.insert(20, Backoff::failed(None, now, ago(59)));
        assert!(due(vec![late], &mut schedule, now).is_empty());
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

//! Background sender. Saving a row bound to the shop marks it in the same
//! transaction and notifies on commit; this task wakes on that notice (or a
//! Synchronize, or server start) and sends what is marked. Saves never wait
//! for the shop.
//!
//! When the shop is unreachable the sender retries after 1, 5 and 30 minutes,
//! then waits for the next save or Synchronize. Nothing else runs on a timer.

use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use common::proto::kompress::eshop as api;
use sqlx::postgres::{PgListener, PgPoolOptions};
use tokio::{
    sync::{broadcast, mpsc},
    time::{Instant, sleep, sleep_until},
};

use super::{storage, sync};
use crate::{db::DatabaseContext, search::IndexCommand};

const RETRY_AFTER: [Duration; 3] = [
    Duration::from_secs(60),
    Duration::from_secs(5 * 60),
    Duration::from_secs(30 * 60),
];
const CHANNEL: &str = "eshop_outbox";

pub struct SyncWorker {
    wake: mpsc::UnboundedSender<i64>,
    events: broadcast::Sender<api::SyncStatus>,
    /// Next retry per profile schema, shown on the Eshop page.
    retries: Mutex<HashMap<i64, jiff::Timestamp>>,
}

impl SyncWorker {
    pub fn start(db: DatabaseContext, indexer: mpsc::Sender<IndexCommand>) -> Arc<Self> {
        let (wake, wake_rx) = mpsc::unbounded_channel();
        let (events, _) = broadcast::channel(64);
        let worker = Arc::new(Self {
            wake,
            events,
            retries: Mutex::default(),
        });
        tokio::spawn(listen(db.clone(), Arc::clone(&worker)));
        tokio::spawn(run(db, indexer, Arc::clone(&worker), wake_rx));
        worker
    }

    /// Send what profile `schema` has marked, now, starting a fresh retry series.
    pub fn wake(&self, schema: i64) {
        let _ = self.wake.send(schema);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<api::SyncStatus> {
        self.events.subscribe()
    }

    pub fn next_retry(&self, schema: i64) -> Option<jiff::Timestamp> {
        self.retries.lock().ok()?.get(&schema).copied()
    }

    fn set_retry(&self, schema: i64, at: Option<jiff::Timestamp>) {
        if let Ok(mut retries) = self.retries.lock() {
            match at {
                Some(at) => {
                    retries.insert(schema, at);
                }
                None => {
                    retries.remove(&schema);
                }
            }
        }
    }

    fn emit(&self, status: api::SyncStatus) {
        // No subscriber is fine: nobody has the app open.
        let _ = self.events.send(status);
    }
}

/// Profiles with marked rows.
async fn sweep(db: &DatabaseContext) -> Result<Vec<i64>, sqlx::Error> {
    sqlx::query_scalar("SELECT DISTINCT schema_id FROM eshop_outbox WHERE state = 'pending'")
        .fetch_all(db.pool())
        .await
}

/// Forward commit notices to the sender. A dropped connection is reopened, and
/// everything is swept once so notices sent meanwhile are not lost.
async fn listen(db: DatabaseContext, worker: Arc<SyncWorker>) {
    // LISTEN holds a connection for its lifetime, so it stays out of the application pool.
    let connections = PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy_with((*db.connect_options()).clone());
    loop {
        let result = async {
            let mut listener = PgListener::connect_with(&connections).await?;
            listener.listen(CHANNEL).await?;
            for schema in sweep(&db).await? {
                worker.wake(schema);
            }
            loop {
                let notice = listener.recv().await?;
                if let Ok(schema) = notice.payload().parse::<i64>() {
                    worker.wake(schema);
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), sqlx::Error>(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(%error, "Eshop sender lost its database notices; reconnecting");
            sleep(Duration::from_secs(5)).await;
        }
    }
}

async fn run(
    db: DatabaseContext,
    indexer: mpsc::Sender<IndexCommand>,
    worker: Arc<SyncWorker>,
    mut wake_rx: mpsc::UnboundedReceiver<i64>,
) {
    // Failed attempts and when to try again, per profile schema.
    let mut due: HashMap<i64, (usize, Instant)> = HashMap::new();
    loop {
        let next = due.values().map(|(_, at)| *at).min();
        let mut ready = BTreeSet::new();
        tokio::select! {
            woken = wake_rx.recv() => {
                let Some(schema) = woken else { return };
                ready.insert(schema);
                // Notices that arrived meanwhile are served by the same pass.
                while let Ok(schema) = wake_rx.try_recv() { ready.insert(schema); }
                for schema in &ready { due.remove(schema); }
            },
            () = async { sleep_until(next.unwrap_or_else(Instant::now)).await }, if next.is_some() => {
                let now = Instant::now();
                ready.extend(due.iter().filter(|(_, (_, at))| *at <= now).map(|(schema, _)| *schema));
            },
        }
        for schema in ready {
            // The exchange owns an advisory lock until the shop replies.
            let _step = db.setup_pause.step().await;
            let attempts = due.remove(&schema).map_or(0, |(attempts, _)| attempts);
            match attempt(&db, &indexer, schema).await {
                Ok(Some(status)) => {
                    worker.set_retry(schema, None);
                    worker.emit(status);
                }
                Ok(None) => {
                    worker.set_retry(schema, None);
                    // A retry series that found nothing left still clears the "retrying" notice.
                    if attempts > 0 {
                        if let Ok(profile) = crate::catalog::repo::profiles::name_by_id(
                            db.pool(),
                            schema,
                        )
                        .await
                        .and_then(crate::catalog::repo::required)
                        {
                            worker.emit(api::SyncStatus {
                                profile_name: profile,
                                state: api::SyncState::Sent as i32,
                                ..Default::default()
                            });
                        }
                    }
                }
                Err((profile, error)) if sync::passes(&error) => {
                    let pending = pending(&db, schema).await;
                    if let Some(pause) = RETRY_AFTER.get(attempts) {
                        due.insert(schema, (attempts + 1, Instant::now() + *pause));
                        let at = jiff::Timestamp::now()
                            + jiff::SignedDuration::try_from(*pause).unwrap_or_default();
                        worker.set_retry(schema, Some(at));
                        worker.emit(api::SyncStatus {
                            profile_name: profile,
                            state: api::SyncState::Retrying as i32,
                            pending,
                            next_retry_at: at.to_string(),
                            message: error.message().to_string(),
                            ..Default::default()
                        });
                    } else {
                        worker.set_retry(schema, None);
                        worker.emit(api::SyncStatus {
                            profile_name: profile,
                            state: api::SyncState::Waiting as i32,
                            pending,
                            message: error.message().to_string(),
                            ..Default::default()
                        });
                    }
                }
                Err((profile, error)) => {
                    tracing::error!(schema, %error, "Eshop sending failed");
                    worker.set_retry(schema, None);
                    worker.emit(api::SyncStatus {
                        profile_name: profile,
                        state: api::SyncState::Waiting as i32,
                        pending: pending(&db, schema).await,
                        message: error.message().to_string(),
                        ..Default::default()
                    });
                }
            }
        }
    }
}

async fn pending(db: &DatabaseContext, schema: i64) -> i32 {
    sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM eshop_outbox WHERE schema_id = $1 AND state = 'pending'",
    )
    .bind(schema)
    .fetch_one(db.pool())
    .await
    .unwrap_or(0) as i32
}

/// One sending pass for a profile. `None` when there was nothing to report.
async fn attempt(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    schema: i64,
) -> Result<Option<api::SyncStatus>, (String, tonic::Status)> {
    let profile: Option<String> = crate::catalog::repo::profiles::name_by_id(db.pool(), schema)
        .await
        .map_err(|e| (String::new(), crate::error::internal(e)))?;
    let Some(profile) = profile else {
        return Ok(None);
    };
    let failed = |error: tonic::Status| (profile.clone(), error);
    let connected: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM shops WHERE schema_id = $1)")
            .bind(schema)
            .fetch_one(db.pool())
            .await
            .map_err(|e| failed(crate::error::internal(e)))?;
    if !connected {
        return Ok(None);
    }
    let connection = storage::connection(db, &profile).await.map_err(failed)?;
    let _lock = sync::lock(db, schema).await.map_err(failed)?;
    let report = sync::flush(db, &profile, indexer, &connection)
        .await
        .map_err(failed)?;
    let pending = pending(db, schema).await;
    if report.sent == 0 && report.attention == 0 {
        return Ok(None);
    }
    let state = if report.attention > 0 {
        api::SyncState::Attention
    } else {
        api::SyncState::Sent
    };
    Ok(Some(api::SyncStatus {
        profile_name: profile,
        state: state as i32,
        pending,
        sent: report.sent,
        attention: report.attention,
        ..Default::default()
    }))
}

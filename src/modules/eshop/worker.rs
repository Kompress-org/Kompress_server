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
use tokio::{
    sync::{broadcast, mpsc},
    time::{Instant, sleep, sleep_until},
};
use tokio_util::sync::CancellationToken;

use super::{storage, sync};
use crate::{
    db::{
        DatabaseContext,
        notices::{self, Notices},
    },
    search::IndexCommand,
};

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
    /// Runs until `shutdown`, which may also end a pass halfway. A request is
    /// saved before it is sent, so the next start sends it again unchanged.
    pub fn start(
        db: DatabaseContext,
        indexer: mpsc::Sender<IndexCommand>,
        shutdown: &CancellationToken,
    ) -> Arc<Self> {
        let (wake, wake_rx) = mpsc::unbounded_channel();
        let (events, _) = broadcast::channel(64);
        let worker = Arc::new(Self {
            wake,
            events,
            retries: Mutex::default(),
        });
        let listening = listen(db.clone(), Arc::clone(&worker));
        tokio::spawn(shutdown.clone().run_until_cancelled_owned(listening));
        let sending = run(db, indexer, Arc::clone(&worker), wake_rx);
        tokio::spawn(shutdown.clone().run_until_cancelled_owned(sending));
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

/// Profiles with marked rows. Tries until the database answers.
async fn sweep(db: &DatabaseContext) -> Vec<i64> {
    loop {
        let schemas =
            sqlx::query_scalar("SELECT DISTINCT schema_id FROM eshop_outbox WHERE state = 'pending'")
                .fetch_all(db.pool())
                .await;
        match schemas {
            Ok(schemas) => return schemas,
            Err(error) => tracing::warn!(%error, "Cannot read what waits for the shop; trying again"),
        }
        sleep(notices::PAUSE).await;
    }
}

/// Forward commit notices to the sender. A dropped connection is reopened, and
/// everything is swept once so notices sent meanwhile are not lost.
async fn listen(db: DatabaseContext, worker: Arc<SyncWorker>) {
    let mut notices = Notices::new(db.pool(), &[CHANNEL]);
    loop {
        notices.reconnect().await;
        for schema in sweep(&db).await {
            worker.wake(schema);
        }
        while let Some(notice) = notices.next().await {
            if let Ok(schema) = notice.payload().parse::<i64>() {
                worker.wake(schema);
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::runtime::configuration::set_configuration;
    use crate::db::notices::break_listeners;
    use crate::modules::eshop::grpc::EshopService;
    use common::proto::kompress::eshop::eshop_server::Eshop;
    use common::proto::kompress::table_definition::{
        ModuleScope, SetModuleConfigurationRequest, module_scope,
    };
    use sqlx::PgPool;
    use tokio::time::timeout;
    use tokio_stream::StreamExt;

    const SOON: Duration = Duration::from_secs(10);

    /// A marked row, without the notice that `sync::mark` sends with it.
    async fn mark_silently(pool: &PgPool, profile: &str) -> i64 {
        let schema: i64 = sqlx::query_scalar("INSERT INTO schemas (name) VALUES ($1) RETURNING id")
            .bind(profile)
            .fetch_one(pool)
            .await
            .unwrap();
        let table: i64 = sqlx::query_scalar(
            "INSERT INTO table_definitions (schema_id, table_name, columns, indexes)
             VALUES ($1, 'products', '[]', '[]') RETURNING id",
        )
        .bind(schema)
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO eshop_outbox (schema_id, table_id, row_id, resource) VALUES ($1, $2, 1, 'products')")
            .bind(schema)
            .bind(table)
            .execute(pool)
            .await
            .unwrap();
        schema
    }

    #[sqlx::test(migrations = false)]
    async fn a_row_saved_while_disconnected_is_sent_after_the_reconnect(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        let first = mark_silently(&pool, "first_shop").await;
        let (wake, mut woken) = mpsc::unbounded_channel();
        let worker = Arc::new(SyncWorker {
            wake,
            events: broadcast::channel(1).0,
            retries: Mutex::default(),
        });
        let listening = tokio::spawn(listen(DatabaseContext::uncached(pool.clone()), worker));
        assert_eq!(timeout(SOON, woken.recv()).await.unwrap(), Some(first));

        let second = mark_silently(&pool, "second_shop").await;
        assert!(timeout(Duration::from_millis(300), woken.recv()).await.is_err());
        break_listeners(&pool).await;
        let mut swept = BTreeSet::new();
        while swept.len() < 2 {
            swept.insert(timeout(SOON, woken.recv()).await.unwrap().unwrap());
        }
        assert_eq!(swept, BTreeSet::from([first, second]));

        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(CHANNEL)
            .bind(first.to_string())
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(timeout(SOON, woken.recv()).await.unwrap(), Some(first));
        listening.abort();
    }

    /// The server waits for the search indexer, which ends only when nobody
    /// can send it anything any more.
    #[sqlx::test(migrations = false)]
    async fn the_sender_lets_go_of_the_indexer_when_the_server_stops(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        let shutdown = CancellationToken::new();
        let (indexer, mut commands) = mpsc::channel(1);
        let _worker = SyncWorker::start(DatabaseContext::uncached(pool), indexer, &shutdown);
        assert!(timeout(Duration::from_millis(300), commands.recv()).await.is_err());
        shutdown.cancel();
        assert!(timeout(SOON, commands.recv()).await.unwrap().is_none());
    }

    #[sqlx::test(migrations = false)]
    async fn an_open_status_stream_ends_when_the_server_stops(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        sqlx::query("INSERT INTO schemas (name) VALUES ('shop')").execute(&pool).await.unwrap();
        let actor: uuid::Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool)
            .await
            .unwrap();
        let db = DatabaseContext::uncached(pool);
        let scope = ModuleScope {
            target: Some(module_scope::Target::ProfileName("shop".into())),
        };
        let configuration = SetModuleConfigurationRequest {
            scope: Some(scope),
            enabled_modules: vec![crate::modules::eshop::ID.into()],
            ..Default::default()
        };
        set_configuration(&db, configuration).await.unwrap();
        let shutdown = CancellationToken::new();
        let (indexer, _commands) = mpsc::channel(1);
        let service = EshopService {
            db_pool: db.clone(),
            indexer_tx: indexer.clone(),
            worker: SyncWorker::start(db, indexer, &shutdown),
            shutdown: shutdown.clone(),
        };
        let mut request = tonic::Request::new(api::WorkspaceRequest {
            profile_name: "shop".into(),
        });
        request.extensions_mut().insert(crate::auth::jwt::Claims {
            sub: actor,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        let mut statuses = service.watch_sync(request).await.unwrap().into_inner();
        assert!(timeout(Duration::from_millis(300), statuses.next()).await.is_err());
        shutdown.cancel();
        assert!(timeout(SOON, statuses.next()).await.unwrap().is_none());
    }
}

use crate::db::DatabaseContext;
use crate::tables_data::operations::get_table_data::TableReadPlan;
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{OnceCell, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use tonic::Status;

const READ_PLAN_CAPACITY: usize = 256;

struct Entry<T> {
    cell: Arc<OnceCell<Arc<T>>>,
    used_at: Instant,
}

struct PlanCache<T> {
    entries: Mutex<HashMap<i64, Entry<T>>>,
    capacity: usize,
}

impl<T> PlanCache<T> {
    fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            capacity,
        }
    }

    async fn get_or_try_init<F, Fut>(&self, id: i64, build: F) -> Result<Arc<T>, Status>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, Status>>,
    {
        let cell = {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(entry) = entries.get_mut(&id) {
                entry.used_at = Instant::now();
                tracing::trace!(
                    table_id = id,
                    ready = entry.cell.initialized(),
                    "Read plan cache hit"
                );
                entry.cell.clone()
            } else {
                if entries.len() >= self.capacity {
                    let oldest = entries
                        .iter()
                        .filter(|(_, entry)| Arc::strong_count(&entry.cell) == 1)
                        .min_by_key(|(_, entry)| entry.used_at)
                        .map(|(id, _)| *id);
                    if let Some(oldest) = oldest {
                        entries.remove(&oldest);
                    }
                }
                let cell = Arc::new(OnceCell::new());
                // If every slot is in use, serve this read without retaining its plan.
                if entries.len() < self.capacity {
                    entries.insert(
                        id,
                        Entry {
                            cell: cell.clone(),
                            used_at: Instant::now(),
                        },
                    );
                }
                tracing::trace!(table_id = id, "Read plan cache miss");
                cell
            }
        };
        let result = cell
            .get_or_try_init(|| async {
                let started = Instant::now();
                let plan = build().await?;
                tracing::debug!(
                    table_id = id,
                    elapsed_us = started.elapsed().as_micros() as u64,
                    "Built table read plan"
                );
                Ok::<_, Status>(Arc::new(plan))
            })
            .await
            .cloned();
        if result.is_err() {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if entries
                .get(&id)
                .is_some_and(|entry| Arc::ptr_eq(&entry.cell, &cell))
            {
                entries.remove(&id);
            }
        }
        result
    }

    fn clear(&self) {
        self.entries
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
    }
}

pub(crate) struct DatabaseReadPlans {
    /// A setup of many tables has this alone for all of its work. Whoever else
    /// changes tables, or waits for the module selection with the gate in hand,
    /// shares it and takes it before the gate. So they wait for a setup without
    /// stopping the readers, and never hold what the setup needs at its end.
    setups: Arc<RwLock<()>>,
    gate: Arc<RwLock<()>>,
    plans: PlanCache<TableReadPlan>,
    enabled: AtomicBool,
}

impl DatabaseReadPlans {
    pub(crate) fn new(enabled: bool) -> Self {
        Self {
            setups: Arc::new(RwLock::new(())),
            gate: Arc::new(RwLock::new(())),
            plans: PlanCache::new(READ_PLAN_CAPACITY),
            enabled: AtomicBool::new(enabled),
        }
    }
}

pub(crate) struct ReadPlans {
    cache: Arc<DatabaseReadPlans>,
    _guard: OwnedRwLockReadGuard<()>,
    _setups: Option<OwnedRwLockReadGuard<()>>,
}

pub(crate) async fn read(database: &DatabaseContext) -> ReadPlans {
    let cache = database.read_plans.clone();
    let guard = cache.gate.clone().read_owned().await;
    ReadPlans {
        cache,
        _guard: guard,
        _setups: None,
    }
}

/// [`read`] for work that also saves rows, or runs in the same transaction as a
/// save. That one waits for the module selection, so it lets a setup finish first.
pub(crate) async fn read_before_save(database: &DatabaseContext) -> ReadPlans {
    let setups = database.read_plans.setups.clone().read_owned().await;
    ReadPlans {
        _setups: Some(setups),
        ..read(database).await
    }
}

impl ReadPlans {
    pub(crate) async fn load<F, Fut>(&self, id: i64, build: F) -> Result<Arc<TableReadPlan>, Status>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<TableReadPlan, Status>>,
    {
        if self.cache.enabled.load(Ordering::Acquire) {
            self.cache.plans.get_or_try_init(id, build).await
        } else {
            build().await.map(Arc::new)
        }
    }
}

pub(crate) struct SchemaChange {
    cache: Arc<DatabaseReadPlans>,
    _guard: OwnedRwLockWriteGuard<()>,
    _setups: OwnedRwLockReadGuard<()>,
    uncertain_commit: bool,
}

/// Acquire before beginning the SQL transaction, never while holding a database
/// connection or a row-read guard. The gate covers resolution, plan construction
/// and row queries, so an old in-flight builder cannot republish after a change.
/// It waits for a running [`Setup`] before it stops the readers.
pub(crate) async fn begin_schema_change(database: &DatabaseContext) -> SchemaChange {
    let cache = database.read_plans.clone();
    let setups = cache.setups.clone().read_owned().await;
    let guard = cache.gate.clone().write_owned().await;
    SchemaChange {
        cache,
        _guard: guard,
        _setups: setups,
        uncertain_commit: false,
    }
}

/// The end of a setup keeps new readers out for so long and waits for the running
/// ones. A reader can itself wait for a connection and then for a table the setup
/// has changed, see `db::CONNECTION_WAIT` and `db::LOCK_WAIT`, so it fits in.
const READERS_ROUND: Duration = Duration::from_secs(15);
/// Then everybody reads freely before the next round.
const READERS_PAUSE: Duration = Duration::from_secs(15);

/// Work that creates many tables and can take minutes. Rows stay readable until
/// [`Setup::finish`]. Acquire before anything of the database, like
/// [`begin_schema_change`].
pub(crate) struct Setup {
    cache: Arc<DatabaseReadPlans>,
    alone: OwnedRwLockWriteGuard<()>,
    running: Running,
}

pub(crate) async fn begin_setup(database: &DatabaseContext) -> Setup {
    let cache = database.read_plans.clone();
    let alone = cache.setups.clone().write_owned().await;
    Setup { cache, alone, running: Running { pool: database.pool().clone(), transaction: None } }
}

impl Setup {
    pub(crate) async fn transaction(&mut self) -> Result<Transaction<'static, Postgres>, Status> {
        let mut tx = crate::tables_data::write_transaction::begin(&self.running.pool).await?;
        let id = sqlx::query_scalar("SELECT pg_current_xact_id()::xid::text")
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::error::database)?;
        self.running.transaction = Some(id);
        Ok(tx)
    }

    /// Stops the readers for the commit. One of them can go on for minutes. The work
    /// is not lost for that, and nobody else stands longer than a round.
    pub(crate) async fn finish(mut self) -> Result<SchemaChange, Status> {
        let began = tokio::time::Instant::now();
        let guard = loop {
            match tokio::time::timeout(READERS_ROUND, self.cache.gate.clone().write_owned()).await {
                Ok(guard) => break guard,
                Err(_) if began.elapsed() >= crate::db::SETUP_WAIT => {
                    return Err(crate::error::change_running("a setup waited too long for readers"));
                }
                Err(_) => tokio::time::sleep(READERS_PAUSE).await,
            }
        };
        // From here on the commit finishes, whatever happens to the request.
        self.running.transaction = None;
        Ok(SchemaChange {
            cache: self.cache,
            _guard: guard,
            _setups: self.alone.downgrade(),
            uncertain_commit: false,
        })
    }
}

/// The transaction of a setup. When the request ends before it, because the person
/// closed the application, PostgreSQL does not notice. The statement would go on, or
/// wait for a lock until `db::SETUP_WAIT`, and nobody could save meanwhile.
struct Running {
    pool: PgPool,
    transaction: Option<String>,
}

impl Drop for Running {
    fn drop(&mut self) {
        let Some(transaction) = self.transaction.take() else { return };
        let pool = self.pool.clone();
        tokio::spawn(async move {
            // After an ordinary refusal the rollback is done by now and nothing is found.
            tokio::time::sleep(Duration::from_secs(1)).await;
            let cancelled = sqlx::query("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE backend_xid::text = $1")
                .bind(transaction)
                .execute(&pool)
                .await;
            if let Err(error) = cancelled {
                tracing::warn!(%error, "Could not cancel an abandoned setup of tables");
            }
        });
    }
}

impl SchemaChange {
    pub(crate) async fn commit(
        self,
        tx: Transaction<'static, Postgres>,
    ) -> Result<(), sqlx::Error> {
        self.finish_commit(tx.commit()).await
    }

    async fn finish_commit<F>(mut self, commit: F) -> Result<(), sqlx::Error>
    where
        F: Future<Output = Result<(), sqlx::Error>> + Send + 'static,
    {
        // Keep the gate until COMMIT finishes even if the request is cancelled.
        tokio::spawn(async move {
            self.uncertain_commit = true;
            self.cache.plans.clear();
            tracing::debug!("Invalidated table read plans for schema commit");
            let result = commit.await;
            self.uncertain_commit = result.is_err();
            drop(self);
            result
        })
        .await
        .map_err(|error| sqlx::Error::Protocol(format!("Schema commit task failed: {error}")))?
    }
}

impl Drop for SchemaChange {
    fn drop(&mut self) {
        if self.uncertain_commit {
            // A lost acknowledgement can leave the commit outcome unknown.
            // Serve uncached reads until restart rather than retaining a plan
            // built while that database transaction might still be finishing.
            self.cache.enabled.store(false, Ordering::Release);
            tracing::warn!("Disabled table read plan cache after an uncertain schema commit");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;

    #[tokio::test]
    async fn read_plan_cache_shares_concurrent_builds_and_warm_reads() {
        let cache = PlanCache::new(2);
        let builds = AtomicUsize::new(0);
        let build = || async {
            builds.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Ok(42)
        };
        let (first, second) = tokio::join!(
            cache.get_or_try_init(1, build),
            cache.get_or_try_init(1, build),
        );
        let first = first.unwrap();
        assert!(Arc::ptr_eq(&first, &second.unwrap()));
        assert!(Arc::ptr_eq(
            &first,
            &cache.get_or_try_init(1, build).await.unwrap()
        ));
        assert_eq!(builds.load(Ordering::SeqCst), 1);
        cache.clear();
        assert!(!Arc::ptr_eq(
            &first,
            &cache.get_or_try_init(1, build).await.unwrap()
        ));
        assert_eq!(builds.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn read_plan_cache_retries_failed_and_cancelled_builds() {
        let cache = PlanCache::<i32>::new(2);
        assert!(
            cache
                .get_or_try_init(1, || async { Err(Status::unavailable("offline")) })
                .await
                .is_err()
        );
        assert!(cache.entries.lock().unwrap().is_empty());
        {
            let pending = cache.get_or_try_init(1, || std::future::pending());
            tokio::pin!(pending);
            assert!(matches!(futures::poll!(&mut pending), Poll::Pending));
        }
        assert_eq!(
            *cache.get_or_try_init(1, || async { Ok(7) }).await.unwrap(),
            7
        );
    }

    #[tokio::test]
    async fn read_plan_cache_evicts_idle_entries_and_bounds_inflight_retention() {
        let cache = PlanCache::new(1);
        let first = cache.get_or_try_init(1, || async { Ok(1) }).await.unwrap();
        cache.get_or_try_init(2, || async { Ok(2) }).await.unwrap();
        let replacement = cache.get_or_try_init(1, || async { Ok(3) }).await.unwrap();
        assert!(!Arc::ptr_eq(&first, &replacement));
        assert_eq!(cache.entries.lock().unwrap().len(), 1);
        cache.clear();
        let pending = cache.get_or_try_init(1, || std::future::pending());
        tokio::pin!(pending);
        assert!(matches!(futures::poll!(&mut pending), Poll::Pending));
        assert_eq!(
            *cache.get_or_try_init(2, || async { Ok(2) }).await.unwrap(),
            2
        );
        assert_eq!(cache.entries.lock().unwrap().len(), 1);
        assert!(cache.entries.lock().unwrap().contains_key(&1));
    }

    #[tokio::test]
    async fn read_plan_cache_is_owned_by_the_context_and_shared_by_clones() {
        let pool = sqlx::PgPool::connect_lazy("postgres://localhost/read_plan_cache_test").unwrap();
        let first = DatabaseContext::new(pool.clone());
        let cloned = first.clone();
        let second = DatabaseContext::new(pool);
        assert!(Arc::ptr_eq(&first.read_plans, &cloned.read_plans));
        assert!(!Arc::ptr_eq(&first.read_plans, &second.read_plans));
        let weak = Arc::downgrade(&first.read_plans);
        drop(first);
        assert!(weak.upgrade().is_some());
        drop(cloned);
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn read_plan_cache_schema_gate_excludes_reads_until_writer_finishes() {
        let pool = DatabaseContext::new(
            sqlx::PgPool::connect_lazy("postgres://localhost/read_plan_cache_test").unwrap(),
        );
        let writer_context = pool.clone();
        let cache = pool.read_plans.clone();
        let reader = read(&pool).await;
        let writer = begin_schema_change(&writer_context);
        tokio::pin!(writer);
        assert!(matches!(futures::poll!(&mut writer), Poll::Pending));
        drop(reader);
        let writer = writer.await;
        assert!(cache.gate.try_read().is_err());
        drop(writer);
        assert!(cache.gate.try_read().is_ok());
    }

    #[tokio::test]
    async fn read_plan_cache_readers_pass_a_setup_and_whoever_waits_for_it() {
        let pool = DatabaseContext::new(
            sqlx::PgPool::connect_lazy("postgres://localhost/read_plan_cache_test").unwrap(),
        );
        let setup = begin_setup(&pool).await;
        let mut change = Box::pin(begin_schema_change(&pool));
        let mut save = Box::pin(read_before_save(&pool));
        let mut second = Box::pin(begin_setup(&pool));
        assert!(matches!(futures::poll!(&mut change), Poll::Pending));
        assert!(matches!(futures::poll!(&mut save), Poll::Pending));
        assert!(matches!(futures::poll!(&mut second), Poll::Pending));
        let mut reader = Box::pin(read(&pool));
        assert!(matches!(futures::poll!(&mut reader), Poll::Ready(_)));
        drop(reader);

        let commit = setup.finish().await.unwrap();
        assert!(pool.read_plans.gate.try_read().is_err());
        drop(commit);
        drop(change.await);
        drop(save.await);
        drop(second.await);
        assert!(pool.read_plans.gate.try_write().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn read_plan_cache_a_setup_gives_up_when_a_reader_never_ends() {
        let pool = DatabaseContext::new(
            sqlx::PgPool::connect_lazy("postgres://localhost/read_plan_cache_test").unwrap(),
        );
        let _reader = read(&pool).await;
        let began = tokio::time::Instant::now();
        let refused = begin_setup(&pool).await.finish().await.err().unwrap();
        assert_eq!(refused.code(), tonic::Code::DeadlineExceeded);
        assert!(began.elapsed() >= crate::db::SETUP_WAIT);
        assert!(pool.read_plans.setups.try_write().is_ok());
    }

    /// One person reads for four minutes. The setup keeps its work and the others can read.
    #[tokio::test(start_paused = true)]
    async fn read_plan_cache_the_end_of_a_setup_lets_readers_pass_between_its_rounds() {
        use tokio::time::{Instant, sleep};
        let pool = DatabaseContext::new(
            sqlx::PgPool::connect_lazy("postgres://localhost/read_plan_cache_test").unwrap(),
        );
        let long = read(&pool).await;
        let setup = begin_setup(&pool).await;
        let began = Instant::now();
        let others = async {
            // In the middle of a round a page waits for its end, not for the long reader.
            sleep(READERS_ROUND / 2).await;
            let asked = Instant::now();
            drop(read(&pool).await);
            assert!(asked.elapsed() <= READERS_ROUND, "{:?}", asked.elapsed());
            // The next requests of the same page do not wait at all.
            let asked = Instant::now();
            drop(read(&pool).await);
            sleep(READERS_PAUSE / 2).await;
            drop(read(&pool).await);
            assert!(asked.elapsed() <= READERS_PAUSE, "{:?}", asked.elapsed());
            sleep(Duration::from_secs(240)).await;
            drop(long);
        };
        let (change, ()) = tokio::join!(setup.finish(), others);
        assert!(change.is_ok());
        assert!(began.elapsed() >= Duration::from_secs(240) && began.elapsed() < Duration::from_secs(300));
    }

    #[tokio::test]
    async fn uncached_database_context_does_not_enable_plan_retention() {
        let pool = sqlx::PgPool::connect_lazy("postgres://localhost/read_plan_cache_test").unwrap();
        let context = DatabaseContext::uncached(pool);
        assert!(!context.read_plans.enabled.load(Ordering::Acquire));
        assert!(Arc::ptr_eq(
            &context.read_plans,
            &context.clone().read_plans
        ));
        let reader = read(&context).await;
        assert!(!reader.cache.enabled.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn read_plan_cache_cancelled_request_keeps_commit_gate_until_completion() {
        let pool = DatabaseContext::new(
            sqlx::PgPool::connect_lazy("postgres://localhost/read_plan_cache_test").unwrap(),
        );
        let cache = pool.read_plans.clone();
        let change = begin_schema_change(&pool).await;
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        {
            let commit = change.finish_commit(async move {
                started_tx.send(()).unwrap();
                finish_rx.await.unwrap();
                Ok(())
            });
            tokio::pin!(commit);
            assert!(matches!(futures::poll!(&mut commit), Poll::Pending));
        }
        started_rx.await.unwrap();
        assert!(cache.gate.try_read().is_err());
        finish_tx.send(()).unwrap();
        let _reader = tokio::time::timeout(std::time::Duration::from_secs(1), read(&pool))
            .await
            .unwrap();
        assert!(cache.enabled.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn read_plan_cache_commit_failure_disables_retention_but_rollback_does_not() {
        let pool = DatabaseContext::new(
            sqlx::PgPool::connect_lazy("postgres://localhost/read_plan_cache_test").unwrap(),
        );
        let cache = pool.read_plans.clone();
        drop(begin_schema_change(&pool).await);
        assert!(cache.enabled.load(Ordering::Acquire));
        let change = begin_schema_change(&pool).await;
        assert!(
            change
                .finish_commit(async { Err(sqlx::Error::Protocol("lost acknowledgement".into())) })
                .await
                .is_err()
        );
        assert!(!cache.enabled.load(Ordering::Acquire));
        assert!(cache.gate.try_read().is_ok());
    }
}

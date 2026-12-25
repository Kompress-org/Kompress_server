use crate::catalog::shared::link_paths::LabelPlan;
use crate::db::DatabaseContext;
use crate::tables_data::navigation_index::NavigationSource;
use crate::tables_data::operations::get_table_data::TableReadPlan;
use crate::tables_data::record_status::RecordStatusPlan;
use sqlx::{Postgres, Transaction};
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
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
    gate: Arc<RwLock<()>>,
    plans: PlanCache<TableReadPlan>,
    labels: PlanCache<LabelPlan>,
    navigation: PlanCache<NavigationSource>,
    record_status: PlanCache<RecordStatusPlan>,
    enabled: AtomicBool,
}

impl DatabaseReadPlans {
    pub(crate) fn new(enabled: bool) -> Self {
        Self {
            gate: Arc::new(RwLock::new(())),
            plans: PlanCache::new(READ_PLAN_CAPACITY),
            labels: PlanCache::new(READ_PLAN_CAPACITY),
            navigation: PlanCache::new(READ_PLAN_CAPACITY),
            record_status: PlanCache::new(READ_PLAN_CAPACITY),
            enabled: AtomicBool::new(enabled),
        }
    }
}

pub(crate) struct ReadPlans {
    cache: Arc<DatabaseReadPlans>,
    _guard: OwnedRwLockReadGuard<()>,
}

pub(crate) async fn read(database: &DatabaseContext) -> ReadPlans {
    let cache = database.read_plans.clone();
    let guard = cache.gate.clone().read_owned().await;
    ReadPlans {
        cache,
        _guard: guard,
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

    pub(crate) async fn load_label_plan<F, Fut>(
        &self,
        id: i64,
        build: F,
    ) -> Result<Arc<LabelPlan>, Status>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<LabelPlan, Status>>,
    {
        if self.cache.enabled.load(Ordering::Acquire) {
            self.cache.labels.get_or_try_init(id, build).await
        } else {
            build().await.map(Arc::new)
        }
    }

    pub(crate) async fn load_navigation<F, Fut>(
        &self,
        id: i64,
        build: F,
    ) -> Result<Arc<NavigationSource>, Status>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<NavigationSource, Status>>,
    {
        if self.cache.enabled.load(Ordering::Acquire) {
            self.cache.navigation.get_or_try_init(id, build).await
        } else {
            build().await.map(Arc::new)
        }
    }

    pub(crate) async fn load_record_status<F, Fut>(
        &self,
        id: i64,
        build: F,
    ) -> Result<Arc<RecordStatusPlan>, Status>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<RecordStatusPlan, Status>>,
    {
        if self.cache.enabled.load(Ordering::Acquire) {
            self.cache.record_status.get_or_try_init(id, build).await
        } else {
            build().await.map(Arc::new)
        }
    }
}

pub(crate) struct SchemaChange {
    cache: Arc<DatabaseReadPlans>,
    _guard: OwnedRwLockWriteGuard<()>,
    uncertain_commit: bool,
}

/// Acquire before beginning the SQL transaction, never while holding a database
/// connection or a row-read guard. The gate covers resolution, plan construction
/// and row queries, so an old in-flight builder cannot republish after a change.
pub(crate) async fn begin_schema_change(database: &DatabaseContext) -> SchemaChange {
    let cache = database.read_plans.clone();
    let guard = cache.gate.clone().write_owned().await;
    SchemaChange {
        cache,
        _guard: guard,
        uncertain_commit: false,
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
            self.cache.labels.clear();
            self.cache.navigation.clear();
            self.cache.record_status.clear();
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

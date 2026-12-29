use crate::catalog::shared::read_plan_cache::DatabaseReadPlans;
use futures::{future::BoxFuture, stream::BoxStream};
use sqlx::postgres::{PgQueryResult, PgRow, PgStatement, PgTypeInfo};
use sqlx::{Describe, Either, Error, Execute, Executor, PgPool, Postgres, SqlStr};
use std::ops::Deref;
use std::sync::Arc;

/// Shared owner of a server pool and its schema coordination state.
/// Construct once for a database and clone it for all row and schema services.
#[derive(Clone)]
pub struct DatabaseContext {
    pool: PgPool,
    archive: Option<PgPool>,
    pub(crate) read_plans: Arc<DatabaseReadPlans>,
    pub(crate) record_changes: Arc<crate::tables_data::record_sync::RecordChanges>,
}

impl DatabaseContext {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            archive: None,
            record_changes: Arc::default(),
            read_plans: Arc::new(DatabaseReadPlans::new(true)),
        }
    }

    /// For callers that change metadata outside the guarded operation APIs.
    pub fn uncached(pool: PgPool) -> Self {
        Self {
            pool,
            archive: None,
            record_changes: Arc::default(),
            read_plans: Arc::new(DatabaseReadPlans::new(false)),
        }
    }

    /// The same context on other connections, see [`background_pool`](super::background_pool).
    pub(crate) fn on(&self, pool: PgPool) -> Self {
        Self { pool, ..self.clone() }
    }

    pub fn with_archive(mut self, archive: PgPool) -> Self {
        self.archive = Some(archive);
        self
    }

    pub fn archive_pool(&self) -> Option<&PgPool> {
        self.archive.as_ref()
    }

    /// The copier holds both connections while moving a file. Keep the two
    /// slots separate from requests, archive readers and other background jobs.
    pub(crate) fn for_archive_replication(&self) -> Self {
        fn dedicated(pool: &PgPool) -> PgPool {
            sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(super::CONNECTION_WAIT)
                .connect_lazy_with((*pool.connect_options()).clone())
        }
        Self {
            pool: dedicated(&self.pool),
            archive: self.archive.as_ref().map(dedicated),
            ..self.clone()
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

impl std::fmt::Debug for DatabaseContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DatabaseContext")
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

impl Deref for DatabaseContext {
    type Target = PgPool;

    fn deref(&self) -> &PgPool {
        &self.pool
    }
}

impl<'c> Executor<'c> for &'c DatabaseContext {
    type Database = Postgres;

    fn fetch_many<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> BoxStream<'e, Result<Either<PgQueryResult, PgRow>, Error>>
    where
        'c: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        (&self.pool).fetch_many(query)
    }

    fn fetch_optional<'e, 'q: 'e, E>(self, query: E) -> BoxFuture<'e, Result<Option<PgRow>, Error>>
    where
        'c: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        (&self.pool).fetch_optional(query)
    }

    fn prepare_with<'e>(
        self,
        sql: SqlStr,
        parameters: &'e [PgTypeInfo],
    ) -> BoxFuture<'e, Result<PgStatement, Error>>
    where
        'c: 'e,
    {
        (&self.pool).prepare_with(sql, parameters)
    }

    fn describe<'e>(self, sql: SqlStr) -> BoxFuture<'e, Result<Describe<Postgres>, Error>>
    where
        'c: 'e,
    {
        (&self.pool).describe(sql)
    }
}

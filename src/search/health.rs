use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use common::proto::kompress::common::Empty;
use common::proto::kompress::search::search_health_server::{SearchHealth, SearchHealthServer};
use common::proto::kompress::search::{SearchHealthResponse, SearchIndexError};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::auth::rbac;
use crate::search::outbox::SearchIndexOperation;

struct SearchIndexErrorRow {
    id: i64,
    profile_name: String,
    table_name: String,
    row_id: i64,
    operation: SearchIndexOperation,
    attempts: i32,
    last_error: Option<String>,
}

#[derive(Clone)]
pub struct SearchHealthService {
    db_pool: PgPool,
    search_ready: Arc<AtomicBool>,
}

impl SearchHealthService {
    pub fn new(db_pool: PgPool, search_ready: Arc<AtomicBool>) -> Self {
        Self {
            db_pool,
            search_ready,
        }
    }
}

#[tonic::async_trait]
impl SearchHealth for SearchHealthService {
    async fn get_health(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<SearchHealthResponse>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        let counts = sqlx::query!(
            r#"SELECT COUNT(*)::BIGINT AS "pending_jobs!",
                      COUNT(*) FILTER (WHERE attempts > 0)::BIGINT AS "retrying_jobs!"
               FROM search_index_outbox"#,
        )
        .fetch_one(&self.db_pool)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to inspect search-index queue: {error}"))
        })?;
        let errors = sqlx::query_as!(
            SearchIndexErrorRow,
            r#"SELECT id, profile_name, table_name, row_id, operation AS "operation: SearchIndexOperation",
                      attempts, last_error
               FROM search_index_outbox
               WHERE attempts > 0
               ORDER BY id DESC
               LIMIT 100"#,
        )
        .fetch_all(&self.db_pool)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to inspect search-index errors: {error}"))
        })?
        .into_iter()
        .map(|error| SearchIndexError {
            job_id: error.id,
            profile_name: error.profile_name,
            table_name: error.table_name,
            row_id: error.row_id,
            operation: common::proto::kompress::search::SearchIndexOperation::from(error.operation)
                .into(),
            attempts: error.attempts,
            last_error: error.last_error.unwrap_or_default(),
        })
        .collect();
        let pending_jobs = u64::try_from(counts.pending_jobs).unwrap_or_default();
        let retrying_jobs = u64::try_from(counts.retrying_jobs).unwrap_or_default();
        let enabled = cfg!(feature = "tantivy");
        let ready = enabled && self.search_ready.load(Ordering::Acquire);

        Ok(Response::new(SearchHealthResponse {
            enabled,
            ready,
            healthy: ready && pending_jobs == 0,
            pending_jobs,
            retrying_jobs,
            errors,
        }))
    }
}

pub type SearchHealthServiceServer = SearchHealthServer<SearchHealthService>;

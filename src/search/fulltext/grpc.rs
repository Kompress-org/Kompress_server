// src/search/fulltext/grpc.rs
//
// The full-text index is built once per profile and shared by every caller, so
// permissions cannot be pushed down into the query the way analytics narrows
// its catalog. Instead the search runs, and its hits are filtered against the
// caller's read grants before anything leaves the server.
//
// A hit count is itself information, so filtering happens on the hits and not
// merely on their contents.

use std::collections::HashMap;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use common::proto::komp_ac::search::{
    SearchCountResponse, SearchRequest, SearchResponse, searcher_server::Searcher,
};
use search::SearcherService;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use crate::auth::rbac;

pub struct AuthorizedSearchService {
    inner: SearcherService,
    db_pool: PgPool,
    search_ready: Arc<AtomicBool>,
}

impl AuthorizedSearchService {
    pub fn new(db_pool: PgPool) -> Self {
        Self {
            inner: SearcherService::new(db_pool.clone()),
            db_pool,
            search_ready: Arc::new(AtomicBool::new(true)),
        }
    }

    pub fn with_readiness(db_pool: PgPool, search_ready: Arc<AtomicBool>) -> Self {
        Self {
            inner: SearcherService::new(db_pool.clone()),
            db_pool,
            search_ready,
        }
    }

    fn require_ready(&self) -> Result<(), Status> {
        if self.search_ready.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Status::unavailable(
                "Full-text search index is still initializing",
            ))
        }
    }
}

#[tonic::async_trait]
impl Searcher for AuthorizedSearchService {
    async fn search(
        &self,
        request: Request<SearchRequest>,
    ) -> Result<Response<SearchResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let profile_name = request.get_ref().profile_name.clone();

        // A search naming one table is refused outright when that table is out
        // of reach: there is nothing to filter and a silent empty result would
        // be misleading.
        if let Some(table_name) = request.get_ref().table_name.clone() {
            rbac::authorize_table(
                &self.db_pool,
                &request,
                &profile_name,
                &table_name,
                rbac::action::READ,
            )
            .await?;
            if !request.get_ref().free_query.is_empty() || !request.get_ref().must.is_empty() {
                self.require_ready()?;
            }
            return self.inner.search(request).await;
        }

        self.require_ready()?;
        let mut response = self.inner.search(request).await?;

        let mut decisions: HashMap<String, bool> = HashMap::new();
        let mut visible = Vec::with_capacity(response.get_ref().hits.len());
        for hit in std::mem::take(&mut response.get_mut().hits) {
            // A failure here must surface, not read as "not permitted": a
            // database outage would otherwise look to the caller like an
            // ordinary empty result.
            let readable = match decisions.get(&hit.table_name) {
                Some(readable) => *readable,
                None => {
                    let readable =
                        rbac::may_read_table(&self.db_pool, &role, &profile_name, &hit.table_name)
                            .await?;
                    decisions.insert(hit.table_name.clone(), readable);
                    readable
                }
            };
            if readable {
                visible.push(hit);
            }
        }
        response.get_mut().hits = visible;

        Ok(response)
    }

    async fn count(
        &self,
        request: Request<SearchRequest>,
    ) -> Result<Response<SearchCountResponse>, Status> {
        let profile_name = request.get_ref().profile_name.clone();
        let table_name = request.get_ref().table_name.clone().ok_or_else(|| {
            Status::invalid_argument("table_name is required when counting search results")
        })?;
        rbac::authorize_table(
            &self.db_pool,
            &request,
            &profile_name,
            &table_name,
            rbac::action::READ,
        )
        .await?;
        self.require_ready()?;
        self.inner.count(request).await
    }
}

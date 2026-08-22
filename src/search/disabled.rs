//! Lightweight no-op search indexing API used without the `tantivy` feature.
//!
//! Keeping these types available lets write paths compile without spreading
//! feature checks throughout the domain code. No outbox work is queued when
//! the full-text indexer is not part of the binary.

use std::sync::{Arc, atomic::AtomicBool};

use common::proto::komp_ac::search::searcher_server::Searcher;
pub use common::proto::komp_ac::search::searcher_server::SearcherServer;
use common::proto::komp_ac::search::{SearchCountResponse, SearchRequest, SearchResponse};
use sqlx::{PgPool, Postgres, Transaction};
use tokio::sync::mpsc::Receiver;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct AuthorizedSearchService;

impl AuthorizedSearchService {
    pub fn with_readiness(_db_pool: PgPool, _search_ready: Arc<AtomicBool>) -> Self {
        Self
    }
}

#[tonic::async_trait]
impl Searcher for AuthorizedSearchService {
    async fn search(
        &self,
        _request: Request<SearchRequest>,
    ) -> Result<Response<SearchResponse>, Status> {
        Err(Status::unimplemented(
            "Full-text search requires the tantivy feature",
        ))
    }

    async fn count(
        &self,
        _request: Request<SearchRequest>,
    ) -> Result<Response<SearchCountResponse>, Status> {
        Err(Status::unimplemented(
            "Full-text search requires the tantivy feature",
        ))
    }
}

#[derive(Debug)]
pub enum IndexCommand {
    AddOrUpdate(IndexCommandData),
    BulkAddOrUpdate(BulkIndexCommandData),
    Delete(IndexCommandData),
}

#[derive(Debug)]
pub struct IndexCommandData {
    pub profile_name: String,
    pub table_name: String,
    pub row_id: i64,
}

#[derive(Debug)]
pub struct BulkIndexCommandData {
    pub profile_name: String,
    pub table_name: String,
    pub row_ids: Vec<i64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SearchIndexOperation {
    Upsert,
    Delete,
}

pub fn notify_indexer(_sender: &tokio::sync::mpsc::Sender<IndexCommand>, _command: IndexCommand) {}

pub async fn enqueue_search_index_job(
    _tx: &mut Transaction<'_, Postgres>,
    _profile_name: &str,
    _table_name: &str,
    _row_id: i64,
    _operation: SearchIndexOperation,
) -> Result<(), sqlx::Error> {
    Ok(())
}

pub async fn enqueue_table_search_reindex(
    _tx: &mut Transaction<'_, Postgres>,
    _profile_name: &str,
    _table_name: &str,
) -> Result<(), sqlx::Error> {
    Ok(())
}

pub async fn initialize_search_indexes(_pool: &PgPool) -> anyhow::Result<()> {
    Ok(())
}

pub async fn synchronize_search_index(_pool: &PgPool) -> anyhow::Result<()> {
    Ok(())
}

pub async fn indexer_task(_pool: PgPool, mut receiver: Receiver<IndexCommand>) {
    while receiver.recv().await.is_some() {}
}

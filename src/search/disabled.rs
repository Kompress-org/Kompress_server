//! Lightweight search API used without the `tantivy` feature.
//!
//! Keeping these types available lets write paths compile without spreading
//! feature checks throughout the domain code. Durable outbox work is still
//! queued for a future server that includes the full-text indexer.

use std::sync::{Arc, atomic::AtomicBool};

use common::proto::komp_ac::search::searcher_server::Searcher;
pub use common::proto::komp_ac::search::searcher_server::SearcherServer;
use common::proto::komp_ac::search::{SearchCountResponse, SearchRequest, SearchResponse};
use sqlx::PgPool;
use tokio::sync::{mpsc::Receiver, oneshot};
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct AuthorizedSearchService;

impl AuthorizedSearchService {
    pub fn with_readiness(
        _db_pool: crate::db::DatabaseContext,
        _search_ready: Arc<AtomicBool>,
        _inner: Arc<search::SearcherService>,
    ) -> Self {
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

    async fn get_filtered_row(
        &self,
        _request: Request<SearchRequest>,
    ) -> Result<Response<common::proto::komp_ac::tables_data::GetTableDataResponse>, Status> {
        Err(Status::unimplemented("Filtered row loading requires the authorized full-text search service"))
    }

    async fn batch_count(
        &self,
        _request: Request<common::proto::komp_ac::search::BatchCountRequest>,
    ) -> Result<Response<common::proto::komp_ac::search::BatchCountResponse>, Status> {
        Err(Status::unimplemented("Batch counts require the authorized full-text search service"))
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
    RebuildTable {
        profile_name: String,
        table_name: String,
        completion: oneshot::Sender<Result<RebuildResult, String>>,
    },
    RebuildProfile {
        profile_name: String,
        completion: oneshot::Sender<Result<RebuildResult, String>>,
    },
}

#[derive(Debug)]
pub struct RebuildResult {
    pub row_count: u64,
    pub table_count: u64,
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

pub fn notify_indexer(_sender: &tokio::sync::mpsc::Sender<IndexCommand>, _command: IndexCommand) {}

pub async fn initialize_search_indexes(_pool: &PgPool) -> anyhow::Result<()> {
    Ok(())
}

pub async fn synchronize_search_index(_pool: &PgPool) -> anyhow::Result<()> {
    Ok(())
}

pub async fn indexer_task(
    _pool: PgPool,
    mut receiver: Receiver<IndexCommand>,
    _search_ready: Arc<AtomicBool>,
    _searcher: Arc<search::SearcherService>,
) {
    while receiver.recv().await.is_some() {}
}

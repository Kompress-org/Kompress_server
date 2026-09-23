//! Lightweight search API used without the `tantivy` feature.
//!
//! Keeping these types available lets write paths compile without spreading
//! feature checks throughout the domain code. Durable outbox work is still
//! queued for a future server that includes the full-text indexer.

use sqlx::PgPool;
use tokio::sync::oneshot;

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

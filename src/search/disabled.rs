//! Lightweight search API used without the `tantivy` feature.
//!
//! Keeping these types available lets write paths compile without spreading
//! feature checks throughout the domain code. Durable outbox work is still
//! queued for a future server that includes the full-text indexer.

pub use super::commands::{BulkIndexCommandData, IndexCommand, IndexCommandData, RebuildResult};
use sqlx::PgPool;

pub fn notify_indexer(_sender: &tokio::sync::mpsc::Sender<IndexCommand>, _command: IndexCommand) {}

pub async fn initialize_search_indexes(_pool: &PgPool) -> anyhow::Result<()> {
    Ok(())
}

pub async fn synchronize_search_index(_pool: &PgPool) -> anyhow::Result<()> {
    Ok(())
}

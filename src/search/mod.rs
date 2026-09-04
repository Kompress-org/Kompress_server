#[cfg_attr(not(feature = "tantivy"), path = "disabled.rs")]
pub mod fulltext;
mod health;
mod outbox;
pub mod structured;

pub use fulltext::{
    AuthorizedSearchService, BulkIndexCommandData, IndexCommand, IndexCommandData,
    indexer_task, initialize_search_indexes, notify_indexer, synchronize_search_index,
    SearcherServer,
};
pub use health::{SearchHealthService, SearchHealthServiceServer};
pub use outbox::{
    SearchIndexOperation, SearchIndexPriority, enqueue_search_index_job,
    enqueue_table_search_reindex, with_search_index_priority,
};

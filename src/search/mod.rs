#[cfg_attr(not(feature = "tantivy"), path = "disabled.rs")]
pub mod fulltext;
mod admin;
mod health;
mod outbox;
pub mod structured;

pub use fulltext::{
    AuthorizedSearchService, BulkIndexCommandData, IndexCommand, IndexCommandData, RebuildResult,
    indexer_task, initialize_search_indexes, notify_indexer, synchronize_search_index,
    SearcherServer,
};
pub use admin::{SearchAdminService, SearchAdminServiceServer};
pub use health::{SearchHealthService, SearchHealthServiceServer};
pub use outbox::{
    SearchIndexOperation, SearchIndexPriority, enqueue_search_index_job,
    enqueue_search_index_rows_for_profile, enqueue_table_search_reindex,
    with_search_index_priority,
};

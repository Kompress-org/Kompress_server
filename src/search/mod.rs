mod admin;
mod commands;
#[cfg_attr(not(feature = "tantivy"), path = "disabled.rs")]
pub mod fulltext;
mod health;
mod outbox;
pub mod structured;

pub use admin::{SearchAdminService, SearchAdminServiceServer};
#[cfg(feature = "tantivy")]
pub use fulltext::{
    AuthorizedSearchService, FoundRow, SearcherServer, SearcherService, indexer_task,
};
pub use fulltext::{
    BulkIndexCommandData, IndexCommand, IndexCommandData, RebuildResult, initialize_search_indexes,
    notify_indexer, synchronize_search_index,
};
pub use health::{SearchHealthService, SearchHealthServiceServer};
pub(crate) use outbox::{enqueue_row_revisions, enqueue_shared_rows_for_new_profile};
pub use outbox::{
    SearchIndexOperation, SearchIndexPriority, enqueue_search_index_job,
    enqueue_search_index_rows_for_profile, enqueue_table_search_reindex,
    with_search_index_priority,
};

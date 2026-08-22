#[cfg_attr(not(feature = "tantivy"), path = "disabled.rs")]
pub mod fulltext;
pub mod structured;

pub use fulltext::{
    AuthorizedSearchService, BulkIndexCommandData, IndexCommand, IndexCommandData,
    SearchIndexOperation, SearcherServer, enqueue_search_index_job, enqueue_table_search_reindex,
    indexer_task, initialize_search_indexes, notify_indexer, synchronize_search_index,
};

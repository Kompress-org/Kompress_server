use tokio::sync::oneshot;

/// Defines the commands that can be sent to the indexer task.
#[derive(Debug)]
pub enum IndexCommand {
    /// Add a new document or update an existing one.
    AddOrUpdate(IndexCommandData),
    /// Add or update many documents with one index writer commit.
    BulkAddOrUpdate(BulkIndexCommandData),
    /// Remove a document from the index.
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

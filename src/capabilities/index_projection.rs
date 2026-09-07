use serde_json::Value;
use tonic::Status;

use crate::catalog::row_data::PhysicalRow;

/// Prepared once per indexing batch, using the batch's database connection.
/// Values may change, but keys remain physical column identities. The same
/// projection applies to current rows and archived storage snapshots.
pub(crate) trait IndexProjection: Send + Sync {
    fn apply(&self, row_id: i64, row: &mut PhysicalRow<Value>) -> Result<(), Status>;
}

#[derive(Default)]
pub(crate) struct IndexProjections(pub(crate) Vec<Box<dyn IndexProjection>>);

impl IndexProjections {
    pub(crate) fn apply(&self, row_id: i64, row: &mut PhysicalRow<Value>) -> Result<(), Status> {
        for projection in &self.0 {
            projection.apply(row_id, row)?;
        }
        Ok(())
    }
}

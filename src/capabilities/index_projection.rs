use serde_json::Value;
use tonic::Status;

use crate::catalog::row_data::PhysicalRow;

/// Prepared once per indexing batch, using the batch's database connection.
/// Values may change, but keys remain physical column identities. The same
/// projection applies to current rows and archived storage snapshots.
pub(crate) trait IndexProjection: Send + Sync {
    fn apply(&self, row_id: i64, row: &mut PhysicalRow<Value>) -> Result<(), Status>;
}

impl IndexProjection for () {
    fn apply(&self, _row_id: i64, _row: &mut PhysicalRow<Value>) -> Result<(), Status> {
        Ok(())
    }
}

pub(crate) struct IndexProjections<T = super::module::ModuleIndexProjection> {
    values: Vec<T>,
}

impl<T: IndexProjection> IndexProjections<T> {
    pub(crate) fn new(values: Vec<T>) -> Self {
        Self { values }
    }

    pub(crate) fn apply(&self, row_id: i64, row: &mut PhysicalRow<Value>) -> Result<(), Status> {
        for projection in &self.values {
            projection.apply(row_id, row)?;
        }
        Ok(())
    }
}

impl<T> Default for IndexProjections<T> {
    fn default() -> Self { Self { values: Vec::new() } }
}

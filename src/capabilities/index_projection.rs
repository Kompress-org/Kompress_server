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

pub(crate) struct IndexProjections<A: IndexProjection, B: IndexProjection> {
    first: Vec<A>,
    second: Vec<B>,
}

impl<A: IndexProjection, B: IndexProjection> Default for IndexProjections<A, B> {
    fn default() -> Self {
        Self::new(Vec::new(), Vec::new())
    }
}

impl<A: IndexProjection, B: IndexProjection> IndexProjections<A, B> {
    pub(crate) fn new(first: Vec<A>, second: Vec<B>) -> Self {
        Self { first, second }
    }

    pub(crate) fn apply(&self, row_id: i64, row: &mut PhysicalRow<Value>) -> Result<(), Status> {
        for projection in &self.first {
            projection.apply(row_id, row)?;
        }
        for projection in &self.second {
            projection.apply(row_id, row)?;
        }
        Ok(())
    }
}

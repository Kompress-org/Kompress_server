use tonic::Status;

use crate::catalog::shared::row_data::PhysicalRow;

/// Prepared once per indexing batch, using the batch's database connection.
/// Values are each column's search text and may change, but keys remain
/// physical column identities. The same projection applies to current rows and
/// archived snapshots.
pub(crate) trait IndexProjection {
    fn apply(&self, row_id: i64, row: &mut PhysicalRow<String>) -> Result<(), Status>;
    /// The column this projection writes from its stored value; the indexer
    /// leaves it to the projection instead of resolving it as a link label.
    fn owned_column(&self) -> Option<&str> {
        None
    }
}

impl IndexProjection for () {
    fn apply(&self, _row_id: i64, _row: &mut PhysicalRow<String>) -> Result<(), Status> {
        Ok(())
    }
}

pub(crate) struct IndexProjections<T> {
    values: Vec<T>,
}

impl<T: IndexProjection> IndexProjections<T> {
    pub(crate) fn new(values: Vec<T>) -> Self {
        Self { values }
    }

    pub(crate) fn apply(&self, row_id: i64, row: &mut PhysicalRow<String>) -> Result<(), Status> {
        for projection in &self.values {
            projection.apply(row_id, row)?;
        }
        Ok(())
    }

    pub(crate) fn owns(&self, column: &str) -> bool {
        self.values.iter().any(|projection| projection.owned_column() == Some(column))
    }
}

impl<T> Default for IndexProjections<T> {
    fn default() -> Self {
        Self { values: Vec::new() }
    }
}

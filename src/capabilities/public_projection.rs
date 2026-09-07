use std::collections::HashMap;

use serde_json::Value;
use tonic::Status;

pub(crate) struct PublicProjectionContext<'a> {
    pub profile_name: &'a str,
    pub table_name: &'a str,
    pub physical_to_display: &'a HashMap<String, String>,
}

/// A prepared response adapter. Unlike index projections, these methods run
/// after the platform maps physical columns to public output names. Their
/// results must never be used as an internal row or persisted back to storage.
pub(crate) trait PublicProjection: Send + Sync {
    fn apply(&self, row_id: i64, output: &mut Value) -> Result<(), Status>;

    fn row_display_columns(&self, _columns: &[String]) -> Option<Vec<String>> {
        None
    }
}

impl PublicProjection for () {
    fn apply(&self, _row_id: i64, _output: &mut Value) -> Result<(), Status> {
        Ok(())
    }
}

pub(crate) struct PublicProjections<T = super::module::ModulePublicProjection> {
    values: Vec<T>,
}

impl<T: PublicProjection> PublicProjections<T> {
    pub(crate) fn new(values: Vec<T>) -> Self {
        Self { values }
    }

    pub(crate) fn apply(&self, row_id: i64, output: &mut Value) -> Result<(), Status> {
        for projection in &self.values {
            projection.apply(row_id, output)?;
        }
        Ok(())
    }

    pub(crate) fn row_display_columns(&self, columns: &[String]) -> Vec<String> {
        self.values.iter().fold(columns.to_vec(), |columns, projection| {
            projection.row_display_columns(&columns).unwrap_or(columns)
        })
    }
}

impl<T> Default for PublicProjections<T> {
    fn default() -> Self { Self { values: Vec::new() } }
}

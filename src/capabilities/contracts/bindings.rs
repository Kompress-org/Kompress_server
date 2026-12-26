use std::collections::HashMap;

use common::proto::kompress::tables_data::GetTableDataResponse;
use sqlx::PgPool;
use tonic::Status;

use crate::catalog::shared::row_data::ColumnNames;

/// A module-owned value adapter loaded with a table's metadata. Input aliases
/// are registered before constructing PhysicalRow; output hooks receive public
/// names only, after the platform has decoded storage values.
#[derive(Clone, Copy)]
pub(crate) struct ImportBinding<'a> {
    pub physical_name: &'a str,
    pub reference: bool,
}

pub(crate) enum OutputKey<'a> {
    RecordId,
    Column(&'a str),
}

pub(crate) trait ValueBinding {
    async fn prepare_outputs(
        _bindings: Vec<&mut Self>,
        _pool: &PgPool,
        _profile_name: &str,
        _ids: impl Fn(OutputKey<'_>) -> Vec<i64>,
    ) where Self: Sized {}

    fn import_binding(&self) -> Option<ImportBinding<'_>> {
        None
    }

    fn add_input_names(&self, _names: &mut ColumnNames) -> Result<(), Status> {
        Ok(())
    }

    fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        name
    }

    async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status>;

    async fn expose_search_output(
        &self,
        _pool: &PgPool,
        _profile_name: &str,
        _data: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<Option<String>, Status> {
        Ok(None)
    }

    async fn decorate_read_response(
        &self,
        _pool: &PgPool,
        _profile_name: &str,
        _table_definition_id: i64,
        _record_id: i64,
        _response: &mut GetTableDataResponse,
    ) -> Result<(), Status> {
        Ok(())
    }
}

impl ValueBinding for () {
    async fn expose_output(
        &self,
        _pool: &PgPool,
        _profile_name: &str,
        _record_id: i64,
        _data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        Ok(())
    }
}

use std::collections::HashMap;
use std::sync::Arc;

use common::proto::komp_ac::tables_data::GetTableDataResponse;
use sqlx::PgPool;
use tonic::Status;

use crate::catalog::row_data::ColumnNames;

/// A module-owned value adapter loaded with a table's metadata. Input aliases
/// are registered before constructing PhysicalRow; output hooks receive public
/// names only, after the platform has decoded storage values.
pub(crate) trait ValueBinding: Send + Sync {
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

#[derive(Clone, Default)]
pub(crate) struct ValueBindings {
    values: Arc<[super::module::ModuleValueBinding]>,
}

impl ValueBindings {
    pub(crate) fn new(values: Vec<super::module::ModuleValueBinding>) -> Self {
        Self { values: values.into() }
    }

    pub(crate) fn add_input_names(&self, names: &mut ColumnNames) -> Result<(), Status> {
        for binding in self.values.iter() {
            binding.add_input_names(names)?;
        }
        Ok(())
    }

    pub(crate) fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        self.values
            .iter()
            .fold(name, |name, binding| binding.expose_name(name))
    }
}

impl ValueBindings {
    pub(crate) async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        for binding in self.values.iter() {
            binding
                .expose_output(pool, profile_name, record_id, data)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn expose_search_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        data: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<Option<String>, Status> {
        let mut fallback = None;
        for binding in self.values.iter() {
            let next = binding
                .expose_search_output(pool, profile_name, data)
                .await?;
            fallback = fallback.or(next);
        }
        Ok(fallback)
    }

    pub(crate) async fn decorate_read_response(
        &self,
        pool: &PgPool,
        profile_name: &str,
        table_definition_id: i64,
        record_id: i64,
        response: &mut GetTableDataResponse,
    ) -> Result<(), Status> {
        for binding in self.values.iter() {
            binding
                .decorate_read_response(
                    pool,
                    profile_name,
                    table_definition_id,
                    record_id,
                    response,
                )
                .await?;
        }
        Ok(())
    }
}

use std::collections::HashMap;
use std::future::Future;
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

    fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> impl Future<Output = Result<(), Status>> + Send;

    fn expose_search_output(
        &self,
        _pool: &PgPool,
        _profile_name: &str,
        _data: &mut serde_json::Map<String, serde_json::Value>,
    ) -> impl Future<Output = Result<Option<String>, Status>> + Send {
        async { Ok(None) }
    }

    fn decorate_read_response(
        &self,
        _pool: &PgPool,
        _profile_name: &str,
        _table_definition_id: i64,
        _record_id: i64,
        _response: &mut GetTableDataResponse,
    ) -> impl Future<Output = Result<(), Status>> + Send {
        async { Ok(()) }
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

pub(crate) struct ValueBindings<A: ValueBinding, B: ValueBinding> {
    first: Arc<[A]>,
    second: Arc<[B]>,
}

impl<A: ValueBinding, B: ValueBinding> Clone for ValueBindings<A, B> {
    fn clone(&self) -> Self {
        Self { first: self.first.clone(), second: self.second.clone() }
    }
}

impl<A: ValueBinding, B: ValueBinding> Default for ValueBindings<A, B> {
    fn default() -> Self {
        Self::new(Vec::new(), Vec::new())
    }
}

impl<A: ValueBinding, B: ValueBinding> ValueBindings<A, B> {
    pub(crate) fn new(first: Vec<A>, second: Vec<B>) -> Self {
        Self { first: first.into(), second: second.into() }
    }

    pub(crate) fn add_input_names(&self, names: &mut ColumnNames) -> Result<(), Status> {
        for binding in self.first.iter() {
            binding.add_input_names(names)?;
        }
        for binding in self.second.iter() {
            binding.add_input_names(names)?;
        }
        Ok(())
    }

    pub(crate) fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        let name = self.first
            .iter()
            .fold(name, |name, binding| binding.expose_name(name));
        self.second.iter().fold(name, |name, binding| binding.expose_name(name))
    }

    pub(crate) async fn expose_output(
        &self,
        pool: &PgPool,
        profile_name: &str,
        record_id: i64,
        data: &mut HashMap<String, String>,
    ) -> Result<(), Status> {
        for binding in self.first.iter() {
            binding
                .expose_output(pool, profile_name, record_id, data)
                .await?;
        }
        for binding in self.second.iter() {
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
        for binding in self.first.iter() {
            let next = binding
                .expose_search_output(pool, profile_name, data)
                .await?;
            fallback = fallback.or(next);
        }
        for binding in self.second.iter() {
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
        for binding in self.first.iter() {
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
        for binding in self.second.iter() {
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

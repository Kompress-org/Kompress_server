use std::collections::HashMap;

use common::proto::kompress::tables_data::GetTableDataResponse;
use sqlx::{PgConnection, PgPool};
use tonic::Status;

use super::*;
use crate::catalog::shared::row_data::ColumnNames;

use std::sync::Arc;

#[derive(Clone, Default)]
pub(crate) struct ValueBindings {
    values: Arc<[super::ModuleValueBinding]>,
}

impl ValueBindings {
    pub(crate) fn new(values: Vec<super::ModuleValueBinding>) -> Self {
        Self {
            values: values.into(),
        }
    }

    pub(crate) fn add_input_names(&self, names: &mut ColumnNames) -> Result<(), Status> {
        for binding in self.values.iter() {
            binding.add_input_names(names)?;
        }
        Ok(())
    }

    pub(crate) fn import_bindings(&self) -> Vec<ImportBinding<'_>> {
        self.values
            .iter()
            .filter_map(ModuleValueBinding::import_binding)
            .collect()
    }

    pub(crate) fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
        self.values
            .iter()
            .fold(name, |name, binding| binding.expose_name(name))
    }
}

impl ValueBindings {
    pub(crate) async fn prepare_outputs(
        &self,
        pool: &PgPool,
        profile_name: &str,
        ids: impl Fn(OutputKey<'_>) -> Vec<i64> + Sync,
    ) -> Self {
        let mut batch = self.clone();
        for binding in Arc::make_mut(&mut batch.values) {
            binding.prepare_outputs(pool, profile_name, &ids).await;
        }
        batch
    }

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

macro_rules! module_value_bindings {
    ($($module:ident($capability:ty)),+ $(,)?) => {
        #[derive(Clone)]
        pub(crate) enum ModuleValueBinding {
            $($module(<$capability as Capability>::ValueBinding),)+
        }

        impl ModuleValueBinding {
            pub(crate) fn add_input_names(&self, names: &mut ColumnNames) -> Result<(), Status> {
                match self {
                    $(Self::$module(module) => ValueBinding::add_input_names(module, names),)+
                }
            }

            pub(crate) fn import_binding(&self) -> Option<ImportBinding<'_>> {
                match self {
                    $(Self::$module(module) => ValueBinding::import_binding(module),)+
                }
            }

            pub(crate) fn expose_name<'a>(&'a self, name: &'a str) -> &'a str {
                match self {
                    $(Self::$module(module) => ValueBinding::expose_name(module, name),)+
                }
            }

            pub(crate) async fn prepare_outputs(
                &mut self,
                pool: &PgPool,
                profile_name: &str,
                ids: &(impl Fn(OutputKey<'_>) -> Vec<i64> + Sync),
            ) {
                match self {
                    $(Self::$module(module) => ValueBinding::prepare_outputs(module, pool, profile_name, ids).await,)+
                }
            }

            pub(crate) async fn expose_output(
                &self,
                pool: &PgPool,
                profile_name: &str,
                record_id: i64,
                data: &mut HashMap<String, String>,
            ) -> Result<(), Status> {
                match self {
                    $(Self::$module(module) => ValueBinding::expose_output(module, pool, profile_name, record_id, data).await,)+
                }
            }

            pub(crate) async fn expose_search_output(
                &self,
                pool: &PgPool,
                profile_name: &str,
                data: &mut serde_json::Map<String, serde_json::Value>,
            ) -> Result<Option<String>, Status> {
                match self {
                    $(Self::$module(module) => ValueBinding::expose_search_output(module, pool, profile_name, data).await,)+
                }
            }

            pub(crate) async fn decorate_read_response(
                &self,
                pool: &PgPool,
                profile_name: &str,
                table_definition_id: i64,
                record_id: i64,
                response: &mut GetTableDataResponse,
            ) -> Result<(), Status> {
                match self {
                    $(Self::$module(module) => ValueBinding::decorate_read_response(module, pool, profile_name, table_definition_id, record_id, response).await,)+
                }
            }
        }
    };
}

super::dispatch::for_each_module!(module_value_bindings);

impl CapabilityRegistry {
    pub(crate) async fn value_bindings(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<super::ValueBindings, Status> {
        let selected =
            super::selection::for_table_on(&mut *connection, table_definition_id).await?;
        selected.selected_value_bindings(connection, table_definition_id).await
    }

    pub(crate) async fn selected_value_bindings(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<super::ValueBindings, Status> {
        self.validate()?;
        let mut values = Vec::new();
        for entry in &self.entries {
            values.extend(
                entry
                    .value_bindings(connection, table_definition_id)
                    .await?,
            );
        }
        Ok(super::ValueBindings::new(values))
    }

    pub(crate) async fn load_value_bindings(
        &self,
        pool: &PgPool,
        table_definition_id: i64,
    ) -> Result<super::ValueBindings, Status> {
        let mut connection = pool.acquire().await.map_err(|error| {
            crate::error::internal(format!("Failed to load value bindings: {error}"))
        })?;
        self.value_bindings(&mut connection, table_definition_id)
            .await
    }
}

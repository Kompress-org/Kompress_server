use common::field_type::FieldType;
mod blueprint;
mod configuration;
pub mod grpc;
mod model;
mod rules;
mod schema;
mod storage;
mod tables;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, IntrinsicOptions,
    ModuleContext, RowContext, RowInput, RowMutation, RowPhase,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) const ID: &str = "sales";
#[derive(Clone, Copy)]
pub(crate) struct SalesCapability;

impl Capability for SalesCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = blueprint::SalesBlueprint;

    fn id(&self) -> &'static str {
        ID
    }
    fn reserved_tables(&self) -> &'static [&'static str] {
        tables::ALL
    }
    fn row_write_tables(&self) -> &'static [&'static str] {
        tables::ALL
    }
    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/sales"))
    }
    fn tables(&self) -> Vec<ExposedTable> {
        tables::declarations()
    }
    fn column_types(&self) -> &'static [ColumnTypeSpec] {
        schema::COLUMN_TYPES
    }
    fn storage_type(&self, field_type: &FieldType) -> Option<&'static str> {
        schema::storage_type(field_type)
    }
    fn validation_type(&self, field_type: &FieldType) -> Option<&'static str> {
        schema::storage_type(field_type)
    }
    fn intrinsic_options(&self, field_type: &FieldType) -> Option<IntrinsicOptions> {
        schema::intrinsic_options(field_type)
    }
    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(blueprint::SalesBlueprint)
    }
    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7aff879f7682",
            ));
        }
        Ok(())
    }
    async fn row_input(
        &self,
        pool: &sqlx::PgPool,
        input: &mut RowInput<'_, ()>,
    ) -> Result<(), Status> {
        if input.mutation != RowMutation::Insert {
            return Ok(());
        }
        let state: Option<String> = sqlx::query_scalar(
            "SELECT c.physical_name FROM sales_bindings b JOIN table_definition_columns c ON c.id = b.state_column_id WHERE b.table_id = $1 AND NOT b.deleted")
            .bind(input.table.table_definition_id).fetch_optional(pool).await.map_err(crate::error::internal)?;
        if let Some(state) = state {
            let empty = input
                .data
                .get(&state)
                .is_none_or(|value| match value.kind.as_ref() {
                    None | Some(prost_types::value::Kind::NullValue(_)) => true,
                    Some(prost_types::value::Kind::StringValue(value)) => value.is_empty(),
                    _ => false,
                });
            if empty {
                input.data.insert(
                    state,
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::StringValue("draft".into())),
                    },
                );
            }
        }
        Ok(())
    }
    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if tables::ALL.contains(&context.table.table_name) {
            configuration::row(tx, phase, context).await?;
        } else {
            rules::guard(tx, phase, context).await?;
        }
        Ok(None)
    }
    fn storage_error(&self, error: &sqlx::Error, _state: Option<&()>) -> Option<Status> {
        let key = match error.as_database_error()?.constraint()? {
            "sales_bindings_table" => "server-8765a1fd5e86",
            "sales_line_bindings_link" => "server-ea87b0d5880a",
            _ => return None,
        };
        Some(crate::i18n::status(tonic::Code::AlreadyExists, key))
    }
    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let ids: Vec<(i64, bool)> = sqlx::query_as(
            "SELECT c.id, c.id = b.customer_column_id
             FROM sales_bindings b JOIN table_definition_columns c ON c.id = ANY(ARRAY[b.state_column_id, b.customer_column_id, b.total_column_id]) WHERE b.table_id = $1 AND NOT b.deleted
             UNION SELECT l.link_column_id, FALSE FROM sales_line_bindings l JOIN table_definition_columns c ON c.id = l.link_column_id WHERE c.table_definition_id = $1 AND NOT l.deleted")
            .bind(table).fetch_all(connection).await.map_err(crate::error::internal)?;
        Ok(ids
            .into_iter()
            .map(|(id, required)| {
                (
                    id,
                    ColumnRestrictions {
                        remove_error: Some(
                            "Remove the column from the Sales setup tables before deleting it",
                        ),
                        required,
                        ..Default::default()
                    },
                )
            })
            .collect())
    }
    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        context: DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        if phase != DefinitionPhase::BeforeDelete {
            return Ok(());
        }
        let Some(table) = context.table_definition_id else {
            return Ok(());
        };
        let used: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM sales_bindings WHERE table_id = $1 AND NOT deleted)
                 OR EXISTS (SELECT 1 FROM sales_line_bindings l JOIN table_definition_columns c ON c.id = l.link_column_id WHERE c.table_definition_id = $1 AND NOT l.deleted)")
            .bind(table).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if used {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-4f759b26416f",
            ));
        }
        Ok(())
    }
    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::ProfileCopyPhase,
        context: &crate::capabilities::contracts::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        blueprint::copy(tx, phase, context).await
    }
}

#[cfg(test)]
mod tests;

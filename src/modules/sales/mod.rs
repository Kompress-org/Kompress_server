mod blueprint;
pub mod grpc;
mod model;
mod rules;
mod storage;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, ModuleContext, RowContext,
    RowInput, RowMutation, RowPhase,
};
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
        &["sales_bindings", "sales_line_bindings"]
    }
    fn profile_migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./src/modules/sales/migrations"))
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
        let state: Option<String> = sqlx::query_scalar(storage::sql(input.table.profile_name,
            "SELECT c.physical_name FROM {sales}sales_bindings b JOIN table_definition_columns c ON c.id = b.state_column_id WHERE b.table_id = $1"))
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
        rules::guard(tx, phase, context).await?;
        Ok(None)
    }
    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let profile: String = sqlx::query_scalar("SELECT s.name FROM table_definitions t JOIN schemas s ON s.id = t.schema_id WHERE t.id = $1")
            .bind(table).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
        let ids: Vec<(i64, bool)> = sqlx::query_as(storage::sql(&profile,
            "SELECT c.id, c.id IS NOT DISTINCT FROM b.customer_column_id
             FROM {sales}sales_bindings b JOIN table_definition_columns c ON c.id = ANY(ARRAY[b.state_column_id, b.customer_column_id, b.total_column_id]) WHERE b.table_id = $1
             UNION SELECT l.link_column_id, FALSE FROM {sales}sales_line_bindings l JOIN table_definition_columns c ON c.id = l.link_column_id WHERE c.table_definition_id = $1"))
            .bind(table).fetch_all(connection).await.map_err(crate::error::internal)?;
        Ok(ids
            .into_iter()
            .map(|(id, required)| {
                (
                    id,
                    ColumnRestrictions {
                        remove_error: Some(
                            "Detach the Sales binding before removing a workflow column",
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
        let used: bool = sqlx::query_scalar(storage::sql(context.profile_name,
            "SELECT EXISTS (SELECT 1 FROM {sales}sales_bindings WHERE table_id = $1)
                 OR EXISTS (SELECT 1 FROM {sales}sales_line_bindings l JOIN table_definition_columns c ON c.id = l.link_column_id WHERE c.table_definition_id = $1)"))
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

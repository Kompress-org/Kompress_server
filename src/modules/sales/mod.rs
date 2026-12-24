use std::collections::BTreeSet;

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
    ModuleContext, RowContext, RowInput, RowMutation, RowPhase, TableContext, TableGroup,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::catalog::shared::cell::Cell;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) const ID: &str = "sales";
#[derive(Clone, Copy)]
pub(crate) struct SalesCapability;

impl Capability for SalesCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = crate::tables_data::row_locks::TreeRows;
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = blueprint::SalesBlueprint;

    fn id(&self) -> &'static str {
        ID
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Sales",
            &[("sk", "Predaj"), ("cs", "Prodej"), ("hu", "Értékesítés")],
        )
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
    fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        schema::storage_type(field_type)
    }
    fn validation_type(&self, field_type: &FieldType) -> Option<Storage> {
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
        connection: &mut sqlx::PgConnection,
        input: &mut RowInput<'_, ()>,
    ) -> Result<(), Status> {
        if input.mutation != RowMutation::Insert {
            return Ok(());
        }
        let state: Option<String> = sqlx::query_scalar!(
            "SELECT c.physical_name FROM sales_rules b JOIN table_definition_columns c ON c.id = b.state_column_id WHERE b.table_id = $1 AND NOT b.deleted",
            input.table.table_definition_id)
            .fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
        if let Some(state) = state {
            let empty = input.data.get(&state).is_none_or(Cell::is_empty);
            if empty {
                input.data.insert(state, Cell::Text("draft".into()));
            }
        }
        Ok(())
    }
    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<Self::WriteOutput>, Status> {
        if tables::ALL.contains(&context.table.table_name) {
            configuration::row(tx, phase, context).await?;
        } else {
            rules::guard(tx, phase, context).await?;
            return rules::hold_document_lock(tx, phase, context).await;
        }
        Ok(None)
    }
    async fn live_when_locked_changed(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
    ) -> Result<(), Status> {
        rules::refresh_document_locks(tx, table_id).await
    }
    async fn held_rows(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: &TableContext<'_>,
        ids: &[i64],
    ) -> Result<BTreeSet<i64>, Status> {
        if tables::ALL.contains(&table.table_name) {
            return Ok(BTreeSet::new());
        }
        rules::held_rows(tx, table, ids).await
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
        let ids = sqlx::query!(
            r#"SELECT c.id AS "id!", c.id = b.customer_column_id AS "required!"
             FROM sales_rules b JOIN table_definition_columns c ON c.id = ANY(ARRAY[b.state_column_id, b.customer_column_id, b.total_column_id]) WHERE b.table_id = $1 AND NOT b.deleted
             UNION SELECT l.link_column_id, FALSE FROM sales_line_rules l JOIN table_definition_columns c ON c.id = l.link_column_id WHERE c.table_definition_id = $1 AND NOT l.deleted"#,
            table)
            .fetch_all(connection).await.map_err(crate::error::internal)?;
        Ok(ids
            .into_iter()
            .map(|row| {
                (
                    row.id,
                    ColumnRestrictions {
                        remove_error: Some(
                            "server-fc02021afbd4",
                        ),
                        required: row.required,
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
        let used: bool = sqlx::query_scalar!(
            r#"SELECT (EXISTS (SELECT 1 FROM sales_rules WHERE table_id = $1 AND NOT deleted)
                 OR EXISTS (SELECT 1 FROM sales_line_rules l JOIN table_definition_columns c ON c.id = l.link_column_id WHERE c.table_definition_id = $1 AND NOT l.deleted)) AS "exists!""#,
            table)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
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

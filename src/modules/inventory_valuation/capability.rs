use common::field_type::FieldType;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, IntrinsicOptions, ModuleContext, RowContext, RowInput, RowPhase, TableGroup,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;

use super::{configuration, schema, tables};

#[derive(Clone, Copy)]
pub(crate) struct InventoryValuationCapability;

impl Capability for InventoryValuationCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        "inventory_valuation"
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Inventory valuation",
            &[("sk", "Oceňovanie zásob"), ("cs", "Oceňování zásob"), ("hu", "Készletértékelés")],
        )
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/inventory_valuation"))
    }

    fn tables(&self) -> Vec<ExposedTable> {
        tables::declarations()
    }
    fn reserved_tables(&self) -> &'static [&'static str] {
        tables::ALL
    }
    fn row_write_tables(&self) -> &'static [&'static str] {
        tables::EDITABLE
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
        schema::options(field_type)
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-909337e9acdb",
            ));
        }
        Ok(())
    }

    async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_, ()>,
    ) -> Result<Option<()>, Status> {
        let consumes_results: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM result_outputs WHERE source_table_id = $1 AND NOT deleted) AS \"exists!\"",
            input.table.table_definition_id,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if tables::EDITABLE.contains(&input.table.table_name) || consumes_results {
            configuration::lock(tx, input.table.schema_id).await?;
        }
        Ok(None)
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        configuration::row(tx, phase, context).await?;
        super::integration::result_row(tx, phase, context).await?;
        Ok(None)
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        configuration::lock(tx, schema_id).await?;
        let history: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM stock_jobs WHERE schema_id = $1)
                 OR EXISTS (SELECT 1 FROM stock_pools WHERE schema_id = $1) AS \"exists!\"",
            schema_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if history {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-63925819a832",
            ));
        }
        for name in [
            tables::RESULT_BINDINGS,
            tables::BINDING_REVISIONS,
            tables::POLICIES,
            tables::BINDINGS,
            tables::SETTINGS,
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {name} WHERE schema_id = $1"
            )))
            .bind(schema_id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        }
        Ok(())
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        let retained: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM stock_results WHERE schema_id = $1) AS \"exists!\"",
            context.schema_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if retained {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-a3cb51f4c7eb",
            ));
        }
        Ok(())
    }

    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table: i64,
    ) -> Result<Vec<(i64, crate::capabilities::contracts::ColumnRestrictions)>, Status> {
        let ids: Vec<i64> = sqlx::query_scalar!(
            "SELECT result_column_id AS \"result_column_id!\" FROM result_outputs WHERE source_table_id = $1
             UNION SELECT posting_column_id FROM result_outputs WHERE source_table_id = $1",
            table,
        ).fetch_all(connection).await.map_err(crate::error::internal)?;
        Ok(ids
            .into_iter()
            .map(|id| {
                (
                    id,
                    crate::capabilities::contracts::ColumnRestrictions {
                        remove_error: Some(
                            "server-dbd43919ebd6",
                        ),
                        ..Default::default()
                    },
                )
            })
            .collect())
    }

    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::DefinitionPhase,
        context: crate::capabilities::contracts::DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        if phase == crate::capabilities::contracts::DefinitionPhase::BeforeDelete
            && let Some(table) = context.table_definition_id
        {
            let retained: bool = sqlx::query_scalar!("SELECT EXISTS (SELECT 1 FROM result_outputs WHERE source_table_id = $1) AS \"exists!\"", table).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if retained {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-65a33d189737",
                ));
            }
        }
        Ok(())
    }
}

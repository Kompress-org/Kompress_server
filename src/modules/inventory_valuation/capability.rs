use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, IntrinsicOptions,
    ModuleContext, RowContext, RowInput, RowPhase,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;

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
    fn storage_type(&self, field_type: &str) -> Option<&'static str> {
        schema::storage_type(field_type)
    }
    fn validation_type(&self, field_type: &str) -> Option<&'static str> {
        schema::storage_type(field_type)
    }
    fn intrinsic_options(&self, field_type: &str) -> Option<IntrinsicOptions> {
        schema::options(field_type)
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(Status::invalid_argument(
                "Enable inventory valuation in an individual profile",
            ));
        }
        Ok(())
    }

    async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if tables::EDITABLE.contains(&input.table.table_name) {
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

        Ok(None)
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        configuration::lock(tx, schema_id).await?;
        let history: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM inventory_operations WHERE schema_id = $1)
                 OR EXISTS (SELECT 1 FROM inventory_pools WHERE schema_id = $1)",
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if history {
            return Err(Status::failed_precondition(
                "The profile contains retained inventory history and cannot be deleted",
            ));
        }
        for name in [
            tables::ACCOUNTING_RULE_REVISIONS,
            tables::ACCOUNTING_RULES,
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
}

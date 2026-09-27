use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, IntrinsicOptions,
    ModuleContext, RowContext, RowInput, RowPhase,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;
use crate::table_definition::managed_table::ManagedColumnDefinition;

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
        super::documents::lock_source(tx, input.table.schema_id, input.table.table_definition_id).await?;
        Ok(None)
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        configuration::row(tx, phase, context).await?;
        super::quantity_target::guard_row(tx, phase, context).await?;
        super::documents::row(tx, phase, context).await?;
        Ok(None)
    }

    async fn column_restrictions(
        &self,
        connection: &mut PgConnection,
        table_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        Ok(referenced_columns(connection, table_id).await?.into_iter().map(|id| (id, ColumnRestrictions {
            remove_error: Some("Inventory valuation references this column; resolve the binding or retained history before removal"),
            ..Default::default()
        })).collect())
    }

    async fn remove_columns(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        physicals: &[&str],
    ) -> Result<(), Status> {
        let referenced = referenced_columns(&mut **tx, table_id).await?;
        let used: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_definition_columns WHERE table_definition_id = $1 AND id = ANY($2) AND physical_name = ANY($3))",
        ).bind(table_id).bind(&referenced).bind(physicals).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if used {
            return Err(Status::failed_precondition(
                "Inventory valuation references a selected column",
            ));
        }
        Ok(())
    }

    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        _columns: &[ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        let Some(table_id) = table.table_definition_id else {
            return Ok(());
        };
        if phase == DefinitionPhase::BeforeDelete {
            let used: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM inventory_bindings WHERE source_table_id = $1 OR header_table_id = $1)
                     OR EXISTS (SELECT 1 FROM inventory_pools WHERE item_table_id = $1)
                     OR EXISTS (SELECT 1 FROM inventory_events WHERE source_table_id = $1)
                     OR EXISTS (SELECT 1 FROM inventory_quantity_targets WHERE target_table_id = $1)
                     OR EXISTS (SELECT 1 FROM inventory_document_allocations WHERE source_table_id = $1)
                     OR EXISTS (SELECT 1 FROM inventory_quantity_targets WHERE location_key::JSONB #>> '{value,table_id}' = $1::TEXT)
                     OR EXISTS (SELECT 1 FROM inventory_bindings binding
                         JOIN table_definition_links link ON link.column_id = ANY(ARRAY[
                             binding.item_column_id, binding.location_column_id, binding.destination_column_id, binding.original_column_id])
                         WHERE link.linked_table_id = $1)",
            ).bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used {
                return Err(Status::failed_precondition(
                    "This table is referenced by inventory configuration or retained valuation history",
                ));
            }
        }
        if phase == DefinitionPhase::AfterChange {
            super::quantity_target::validate_definition(tx, table_id).await?;
            let profiles: Vec<i64> = sqlx::query_scalar(
                "SELECT DISTINCT binding.schema_id FROM inventory_bindings binding
                 LEFT JOIN table_definition_links link ON link.column_id = ANY(ARRAY[
                     binding.item_column_id, binding.location_column_id, binding.destination_column_id, binding.original_column_id])
                 WHERE binding.deleted = FALSE AND (binding.source_table_id = $1 OR binding.header_table_id = $1 OR link.linked_table_id = $1)
                 ORDER BY binding.schema_id",
            ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
            for schema_id in profiles {
                configuration::lock(tx, schema_id).await?;
                let settings = configuration::Settings::load(&mut **tx, schema_id).await?;
                configuration::validate_bindings(&mut **tx, &settings).await?;
            }
        }
        Ok(())
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        configuration::lock(tx, context.schema_id).await?;
        let used: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE AND enabled = TRUE)
                 OR EXISTS (SELECT 1 FROM inventory_operations WHERE schema_id = $1)
                 OR EXISTS (SELECT 1 FROM inventory_pools WHERE schema_id = $1)",
        ).bind(context.schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if used {
            return Err(Status::failed_precondition(
                "Disable inventory bindings first; profiles with retained inventory history must keep valuation enabled",
            ));
        }
        Ok(())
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

async fn referenced_columns(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar(
        "SELECT column_meta.id FROM table_definition_columns column_meta
         WHERE column_meta.table_definition_id = $1 AND (
             EXISTS (SELECT 1 FROM inventory_bindings binding WHERE column_meta.id = ANY(ARRAY[
                 binding.header_link_column_id, binding.item_column_id, binding.quantity_column_id, binding.date_column_id,
                 binding.location_column_id, binding.destination_column_id, binding.amount_column_id,
                 binding.original_column_id, binding.posting_column_id, binding.ownership_column_id,
                 binding.provisional_column_id, binding.estimate_reason_column_id, binding.estimate_date_column_id, binding.accounting_date_column_id]))
             OR EXISTS (SELECT 1 FROM inventory_quantity_targets WHERE target_column_id = column_meta.id)
         ) ORDER BY column_meta.id",
    ).bind(table_id).fetch_all(connection).await.map_err(crate::error::internal)
}

use common::field_type::FieldType;
mod configuration;
#[cfg(test)]
mod e2e_tests;
pub mod grpc;
mod mapping;
mod model;
mod storage;
mod sync;
mod tables;
mod transport;
pub mod worker;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, IntrinsicOptions,
    ModuleContext, RowContext, RowPhase,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) const ID: &str = "eshop";
#[derive(Clone, Copy)]
pub(crate) struct EshopCapability;

impl Capability for EshopCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        ID
    }
    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/eshop"))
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
        tables::COLUMN_TYPES
    }
    fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        tables::storage_type(field_type)
    }
    fn validation_type(&self, field_type: &FieldType) -> Option<Storage> {
        tables::storage_type(field_type)
    }
    fn intrinsic_options(&self, field_type: &FieldType) -> Option<IntrinsicOptions> {
        tables::intrinsic_options(field_type)
    }
    fn storage_error(&self, error: &sqlx::Error, _state: Option<&()>) -> Option<Status> {
        let error = error.as_database_error()?;
        if error.code().as_deref() != Some("23505") {
            return None;
        }
        let message = match error.constraint()? {
            "eshop_binding_resource" => "This shop resource is already bound",
            "eshop_binding_table" => "This ERP table is already bound to a shop resource",
            "eshop_binding_field_name" => "This shop field is already mapped in the binding",
            "eshop_binding_field_column" => "This ERP column is already mapped in the binding",
            _ => return None,
        };
        Some(Status::already_exists(message))
    }
    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(Status::invalid_argument(
                "Eshop connections belong to a profile",
            ));
        }
        Ok(())
    }
    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        let Some(table_id) = table.table_definition_id else {
            return Ok(());
        };
        if phase != DefinitionPhase::BeforeDelete {
            return Ok(());
        }
        let used: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM shop_links WHERE table_id = $1)
                 OR EXISTS (SELECT 1 FROM shop_syncs WHERE table_id = $1)
                 OR EXISTS (SELECT 1 FROM eshop_outbox WHERE table_id = $1)",
        )
        .bind(table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if used {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-table-deletion-shop",
            ));
        }
        Ok(())
    }
    /// Binding and field rows are checked against the shop's manifest. A
    /// saved row bound to the shop is marked for sending in the same
    /// transaction; the background sender is notified when it commits. The
    /// save itself never waits for the shop.
    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        configuration::row(tx, phase, context).await?;
        if phase != RowPhase::AfterWrite {
            return Ok(None);
        }
        let Some(row) = context.record_id else {
            return Ok(None);
        };
        let resource: Option<String> = sqlx::query_scalar(
            "SELECT resource FROM shop_links WHERE schema_id = $1 AND table_id = $2 AND enabled AND NOT deleted",
        )
        .bind(context.table.schema_id)
        .bind(context.table.table_definition_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if let Some(resource) = resource {
            sync::mark(
                &mut *tx,
                context.table.schema_id,
                context.table.table_definition_id,
                row,
                &resource,
                context.actor_id,
            )
            .await?;
        }
        Ok(None)
    }

    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let columns: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT f.column_id FROM shop_fields f JOIN shop_links b ON b.id = f.binding_id
             WHERE b.table_id = $1 AND NOT f.deleted AND NOT b.deleted",
        )
        .bind(table)
        .fetch_all(connection)
        .await
        .map_err(crate::error::internal)?;
        let restrictions = columns
            .into_iter()
            .map(|column| {
                (
                    column,
                    ColumnRestrictions {
                        remove_error: Some("This column is used by an eshop binding"),
                        ..Default::default()
                    },
                )
            })
            .collect();
        Ok(restrictions)
    }
}

#[cfg(test)]
mod e2e_tests;
pub mod grpc;
mod mapping;
mod model;
mod storage;
mod sync;
mod transport;
pub mod worker;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, ModuleContext, RowContext, RowPhase,
};
use crate::catalog::module_tables::exposure::ExposedTable;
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
        vec![
            ExposedTable::shared("eshop_connections")
                .columns(["endpoint", "instance_id", "cursor"])
                .display_by("endpoint"),
            ExposedTable::shared("eshop_bindings")
                .columns(["resource", "table_id", "fields"])
                .display_by("resource"),
            ExposedTable::shared("eshop_records")
                .columns([
                    "resource",
                    "shop_key",
                    "table_id",
                    "row_id",
                    "shop_revision",
                ])
                .display_by("shop_key"),
        ]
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
    /// A saved row bound to the shop is marked for sending in the same
    /// transaction; the background sender is notified when it commits. The
    /// save itself never waits for the shop.
    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if phase != RowPhase::AfterWrite {
            return Ok(None);
        }
        let Some(row) = context.record_id else {
            return Ok(None);
        };
        let resource: Option<String> = sqlx::query_scalar(
            "SELECT resource FROM eshop_bindings WHERE schema_id = $1 AND table_id = $2",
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
        let fields: Vec<serde_json::Value> =
            sqlx::query_scalar("SELECT fields FROM eshop_bindings WHERE table_id = $1")
                .bind(table)
                .fetch_all(connection)
                .await
                .map_err(crate::error::internal)?;
        let mut restrictions = Vec::new();
        for fields in fields {
            let fields: Vec<common::proto::komp_ac::eshop::FieldBinding> =
                serde_json::from_value(fields).map_err(crate::error::internal)?;
            for field in fields {
                restrictions.push((
                    model::number(&field.column_id)?,
                    ColumnRestrictions {
                        remove_error: Some("This column is used by an eshop binding"),
                        ..Default::default()
                    },
                ));
            }
        }
        Ok(restrictions)
    }
}

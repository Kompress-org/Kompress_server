mod model;
mod transport;
mod storage;
mod mapping;
mod sync;
pub mod grpc;

use crate::capabilities::contracts::{Capability, ColumnRestrictions, ModuleContext};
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

    fn id(&self) -> &'static str { ID }
    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/eshop"))
    }
    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared("eshop_connections").columns(["endpoint", "instance_id", "cursor"]).display_by("endpoint"),
            ExposedTable::shared("eshop_bindings").columns(["resource", "table_id", "fields"]).display_by("resource"),
            ExposedTable::shared("eshop_records").columns(["resource", "shop_key", "table_id", "row_id", "shop_revision"]).display_by("shop_key"),
        ]
    }
    async fn activate(&self, _tx: &mut Transaction<'_, Postgres>, context: ModuleContext<'_>) -> Result<(), Status> {
        if context.global { return Err(Status::invalid_argument("Eshop connections belong to a profile")); }
        Ok(())
    }
    async fn column_restrictions(&self, connection: &mut sqlx::PgConnection, table: i64) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let fields: Vec<serde_json::Value> = sqlx::query_scalar("SELECT fields FROM eshop_bindings WHERE table_id = $1")
            .bind(table).fetch_all(connection).await.map_err(crate::error::internal)?;
        let mut restrictions = Vec::new();
        for fields in fields {
            let fields: Vec<common::proto::komp_ac::eshop::FieldBinding> = serde_json::from_value(fields).map_err(crate::error::internal)?;
            for field in fields {
                restrictions.push((model::number(&field.column_id)?, ColumnRestrictions {
                    remove_error: Some("This column is used by an eshop binding"), ..Default::default()
                }));
            }
        }
        Ok(restrictions)
    }
}

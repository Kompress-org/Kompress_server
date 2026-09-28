pub mod grpc;
mod integrations;
mod model;
mod storage;

use crate::capabilities::contracts::{Capability, ModuleContext};
use crate::catalog::module_tables::exposure::ExposedTable;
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
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        ID
    }
    fn retain_rows_on_deactivation(&self) -> bool {
        true
    }
    fn profile_migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./src/modules/sales/migrations"))
    }
    fn tables(&self) -> Vec<ExposedTable> {
        ["sales_quotes", "sales_orders"]
            .into_iter()
            .map(|name| {
                ExposedTable::profile(name)
                    .columns(["number", "customer"])
                    .display_by("number")
            })
            .collect()
    }
    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(Status::invalid_argument(
                "Sales belongs to an individual profile",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

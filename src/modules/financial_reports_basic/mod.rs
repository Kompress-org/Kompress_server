mod trial_balance;

pub use trial_balance::get_trial_balance;

use crate::capabilities::contracts::{Capability, DataExportId, ModuleContext};
use sqlx::{Postgres, Transaction};
use tonic::Status;

const REQUESTED_DATA: &[DataExportId] = &[crate::modules::accounting::data_exports::PERIOD_BALANCES.id()];

#[derive(Clone, Copy)]
pub(crate) struct ReportsCapability;

impl Capability for ReportsCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        "financial_reports_basic"
    }

    fn requested_data(&self) -> &'static [DataExportId] {
        REQUESTED_DATA
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(Status::invalid_argument(
                "Financial reports belong to an individual profile",
            ));
        }
        Ok(())
    }
}

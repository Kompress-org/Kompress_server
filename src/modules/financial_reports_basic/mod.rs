pub mod grpc;
mod statements;
mod trial_balance;

pub use trial_balance::get_trial_balance;

use crate::capabilities::contracts::{Capability, DataExportId, ModuleContext, TableGroup};
use sqlx::{Postgres, Transaction};
use tonic::Status;

const REQUESTED_DATA: &[DataExportId] = &[
    crate::modules::accounting::data_exports::PERIOD_BALANCES.id(),
    crate::modules::accounting::data_exports::REPORT_ACCOUNT_METADATA.id(),
    crate::modules::accounting::data_exports::REPORT_CLOSING_ACTIVITY.id(),
];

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

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Financial reports",
            &[("sk", "Finančné výkazy"), ("cs", "Finanční výkazy"), ("hu", "Pénzügyi jelentések")],
        )
    }

    fn requested_data(&self) -> &'static [DataExportId] {
        REQUESTED_DATA
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!(
            "./migrations/modules/financial_reports_basic"
        ))
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-6bbde40bbfc4",
            ));
        }
        Ok(())
    }

    /// Finalized reports outlive everything else in the profile.
    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        let finalized: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM financial_report_snapshots WHERE schema_id = $1) AS "exists!""#,
            schema_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if finalized {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-6fe34540e76a",
            ));
        }
        Ok(())
    }
}

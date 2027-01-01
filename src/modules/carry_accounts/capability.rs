use crate::capabilities::contracts::{
    Capability, ModuleContext, RowContext, RowInput, RowMutation, RowPhase, SystemAccess, SystemTablePolicy,
    TableGroup,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::catalog::module_tables::reservation::{PrivateTable, Reservation};
use common::proto::kompress::table_definition::ModuleRole;
use sqlx::{Postgres, Transaction};
use tonic::Status;

#[derive(Clone, Copy)]
pub(crate) enum CarryAccountsCapability {
    Basic,
    Exact,
}
const REQUESTED_DATA: &[crate::capabilities::contracts::DataExportId] =
    &[crate::modules::accounting::data_exports::PERIOD_BALANCES.id()];
const PRIVATE_TABLES: &[PrivateTable] = &[
    PrivateTable { relation: "carry_account_rows", reservation: Reservation::Reserved },
];
const EDITABLE: &[&str] = &["carry_account_settings", "carry_account_rules", "carry_account_closing_rules"];
const POLICIES: &[SystemTablePolicy] = &[
    SystemTablePolicy {
        name: "carry_account_closing_rules",
        blocks_deactivation: true,
        access: SystemAccess::Editable,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        name: "carry_account_runs",
        blocks_deactivation: true,
        access: SystemAccess::Locked,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        name: "carry_account_settings",
        blocks_deactivation: true,
        access: SystemAccess::Editable,
        write_error: None,
        delete_error: None,
    },
    SystemTablePolicy {
        name: "carry_account_rules",
        blocks_deactivation: true,
        access: SystemAccess::Editable,
        write_error: None,
        delete_error: None,
    },
];
impl Capability for CarryAccountsCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();
    fn id(&self) -> &'static str {
        match self {
            Self::Basic => "carry_basic",
            Self::Exact => "carry_exact",
        }
    }
    fn table_group(&self) -> TableGroup {
        super::TABLE_GROUP
    }
    fn exclusive_roles(&self) -> &'static [ModuleRole] {
        &[ModuleRole::YearCarry]
    }
    fn requested_data(&self) -> &'static [crate::capabilities::contracts::DataExportId] {
        REQUESTED_DATA
    }
    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/carry_accounts"))
    }
    fn private_tables(&self) -> &'static [PrivateTable] {
        PRIVATE_TABLES
    }
    fn row_write_tables(&self) -> &'static [&'static str] {
        EDITABLE
    }
    fn system_tables(&self) -> &'static [SystemTablePolicy] {
        POLICIES
    }
    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared("carry_account_settings")
                .columns([
                    "target_period_id",
                    "closing_account",
                    "opening_account",
                    "root_level",
                    "allow_partial_roots",
                    "conversion_rate",
                    "conversion_reason",
                ])
                .catalog_managed()
                .display_by("target_period_id"),
            ExposedTable::shared("carry_account_closing_rules")
                .columns(["settings_id", "account_number", "account_type", "action"])
                .catalog_managed()
                .display_columns(["account_number", "account_type", "action"]),
            ExposedTable::shared("carry_account_rules")
                .columns(["settings_id", "source_root", "target_root"])
                .catalog_managed()
                .display_columns(["source_root", "target_root"]),
            ExposedTable::shared("carry_account_runs")
                .columns([
                    "source_schema_id",
                    "target_period_id",
                    "source_period_id",
                    "settings_snapshot",
                    "preview_snapshot",
                    "created_by",
                    "reversed_at",
                ])
                .display_by("target_period_id"),
        ]
    }
    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-1198f9b7219a"));
        }
        Ok(())
    }
    async fn row_input(
        &self,
        _connection: &mut sqlx::PgConnection,
        input: &mut RowInput<'_, ()>,
    ) -> Result<(), Status> {
        if input.table.table_name == "carry_account_settings" && input.mutation == RowMutation::Insert {
            input.data.entry("allow_partial_roots".into())
                .or_insert(crate::catalog::shared::cell::Cell::Boolean(false));
        }
        Ok(())
    }
    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if EDITABLE.contains(&context.table.table_name) {
            super::settings::row(tx, phase, context.table.table_name, context.table.schema_id, context.actor_id).await?;
        }
        Ok(None)
    }
}

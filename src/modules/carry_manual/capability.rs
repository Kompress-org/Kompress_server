use super::{metadata, rules, schema, tables};
use crate::capabilities::RowInput;
use crate::capabilities::contracts::{
    Capability, IntrinsicOptions, ModuleContext, RowContext, RowPhase, TableGroup,
};
use crate::column_types::storage::Storage;
use common::field_type::FieldType;
use sqlx::{Postgres, Transaction};
use tonic::Status;

#[derive(Clone, Copy)]
pub(crate) struct CarryManualCapability;

const REQUESTED_DATA: &[crate::capabilities::contracts::DataExportId] =
    &[crate::modules::accounting::data_exports::PERIOD_BALANCES.id()];

impl Capability for CarryManualCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        super::ID
    }

    fn table_group(&self) -> TableGroup {
        crate::modules::carry_accounts::TABLE_GROUP
    }
    fn exclusive_roles(&self) -> &'static [common::proto::kompress::table_definition::ModuleRole] {
        &[common::proto::kompress::table_definition::ModuleRole::YearCarry]
    }
    fn requested_data(&self) -> &'static [crate::capabilities::contracts::DataExportId] {
        REQUESTED_DATA
    }
    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/carry_manual"))
    }
    fn tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        tables::declarations()
    }
    fn reserved_tables(&self) -> &'static [&'static str] {
        tables::ALL
    }
    fn row_write_tables(&self) -> &'static [&'static str] {
        &rules::TABLES
    }
    fn system_tables(&self) -> &'static [crate::capabilities::contracts::SystemTablePolicy] {
        metadata::SYSTEM_TABLES
    }
    fn column_types(&self) -> &'static [crate::column_types::registry::ColumnTypeSpec] {
        schema::COLUMN_TYPES
    }
    fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        let FieldType::Accounting(kind) = field_type else {
            return None;
        };
        rules::enum_values(*kind).map(|_| Storage::Text)
    }
    fn intrinsic_options(&self, field_type: &FieldType) -> Option<IntrinsicOptions> {
        let FieldType::Accounting(kind) = field_type else {
            return None;
        };
        Some(IntrinsicOptions {
            values: rules::enum_values(*kind)?,
            case_insensitive: false,
        })
    }
    fn column_presentation(
        &self,
        context: &crate::capabilities::contracts::ColumnPresentationContext<'_>,
    ) -> crate::capabilities::contracts::ColumnPresentation {
        crate::capabilities::contracts::ColumnPresentation {
            read_only: context.table_name == rules::ALLOCATIONS,
            ..Default::default()
        }
    }
    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-fb775e358e52"));
        }
        Ok(())
    }
    async fn row_input(
        &self,
        connection: &mut sqlx::PgConnection,
        input: &mut RowInput<'_, Self::RowOptions>,
    ) -> Result<(), Status> {
        if rules::TABLES.contains(&input.table.table_name) {
            rules::row_input(
                connection,
                input.table.table_name,
                input.table.schema_id,
                input.mutation,
                input.data,
            )
            .await?;
        }
        Ok(())
    }
    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, Self::RowOptions>,
    ) -> Result<Option<()>, Status> {
        if rules::TABLES.contains(&context.table.table_name) {
            rules::row(tx, phase, context).await?;
        }
        Ok(None)
    }
}

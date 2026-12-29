use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{Capability, ModuleContext, RowContext, RowMutation, RowPhase, TableGroup};
use crate::catalog::module_tables::exposure::ExposedTable;

#[derive(Clone, Copy)]
pub(crate) struct EinvoicingCapability;

impl Capability for EinvoicingCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = super::blueprint::EinvoicingBlueprint;

    fn id(&self) -> &'static str {
        super::ID
    }

    fn required_modules(&self) -> &'static [&'static str] {
        &[crate::modules::legal_archive::ID]
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "E-invoicing",
            &[("sk", "eFaktúra"), ("cs", "E-faktura"), ("hu", "E-számla")],
        )
    }

    fn column_types(&self) -> &'static [crate::column_types::registry::ColumnTypeSpec] {
        super::schema::COLUMN_TYPES
    }

    fn storage_type(&self, field_type: &common::field_type::FieldType) -> Option<crate::column_types::storage::Storage> {
        (*field_type == common::field_type::FieldType::EinvoiceStatus)
            .then_some(crate::column_types::storage::Storage::Text)
    }

    fn validation_type(&self, field_type: &common::field_type::FieldType) -> Option<crate::column_types::storage::Storage> {
        self.storage_type(field_type)
    }

    fn validate_declarations(&self, columns: &[crate::table_definition::models::ColumnDeclaration]) -> Result<(), Status> {
        for column in columns {
            if column.field_type == common::field_type::FieldType::EinvoiceStatus && (column.required || column.unique) {
                return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-status-required"));
            }
        }
        Ok(())
    }

    async fn review_display_columns(
        &self,
        connection: &mut sqlx::PgConnection,
        table: i64,
    ) -> Result<Vec<i64>, Status> {
        super::received::display_columns(connection, table).await
    }

    async fn record_warnings(
        &self,
        connection: &mut sqlx::PgConnection,
        role: &str,
        table: i64,
        ids: &[i64],
    ) -> Result<Vec<(i64, common::proto::kompress::common::RecordWarning)>, Status> {
        super::received::warnings(connection, role, table, ids).await
    }

    async fn packed_rows(
        &self,
        connection: &mut sqlx::PgConnection,
        table: i64,
        ids: &[i64],
    ) -> Result<Vec<i64>, Status> {
        super::checklist::packed(connection, table, ids).await
    }

    async fn recheck_warnings(
        &self,
        db: &crate::db::DatabaseContext,
        role: &str,
        table: i64,
        id: i64,
    ) -> Result<Vec<common::proto::kompress::common::RecordWarning>, Status> {
        super::postman::inbox::warnings::recheck(db, role, table, id).await
    }

    async fn row_input(
        &self,
        _connection: &mut sqlx::PgConnection,
        input: &mut crate::capabilities::RowInput<'_, ()>,
    ) -> Result<(), Status> {
        if input.columns.iter().any(|column| {
            column.field_type == common::field_type::FieldType::EinvoiceStatus
                && input.data.contains_key(&column.name)
        }) {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-status-readonly"));
        }
        Ok(())
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if phase == RowPhase::AfterWrite && context.mutation == RowMutation::Update && !context.result_refresh {
            super::warehouse::guard_change(tx, context).await?;
        }
        Ok(None)
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/einvoicing"))
    }

    /// Only inbox metadata is exposed. The original XML stays in the API.
    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared(super::RECEIVED_TABLE)
                .in_global_scope()
                .columns([
                    "channel_id",
                    "provider_document_id",
                    "xml_sha256",
                    "import_error",
                    "archive_id",
                    "received_at",
                    "settled_at",
                ])
                .display_by("provider_document_id")
                .created_at("received_at"),
        ]
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        &[super::RECEIVED_TABLE]
    }

    async fn issued_tables(
        &self,
        connection: &mut sqlx::PgConnection,
    ) -> Result<crate::capabilities::contracts::IssuedTables, Status> {
        super::printed::tables(connection).await
    }

    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(super::blueprint::EinvoicingBlueprint)
    }

    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::ProfileCopyPhase,
        context: &crate::capabilities::contracts::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        super::blueprint::copy(tx, phase, context).await
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        let used: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM einvoicing_channels WHERE schema_id = $1) AS "exists!""#,
            context.schema_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if used {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-4b9d2f7e1a35",
            ));
        }
        Ok(())
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        sqlx::query!("DELETE FROM einvoicing_channels WHERE schema_id = $1", schema_id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        Ok(())
    }
}

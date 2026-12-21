use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, ModuleContext,
};
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::table_definition::managed_table::ManagedColumnDefinition;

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

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/einvoicing"))
    }

    /// The inbox, where the XML stays in the API, and the received tables.
    fn tables(&self) -> Vec<ExposedTable> {
        vec![
            ExposedTable::shared(super::RECEIVED_TABLE)
                .columns([
                    "channel_id",
                    "provider_document_id",
                    "xml_sha256",
                    "review_status",
                    "review_error",
                    "rejection_reason",
                    "decided_at",
                    "journal_id",
                    "journaled_at",
                    "archive_id",
                    "received_at",
                    "settled_at",
                ])
                .display_by("provider_document_id")
                .created_at("received_at"),
        ]
        .into_iter()
        .chain(super::received::declarations())
        .collect()
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        super::received::RESERVED
    }

    /// The received tables take rows through the catalog only while the
    /// module is on.
    fn row_write_tables(&self) -> &'static [&'static str] {
        &super::received::RESERVED[1..]
    }

    fn storage_error(
        &self,
        error: &sqlx::Error,
        _state: Option<&Self::WriteState>,
    ) -> Option<Status> {
        let error = error.as_database_error()?;
        (error.code().as_deref() == Some("23505")
            && error.constraint() == Some(super::received::DOCUMENT_KEY))
        .then(|| {
            crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-27d1d4b6dceb",
            )
        })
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

    async fn column_restrictions(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let ids = super::source::used_columns(connection, table_definition_id).await?;
        Ok(ids
            .into_iter()
            .map(|id| {
                (id, ColumnRestrictions { remove_error: Some("server-invoice-source-column"), ..Default::default() })
            })
            .collect())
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
        if phase == DefinitionPhase::BeforeDelete && super::source::uses_table(tx, table_id).await? {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-invoice-source-table",
            ));
        }
        Ok(())
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7c3e9a1d5b26",
            ));
        }
        Ok(())
    }

    async fn enabled(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        super::received::install(tx, context).await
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
        // Mapped columns are protected only while the module is on.
        if super::source::exist(tx, context.schema_id).await? {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-invoice-source-active",
            ));
        }
        Ok(())
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        sqlx::query!("DELETE FROM einvoicing_sources WHERE schema_id = $1", schema_id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        sqlx::query!("DELETE FROM einvoicing_channels WHERE schema_id = $1", schema_id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        Ok(())
    }
}

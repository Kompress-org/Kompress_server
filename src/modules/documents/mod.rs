pub(crate) mod tables;
pub mod template;

use crate::capabilities::contracts::{
    Capability, DefinitionContext, DefinitionPhase, ModuleContext, ProfileCopyContext,
    ProfileCopyPhase, RowContext, RowPhase, TableGroup,
};
use crate::documents::{ID, lifecycle};
use sqlx::{Postgres, Transaction};
use tonic::Status;

#[derive(Clone, Copy)]
pub(crate) struct DocumentsCapability;

impl Capability for DocumentsCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = crate::documents::blueprint::DocumentBlueprint;

    fn id(&self) -> &'static str {
        ID
    }

    fn table_group(&self) -> TableGroup {
        crate::documents::tables::TABLE_GROUP
    }
    fn tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        tables::declarations()
    }
    fn system_tables(&self) -> &'static [crate::capabilities::contracts::SystemTablePolicy] {
        crate::documents::tables::SYSTEM_TABLES
    }
    fn global_tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        crate::documents::tables::global_declarations()
    }
    fn private_tables(&self) -> &'static [crate::catalog::module_tables::reservation::PrivateTable] {
        crate::documents::tables::PRIVATE_TABLES
    }
    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/documents"))
    }
    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(crate::documents::blueprint::DocumentBlueprint)
    }
    async fn activate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        lifecycle::activate(tx, context).await
    }
    async fn bootstrap(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        self.activate(tx, context).await
    }
    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        lifecycle::before_table_delete(tx, phase, table).await?;
        lifecycle::before_table_rename(tx, phase, table).await
    }
    async fn remove_columns(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_definition_id: i64,
        physicals: &[&str],
    ) -> Result<(), Status> {
        lifecycle::guard_column_removal(tx, table_definition_id, physicals).await
    }
    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        lifecycle::validate_deactivation(tx, context).await
    }
    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        lifecycle::delete_profile(tx, schema_id).await
    }
    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: ProfileCopyPhase,
        context: &ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        lifecycle::copy(tx, phase, context).await
    }
    async fn reserved_postings(
        &self,
        db: &mut sqlx::PgConnection,
        schema: i64,
    ) -> Result<Vec<(i64, String)>, Status> {
        crate::documents::issue::reserved_postings(db, schema).await
    }
    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if phase == RowPhase::AfterWrite && context.record_id.is_some() {
            crate::documents::issue::guard_posting(tx, context).await?;
            crate::documents::autogenerate::row_written(tx, context).await?;
        }
        Ok(None)
    }
    fn validate_public_definition(
        &self,
        request: &crate::table_definition::models::TableDefinitionRequest,
    ) -> Result<(), Status> {
        lifecycle::validate_table_name(&request.table_name)
    }
    fn validate_table_rename(&self, name: &str) -> Result<(), Status> {
        lifecycle::validate_table_name(name)
    }
}

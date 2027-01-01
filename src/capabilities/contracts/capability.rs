use common::field_type::FieldType;
use std::collections::{BTreeSet, HashSet};

use crate::table_definition::models::{ColumnDeclaration, TableDefinitionRequest};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;

use super::{
    ColumnPolicy, ColumnRestrictions, DefinitionContext, ExpansionContext, IndexContext,
    IntrinsicOptions,
};
use super::{DefinitionPhase, OperationContext, RowContext, RowInput, RowPhase, RowResponse};
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use crate::table_definition::managed_table::ManagedColumnDefinition;
use crate::table_definition::models::{ColumnSemantics, ExpandedColumn};

/// A capability owns domain rules and storage. These hooks expose lifecycle
/// boundaries, not the server's entire application state. Implement only the
/// boundaries the domain needs. Database access is intentionally SQLx: module
/// storage can participate in the exact transaction used for ordinary records.
pub(crate) trait Capability {
    type ValueBinding: super::ValueBinding + 'static;
    type IndexProjection: super::IndexProjection + 'static;
    type PublicProjection: super::PublicProjection + 'static;
    type ProfileBlueprint: super::ProfileBlueprint;
    type DefinitionState;
    type WriteState;
    type WriteOutput;
    type RowOptions;

    fn id(&self) -> &'static str;
    fn table_group(&self) -> super::TableGroup;
    fn exclusive_roles(&self) -> &'static [common::proto::kompress::table_definition::ModuleRole] {
        &[]
    }

    fn guards_closed_periods(&self) -> bool {
        false
    }

    async fn ensure_dates_mutable(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _schema_id: i64,
        _dates: &BTreeSet<Option<jiff::civil::Date>>,
    ) -> Result<(), Status> {
        Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-period-provider"))
    }

    fn supports_inventory_accounting(&self) -> bool {
        false
    }

    async fn uses_inventory_binding(
        &self,
        _connection: &mut PgConnection,
        _schema_id: i64,
        _binding_id: i64,
    ) -> Result<bool, Status> {
        Ok(false)
    }

    fn authorize_inventory_accounting_read(
        &self,
        _role: &str,
        _profile: &str,
    ) -> Result<(), Status> {
        Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-4ea51197e5f9",
        ))
    }

    async fn inventory_accounting_currency(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _schema_id: i64,
    ) -> Result<String, Status> {
        Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-4ea51197e5f9",
        ))
    }

    async fn inventory_accounting_revisions(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _schema_id: i64,
    ) -> Result<Vec<(i64, i64, bool)>, Status> {
        Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-4ea51197e5f9",
        ))
    }
    fn exposed_data(&self) -> &'static [super::DataExport] {
        &[]
    }
    fn required_modules(&self) -> &'static [&'static str] {
        &[]
    }
    fn requested_data(&self) -> &'static [super::DataExportId] {
        &[]
    }
    fn tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        Vec::new()
    }

    fn global_tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        Vec::new()
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        None
    }

    /// Profile storage migrations run in the lifecycle transaction before module
    /// hooks. Unqualified SQL targets the profile schema; shared migrations must
    /// already be installed. Each profile tracks its own applied versions.
    fn profile_migrations(&self) -> Option<sqlx::migrate::Migrator> {
        None
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        Ok(())
    }

    /// Runs after [`activate`](Self::activate) and table registration when
    /// the module is switched on for a profile, by the user or by a blueprint
    /// import; never on a profile copy, which copies the module's state.
    /// Settings a module starts its users with are created here.
    async fn enabled(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn validate_deactivation(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        Ok(())
    }

    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        None
    }

    fn column_roles(&self) -> &'static [super::ColumnRole] {
        &[]
    }

    fn allows_system_column_alias(&self, _canonical_alias: &str) -> bool {
        false
    }

    async fn resolve_column_role(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _table_definition_id: i64,
        _role: super::ModuleColumnRole,
    ) -> Result<String, Status> {
        Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-11fc30dbc04e",
        ))
    }

    fn operations(&self) -> &'static [&'static str] {
        &[]
    }

    fn column_types(&self) -> &'static [ColumnTypeSpec] {
        &[]
    }

    fn storage_type(&self, _field_type: &FieldType) -> Option<Storage> {
        None
    }

    fn validation_type(&self, _field_type: &FieldType) -> Option<Storage> {
        None
    }

    fn intrinsic_options(&self, _field_type: &FieldType) -> Option<IntrinsicOptions> {
        None
    }

    fn validate_declarations(&self, _columns: &[ColumnDeclaration]) -> Result<(), Status> {
        Ok(())
    }

    fn expand_column(
        &self,
        _column: &ColumnDeclaration,
        _context: &mut ExpansionContext<'_>,
    ) -> Result<Option<Vec<ExpandedColumn>>, Status> {
        Ok(None)
    }

    fn definition_column_names(
        &self,
        _state: Option<&Self::DefinitionState>,
        _names: &mut HashSet<String>,
    ) {
    }

    fn column_policy(
        &self,
        _column: &ColumnDeclaration,
        _state: Option<&Self::DefinitionState>,
    ) -> Result<ColumnPolicy, Status> {
        Ok(ColumnPolicy::default())
    }

    fn indexes(&self, _context: &IndexContext<'_>) -> Result<Vec<String>, Status> {
        Ok(Vec::new())
    }

    /// Storage that is in no catalog, but whose name users must not take.
    fn private_tables(&self) -> &'static [crate::catalog::module_tables::reservation::PrivateTable] {
        &[]
    }

    fn row_write_tables(&self) -> &'static [&'static str] {
        &[]
    }

    fn system_tables(&self) -> &'static [super::SystemTablePolicy] {
        &[]
    }

    fn column_presentation(
        &self,
        _context: &super::ColumnPresentationContext<'_>,
    ) -> super::ColumnPresentation {
        super::ColumnPresentation::default()
    }

    /// Metadata is keyed by physical column identity; the platform maps it to
    /// public names only while constructing the response.
    async fn column_metadata(
        &self,
        _pool: &PgPool,
        _table_definition_ids: &[i64],
    ) -> Result<Vec<(i64, String, ColumnSemantics)>, Status> {
        Ok(Vec::new())
    }

    async fn column_restrictions(
        &self,
        _connection: &mut PgConnection,
        _table_definition_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        Ok(Vec::new())
    }

    async fn remove_columns(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _table_definition_id: i64,
        _physicals: &[&str],
    ) -> Result<(), Status> {
        Ok(())
    }

    fn validate_table_rename(&self, _new_name: &str) -> Result<(), Status> {
        Ok(())
    }

    fn uses_definition(&self, request: &TableDefinitionRequest) -> bool {
        request.columns.iter().any(|column| {
            self.column_types()
                .iter()
                .any(|spec| spec.describes(&column.field_type))
        })
    }

    fn prepare_definition(
        &self,
        _request: &mut TableDefinitionRequest,
        _global: bool,
    ) -> Result<Option<Self::DefinitionState>, Status> {
        Ok(None)
    }

    fn validate_public_definition(
        &self,
        _request: &TableDefinitionRequest,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn definition(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _phase: DefinitionPhase,
        _table: DefinitionContext<'_>,
        _columns: &[ManagedColumnDefinition],
        _state: Option<&Self::DefinitionState>,
    ) -> Result<(), Status> {
        Ok(())
    }

    /// Return true only after authorizing a module-owned search resource.
    /// False delegates to the platform's ordinary table READ permission.
    async fn authorize_structured_search(
        &self,
        _pool: &PgPool,
        _role: &str,
        _profile_name: &str,
        _canonical_table_name: &str,
    ) -> Result<bool, Status> {
        Ok(false)
    }

    fn search_text_column(&self, _canonical_table_name: &str) -> Option<&'static str> {
        None
    }

    async fn public_projections(
        &self,
        _pool: &PgPool,
        _context: &super::PublicProjectionContext<'_>,
    ) -> Result<Vec<Self::PublicProjection>, Status> {
        Ok(Vec::new())
    }

    async fn index_projections(
        &self,
        _connection: &mut PgConnection,
        _profile_name: &str,
        _table_definition_id: i64,
    ) -> Result<Vec<Self::IndexProjection>, Status> {
        Ok(Vec::new())
    }

    async fn value_bindings(
        &self,
        _connection: &mut PgConnection,
        _table_definition_id: i64,
    ) -> Result<Vec<Self::ValueBinding>, Status> {
        Ok(Vec::new())
    }

    async fn profile_copy(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _phase: super::ProfileCopyPhase,
        _context: &super::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn bootstrap(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _context: super::ModuleContext<'_>,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn delete_profile(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _schema_id: i64,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn row_input(
        &self,
        _connection: &mut PgConnection,
        _input: &mut RowInput<'_, Self::RowOptions>,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn row(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _phase: RowPhase,
        _context: &RowContext<'_, Self::RowOptions>,
    ) -> Result<Option<Self::WriteOutput>, Status> {
        Ok(None)
    }

    /// Stored posting values that only this module may set.
    async fn reserved_postings(
        &self,
        _connection: &mut PgConnection,
        _schema: i64,
    ) -> Result<Vec<(i64, String)>, Status> {
        Ok(Vec::new())
    }

    /// The table where a user can change the value held by this module's lock.
    async fn column_lock_source(
        &self,
        _connection: &mut PgConnection,
        _lock: &crate::tables_data::row_locks::RowLockRecord,
    ) -> Result<Option<i64>, Status> {
        Ok(None)
    }

    /// Where a user fills in the values this module's lock keeps blank.
    async fn column_lock_inputs(
        &self,
        _connection: &mut PgConnection,
        _lock: &crate::tables_data::row_locks::RowLockRecord,
    ) -> Result<Vec<crate::table_validation::calculated::InputSource>, Status> {
        Ok(Vec::new())
    }

    /// Suggested text columns for review labels when the table has no display columns.
    async fn review_display_columns(
        &self,
        _connection: &mut PgConnection,
        _table: i64,
    ) -> Result<Vec<i64>, Status> {
        Ok(Vec::new())
    }

    /// Which of these rows are not counted in single pieces, such as boxes. How
    /// many pieces that is only a person can tell.
    async fn packed_rows(
        &self,
        _connection: &mut PgConnection,
        _table: i64,
        _ids: &[i64],
    ) -> Result<Vec<i64>, Status> {
        Ok(Vec::new())
    }

    /// Which of these records the module lets nobody change, by its own rule for
    /// saves. A record can still be linked.
    async fn unchangeable_rows(
        &self,
        _connection: &mut PgConnection,
        _table: i64,
        _ids: &[i64],
    ) -> Result<Vec<i64>, Status> {
        Ok(Vec::new())
    }

    /// Advisory information for readable records, keyed by their source row.
    async fn record_warnings(
        &self,
        _connection: &mut PgConnection,
        _role: &str,
        _table: i64,
        _ids: &[i64],
    ) -> Result<Vec<(i64, common::proto::kompress::common::RecordWarning)>, Status> {
        Ok(Vec::new())
    }

    /// Asks where a record came from for its warnings again, right before a
    /// person takes it over. What it learns is saved for `record_warnings`.
    /// Only what stands in the way of asking is returned.
    async fn recheck_warnings(
        &self,
        _db: &crate::db::DatabaseContext,
        _role: &str,
        _table: i64,
        _id: i64,
    ) -> Result<Vec<common::proto::kompress::common::RecordWarning>, Status> {
        Ok(Vec::new())
    }

    /// Whether staged inserts in this table must raise record events before commit.
    async fn follows_import(
        &self,
        _connection: &mut PgConnection,
        _table: i64,
    ) -> Result<bool, Status> {
        Ok(false)
    }

    /// Physical columns for which the module needs a save after recalculation.
    async fn record_inputs(
        &self,
        _connection: &mut PgConnection,
        _columns: &BTreeSet<(i64, String)>,
    ) -> Result<Vec<(i64, String)>, Status> {
        Ok(Vec::new())
    }

    /// What the module makes by itself in one table, and which of `_rows` it made.
    async fn made_rows(
        &self,
        _connection: &mut PgConnection,
        _table: i64,
        _rows: &[i64],
    ) -> Result<super::MadeRows, Status> {
        Ok(super::MadeRows::default())
    }

    /// Shared tables that this module makes available for template attachments.
    async fn issued_tables(&self, _connection: &mut PgConnection) -> Result<super::IssuedTables, Status> {
        Ok(super::IssuedTables::default())
    }

    async fn record_event(
        &self,
        _tx: &mut crate::tables_data::operations::row_batch::TransactionScope<'_, '_>,
        _table: i64,
        _row: i64,
        _event: &mut super::RecordEvent<'_>,
    ) -> Result<(), Status> {
        Ok(())
    }

    /// The rows among `_ids` that the module holds as they are, so their results
    /// stop following the values they read. [`Self::row`] still refuses an edit.
    async fn held_rows(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _table: &super::TableContext<'_>,
        _ids: &[i64],
    ) -> Result<BTreeSet<i64>, Status> {
        Ok(BTreeSet::new())
    }

    /// Runs after every row hook and before the commit of record writes made
    /// with this module's row options. Row hooks that leave cross-row checks
    /// to the end of the writes make them here, so no commit can skip them.
    async fn rows_written(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _options: &Self::RowOptions,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn prepare_write(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _input: &mut RowInput<'_, Self::RowOptions>,
    ) -> Result<Option<Self::WriteState>, Status> {
        Ok(None)
    }

    fn storage_error(
        &self,
        _error: &sqlx::Error,
        _state: Option<&Self::WriteState>,
    ) -> Option<Status> {
        None
    }

    fn decorate_response(&self, _output: &Self::WriteOutput, _response: &mut RowResponse<'_>) {}

    async fn execute(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _context: &OperationContext<'_>,
        _operation: &str,
        _input: &serde_json::Value,
    ) -> Result<serde_json::Value, Status> {
        Err(crate::i18n::status(
            tonic::Code::Unimplemented,
            "server-9734c6f5a73f",
        ))
    }
}

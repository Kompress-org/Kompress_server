use std::collections::HashSet;

use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;

use super::{
    DefinitionPhase, ModuleDefinition, ModuleWriteState, ModuleWriteOutput, ModuleRowOptions, OperationContext, RowContext, RowInput, RowPhase, RowResponse,
};
use crate::table_definition::managed_table::ManagedColumnDefinition;
use crate::table_definition::models::{ColumnSemantics, ExpandedColumn};
use crate::column_types::registry::ColumnTypeSpec;
use super::{ColumnPolicy, ColumnRestrictions, DefinitionContext, ExpansionContext, IndexContext, IntrinsicOptions};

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
    fn tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> { Vec::new() }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        None
    }

    async fn activate(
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

    fn column_roles(&self) -> &'static [super::ColumnRole] { &[] }

    fn allows_system_column_alias(&self, _canonical_alias: &str) -> bool { false }

    async fn resolve_column_role(&self, _tx: &mut Transaction<'_, Postgres>, _table_definition_id: i64, _role: &str) -> Result<String, Status> {
        Err(Status::failed_precondition("Capability does not resolve column roles"))
    }

    fn operations(&self) -> &'static [&'static str] {
        &[]
    }

    fn column_types(&self) -> &'static [ColumnTypeSpec] {
        &[]
    }

    fn storage_type(&self, _field_type: &str) -> Option<&'static str> {
        None
    }

    fn validation_type(&self, _field_type: &str) -> Option<&'static str> {
        None
    }

    fn intrinsic_options(&self, _field_type: &str) -> Option<IntrinsicOptions> {
        None
    }

    fn decimal_type(&self, _field_type: &str) -> bool {
        false
    }

    fn column_semantics(&self, _field_type: &str) -> Option<ColumnSemantics> {
        None
    }

    fn validate_declarations(&self, _columns: &[ColumnDefinition]) -> Result<(), Status> {
        Ok(())
    }

    fn expand_column(
        &self,
        _column: &ColumnDefinition,
        _context: &mut ExpansionContext<'_>,
    ) -> Result<Option<Vec<ExpandedColumn>>, Status> {
        Ok(None)
    }

    fn definition_column_names(&self, _state: Option<&Self::DefinitionState>, _names: &mut HashSet<String>) {}

    fn column_policy(&self, _column: &ColumnDefinition, _state: Option<&Self::DefinitionState>) -> Result<ColumnPolicy, Status> {
        Ok(ColumnPolicy::default())
    }

    fn indexes(&self, _context: &IndexContext<'_>) -> Result<Vec<String>, Status> {
        Ok(Vec::new())
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        &[]
    }

    fn row_write_tables(&self) -> &'static [&'static str] { &[] }

    fn system_tables(&self) -> &'static [super::SystemTablePolicy] {
        &[]
    }

    fn column_presentation(&self, _context: &super::ColumnPresentationContext<'_>) -> super::ColumnPresentation {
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

    fn uses_definition(&self, request: &PostTableDefinitionRequest) -> bool {
        request.columns.iter().any(|column| {
            self.column_types().iter().any(|spec| spec.describes(&column.field_type))
        })
    }

    fn prepare_definition(
        &self,
        _request: &mut PostTableDefinitionRequest,
        _global: bool,
    ) -> Result<Option<Self::DefinitionState>, Status> {
        Ok(None)
    }

    fn validate_public_definition(&self, _request: &PostTableDefinitionRequest) -> Result<(), Status> {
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

    async fn bootstrap(&self, _tx: &mut Transaction<'_, Postgres>, _context: super::ModuleContext<'_>) -> Result<(), Status> {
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
        _pool: &PgPool,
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

    async fn prepare_write(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        _input: &mut RowInput<'_, Self::RowOptions>,
    ) -> Result<Option<Self::WriteState>, Status> {
        Ok(None)
    }

    fn storage_error(&self, _error: &sqlx::Error, _state: Option<&Self::WriteState>) -> Option<Status> {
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
        Err(Status::unimplemented("Operation is not implemented"))
    }
}

#[derive(Clone)]
pub(crate) struct CapabilityRegistry {
    pub(super) entries: Vec<super::module::Module>,
}

impl CapabilityRegistry {
    pub(crate) fn new(entries: Vec<super::module::Module>) -> Self {
        Self { entries }
    }

    pub(crate) fn ids(&self) -> Vec<&'static str> {
        self.entries.iter().map(|entry| entry.id()).collect()
    }

    pub(crate) fn migrations(&self) -> impl Iterator<Item = (&'static str, sqlx::migrate::Migrator)> + '_ {
        self.entries.iter().filter_map(|module| {
            module.migrations().map(|migrator| (module.migration_id(), migrator))
        })
    }

    pub(crate) fn contains(&self, id: &str) -> bool {
        self.entries.iter().any(|entry| entry.id() == id)
    }

    pub(crate) fn selected(&self, ids: &[String]) -> Result<Self, Status> {
        let mut unique = HashSet::new();
        for id in ids {
            if !unique.insert(id.as_str()) {
                return Err(Status::invalid_argument(format!("Duplicate module '{id}'")));
            }
            if !self.contains(id) {
                return Err(Status::failed_precondition(format!("Module '{id}' is not installed")));
            }
        }
        let selected = Self::new(self.entries.iter().copied().filter(|entry| unique.contains(entry.id())).collect());
        selected.validate()?;
        selected.validate_conversion_selection()?;
        selected.document_format()?;
        Ok(selected)
    }

    pub(crate) fn document_format(&self) -> Result<Option<crate::documents::DocumentFormat>, Status> {
        let mut formats = self.entries.iter().filter_map(|entry| entry.document_format());
        let format = formats.next();
        if formats.next().is_some() {
            return Err(Status::failed_precondition("Select at most one document module per profile"));
        }
        Ok(format)
    }

    fn validate_conversion_selection(&self) -> Result<(), Status> {
        if self.entries.iter().filter(|entry| entry.currency_conversion().is_some()).count() > 1 {
            return Err(Status::failed_precondition("Select only one currency-conversion module for this scope"));
        }
        Ok(())
    }

    pub(crate) fn currency_conversion(&self) -> Result<(&'static str, super::module::ModuleConversion), Status> {
        self.validate_conversion_selection()?;
        self.entries.iter().find_map(|entry| entry.currency_conversion().map(|provider| (entry.id(), provider)))
            .ok_or_else(|| Status::failed_precondition("No currency-conversion module is enabled for this profile"))
    }

    pub(super) fn blueprints(&self) -> impl Iterator<Item = super::module::ModuleBlueprint> + '_ {
        self.entries.iter().filter_map(|entry| entry.profile_blueprint())
    }

    /// Reject ambiguous dispatch before invoking any module. Order is explicit:
    /// cross-domain workflows should use named operations, not hidden hook order.
    pub(crate) fn validate(&self) -> Result<(), Status> {
        self.validate_profile_blueprint_owners()?;
        let mut ids = HashSet::new();
        let mut types = HashSet::new();
        let mut system_tables = HashSet::new();
        let mut column_roles = HashSet::new();
        for entry in &self.entries {
            if !valid_name(entry.id()) || !ids.insert(entry.id()) {
                return Err(Status::failed_precondition(
                    "Invalid or duplicate capability ID",
                ));
            }
            for table in entry.system_tables() {
                if !valid_name(table.name) || !system_tables.insert(table.name) {
                    return Err(Status::failed_precondition("Invalid or duplicate capability system table"));
                }
            }
            for role in entry.column_roles() {
                if !valid_name(role.name) || !column_roles.insert(role.name)
                    || !entry.column_types().iter().any(|spec| spec.describes(role.field_type)) {
                    return Err(Status::failed_precondition("Invalid or duplicate capability column role"));
                }
            }
            let mut operations = HashSet::new();
            for operation in entry.operations() {
                if !valid_name(operation) || !operations.insert(operation) {
                    return Err(Status::failed_precondition(
                        "Invalid or duplicate capability operation",
                    ));
                }
            }
            for spec in entry.column_types() {
                if !valid_name(spec.name) || !types.insert(spec.name)
                    || crate::column_types::registry::CORE_COLUMN_TYPES.iter().any(|core| core.name == spec.name)
                {
                    return Err(Status::failed_precondition("Invalid or duplicate capability column type"));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn column_types(&self) -> impl Iterator<Item = &'static ColumnTypeSpec> + '_ {
        self.entries.iter().flat_map(|entry| entry.column_types())
    }

    pub(crate) fn allows_system_column_alias(&self, canonical_alias: &str) -> bool {
        self.entries.iter().any(|entry| entry.allows_system_column_alias(canonical_alias))
    }

    pub(crate) fn column_role(&self, role: &str) -> Result<&'static super::ColumnRole, Status> {
        self.validate()?;
        self.entries.iter().flat_map(|entry| entry.column_roles()).find(|definition| definition.name == role)
            .ok_or_else(|| Status::invalid_argument(format!("Unknown column role '{role}'")))
    }

    pub(crate) fn storage_type(&self, field_type: &str) -> Option<&'static str> {
        self.entries.iter().find_map(|entry| entry.storage_type(field_type))
    }

    pub(crate) fn validation_type(&self, field_type: &str) -> Option<&'static str> {
        self.entries.iter().find_map(|entry| entry.validation_type(field_type))
    }

    pub(crate) fn intrinsic_options(&self, field_type: &str) -> Option<IntrinsicOptions> {
        self.entries.iter().find_map(|entry| entry.intrinsic_options(field_type))
    }

    pub(crate) fn decimal_type(&self, field_type: &str) -> bool {
        self.entries.iter().any(|entry| entry.decimal_type(field_type))
    }

    pub(crate) fn column_semantics(&self, field_type: &str) -> Option<ColumnSemantics> {
        self.entries.iter().find_map(|entry| entry.column_semantics(field_type))
    }

    pub(crate) fn require_modules(&self, ids: &[&str]) -> Result<(), Status> {
        for id in ids {
            if !self.contains(id) {
                return Err(Status::failed_precondition(format!("Module '{id}' is not enabled for this scope")));
            }
        }
        Ok(())
    }

    pub(crate) fn validate_row_options(&self, options: Option<&ModuleRowOptions>) -> Result<(), Status> {
        if let Some(options) = options {
            self.require_modules(&[options.module_id()])?;
        }
        Ok(())
    }

    pub(crate) fn definition_modules(&self, request: &PostTableDefinitionRequest) -> Vec<&'static str> {
        self.entries.iter().filter(|entry| entry.uses_definition(request)).map(|entry| entry.id()).collect()
    }

    pub(crate) fn validate_field_types<'b>(&self, field_types: impl IntoIterator<Item = &'b str>) -> Result<(), Status> {
        let installed = super::registry();
        for field_type in field_types {
            if let Some(owner) = installed.entries.iter().find(|entry| {
                entry.column_types().iter().any(|spec| spec.describes(field_type))
            }) {
                self.require_modules(&[owner.id()])?;
            }
        }
        Ok(())
    }

    pub(crate) fn validate_declarations(&self, columns: &[ColumnDefinition]) -> Result<(), Status> {
        self.validate()?;
        for column in columns {
            let installed = super::registry();
            if let Some(owner) = installed.entries.iter().find(|entry| entry.column_types().iter().any(|spec| spec.describes(&column.field_type))) {
                if !self.contains(owner.id()) {
                    return Err(Status::failed_precondition(format!("Module '{}' is not enabled for this scope", owner.id())));
                }
            }
        }
        for entry in &self.entries {
            entry.validate_declarations(columns)?;
        }
        Ok(())
    }

    pub(crate) fn expand_column(
        &self,
        column: &ColumnDefinition,
        context: &mut ExpansionContext<'_>,
    ) -> Result<Option<Vec<ExpandedColumn>>, Status> {
        for entry in &self.entries {
            if let Some(columns) = entry.expand_column(column, context)? {
                return Ok(Some(columns));
            }
        }
        Ok(None)
    }

    pub(crate) fn definition_column_names(&self, state: &[ModuleDefinition], names: &mut HashSet<String>) {
        for entry in state {
            entry.definition_column_names(names);
        }
    }

    pub(crate) fn column_policy(&self, column: &ColumnDefinition, state: Option<&[ModuleDefinition]>) -> Result<ColumnPolicy, Status> {
        let unprepared;
        let state = match state {
            Some(state) => state,
            None => {
                unprepared = self.entries.iter().map(|module| module.unprepared_definition()).collect::<Vec<_>>();
                &unprepared
            }
        };
        let mut policy = ColumnPolicy::default();
        for entry in state {
            let next = entry.column_policy(column)?;
            policy.required |= next.required;
            if let Some(name) = next.physical_name {
                if policy.physical_name.as_ref().is_some_and(|existing| existing != &name) {
                    return Err(Status::failed_precondition("Capabilities assigned conflicting physical column names"));
                }
                policy.physical_name = Some(name);
            }
        }
        Ok(policy)
    }

    pub(crate) fn indexes(&self, context: &IndexContext<'_>) -> Result<Vec<String>, Status> {
        let mut indexes = Vec::new();
        for entry in &self.entries {
            indexes.extend(entry.indexes(context)?);
        }
        Ok(indexes)
    }

    pub(crate) fn reserved_table(&self, canonical_name: &str) -> bool {
        self.entries.iter().any(|entry| entry.reserved_tables().contains(&canonical_name)
            || entry.system_tables().iter().any(|policy| policy.name == canonical_name))
    }

    pub(crate) fn system_table_policy(&self, table_name: &str) -> Option<&'static super::SystemTablePolicy> {
        let canonical = common::alias::canonical_table_name(table_name);
        self.entries.iter().flat_map(|entry| entry.system_tables()).find(|policy| policy.name == canonical)
    }

    pub(crate) fn column_presentation(&self, context: &super::ColumnPresentationContext<'_>) -> Result<super::ColumnPresentation, Status> {
        self.validate()?;
        let mut presentation = super::ColumnPresentation::default();
        presentation.read_only = super::registry().system_table_policy(context.table_name)
            .is_some_and(|policy| !policy.user_maintained);
        for entry in &self.entries {
            let next = entry.column_presentation(context);
            presentation.read_only |= next.read_only;
            if let Some(required) = next.required_capability {
                if presentation.required_capability.is_some_and(|current| current != required) {
                    return Err(Status::failed_precondition("Capabilities assigned conflicting column requirements"));
                }
                presentation.required_capability = Some(required);
            }
            if let Some(data_type) = next.data_type {
                if presentation.data_type.is_some_and(|current| current != data_type) {
                    return Err(Status::failed_precondition("Capabilities assigned conflicting public column types"));
                }
                presentation.data_type = Some(data_type);
            }
        }
        Ok(presentation)
    }

    pub(crate) fn column_visible(&self, context: &super::ColumnPresentationContext<'_>) -> Result<bool, Status> {
        let presentation = super::registry().column_presentation(context)?;
        Ok(match presentation.required_capability {
            None => true,
            Some(super::ColumnCapability::CurrencyConversion) => {
                self.entries.iter().any(|entry| entry.currency_conversion().is_some())
            }
        })
    }

    pub(crate) fn column_visibility(
        &self,
        table_name: &str,
        mappings: &[crate::catalog::shared::column_mapping::TableColumnMapping],
    ) -> Result<super::ColumnVisibility, Status> {
        self.validate()?;
        let mut visibility = super::ColumnVisibility::default();
        for mapping in mappings {
            if !self.column_visible(&super::ColumnPresentationContext {
                table_name,
                physical_name: &mapping.physical_name,
                public_name: &mapping.display_name,
                logical_type: Some(&mapping.field_type),
            })? {
                visibility.hide(&mapping.display_name);
            }
        }
        Ok(visibility)
    }

    pub(crate) async fn load_column_visibility(
        &self,
        pool: &PgPool,
        table_definition_id: i64,
        table_name: &str,
    ) -> Result<super::ColumnVisibility, Status> {
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
            pool, table_definition_id, &[],
        ).await.map_err(|error| crate::error::internal(format!("Failed to load column visibility: {error}")))?;
        self.column_visibility(table_name, &mappings)
    }

    pub(crate) fn validate_table_rename(&self, new_name: &str) -> Result<(), Status> {
        if super::registry().reserved_table(&common::alias::canonical_table_name(new_name)) {
            return Err(Status::invalid_argument("Table name is reserved for a module"));
        }
        for entry in &self.entries {
            entry.validate_table_rename(new_name)?;
        }
        Ok(())
    }

    pub(crate) fn validate_column_additions(&self, columns: &[ColumnDefinition]) -> Result<(), Status> {
        self.validate_declarations(columns)?;
        for column in columns {
            if self.column_types().any(|spec| spec.describes(&column.field_type) && spec.creation_only) {
                return Err(Status::invalid_argument(format!("{} must be selected when the table is created", column.field_type.to_ascii_uppercase())));
            }
            self.column_policy(column, None)?;
        }
        Ok(())
    }

    pub(crate) fn prepare_definition(
        &self,
        request: &mut PostTableDefinitionRequest,
        global: bool,
    ) -> Result<Vec<ModuleDefinition>, Status> {
        self.validate()?;
        let mut state = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            state.push(entry.prepare_definition(request, global)?);
        }
        Ok(state)
    }

    pub(crate) fn validate_public_definition(&self, request: &PostTableDefinitionRequest) -> Result<(), Status> {
        self.validate()?;
        for entry in &self.entries {
            entry.validate_public_definition(request)?;
        }
        Ok(())
    }

    pub(crate) fn search_text_column(&self, table_name: &str) -> Result<Option<&'static str>, Status> {
        self.validate()?;
        let canonical = common::alias::canonical_table_name(table_name);
        let mut column = None;
        for entry in &self.entries {
            if let Some(next) = entry.search_text_column(&canonical) {
                if column.is_some_and(|current| current != next) {
                    return Err(Status::failed_precondition("Capabilities assigned conflicting search text columns"));
                }
                column = Some(next);
            }
        }
        Ok(column)
    }

    pub(crate) fn storage_error(&self, error: &sqlx::Error, state: &[ModuleWriteState]) -> Option<Status> {
        state.iter().find_map(|entry| entry.storage_error(error))
    }

    pub(crate) fn decorate_response(&self, output: &[ModuleWriteOutput], response: &mut RowResponse<'_>) {
        for entry in output {
            entry.decorate_response(response);
        }
    }

    pub(crate) fn operation_owner(
        &self,
        capability: &str,
        operation: &str,
    ) -> Result<&'static str, Status> {
        self.validate()?;
        for entry in &self.entries {
            if entry.id() == capability {
                if !entry.operations().contains(&operation) {
                    return Err(Status::not_found("Unknown capability operation"));
                }
                return Ok(entry.id());
            }
        }
        Err(Status::not_found("Unknown capability"))
    }
}

impl CapabilityRegistry {
    pub(crate) fn row_options(&self, request: &super::RowOptionsRequest) -> Result<super::RowOptions, Status> {
        self.validate()?;
        if !self.contains(request.module_id()) {
            return Err(Status::failed_precondition("The module required by these row options is not enabled"));
        }
        Ok(request.prepare())
    }

    pub(crate) async fn resolve_column_role(&self, tx: &mut Transaction<'_, Postgres>, table_definition_id: i64, role: &str) -> Result<String, Status> {
        let selected = super::selection::for_table_on(&mut **tx, table_definition_id).await?;
        selected.column_role(role)?;
        for entry in &selected.entries {
            if entry.column_roles().iter().any(|definition| definition.name == role) {
                return entry.resolve_column_role(tx, table_definition_id, role).await;
            }
        }
        Err(crate::error::internal("Validated column role owner is missing"))
    }

    pub(crate) async fn column_metadata(
        &self,
        pool: &PgPool,
        table_definition_id: i64,
    ) -> Result<std::collections::HashMap<String, ColumnSemantics>, Status> {
        Ok(self.column_metadata_for_tables(pool, &[table_definition_id]).await?
            .into_iter().map(|((_, physical), semantics)| (physical, semantics)).collect())
    }

    pub(crate) async fn column_metadata_for_tables(
        &self,
        pool: &PgPool,
        table_definition_ids: &[i64],
    ) -> Result<std::collections::HashMap<(i64, String), ColumnSemantics>, Status> {
        self.validate()?;
        let mut metadata = std::collections::HashMap::new();
        let mut enabled_tables = Vec::new();
        for table_id in table_definition_ids {
            enabled_tables.push((*table_id, super::selection::for_table(pool, *table_id).await?));
        }
        for entry in &self.entries {
            let owned: Vec<_> = enabled_tables.iter()
                .filter(|(_, selected)| selected.contains(entry.id()))
                .map(|(id, _)| *id).collect();
            if owned.is_empty() { continue; }
            for (table_id, physical, semantics) in entry.column_metadata(pool, &owned).await? {
                if !owned.contains(&table_id) {
                    return Err(Status::failed_precondition("Capability returned column metadata for an unrequested table"));
                }
                if metadata.insert((table_id, physical), semantics).is_some() {
                    return Err(Status::failed_precondition("Capabilities assigned conflicting column metadata"));
                }
            }
        }
        Ok(metadata)
    }

    pub(crate) async fn column_restrictions(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<std::collections::HashMap<i64, ColumnRestrictions>, Status> {
        let selected = super::selection::for_table_on(&mut *connection, table_definition_id).await?;
        selected.validate()?;
        let mut restrictions = std::collections::HashMap::<i64, ColumnRestrictions>::new();
        for entry in &selected.entries {
            for (id, next) in entry.column_restrictions(connection, table_definition_id).await? {
                let current = restrictions.entry(id).or_default();
                current.required |= next.required;
                current.manual_index = current.manual_index.max(next.manual_index);
                current.remove_error = current.remove_error.or(next.remove_error);
                current.rename_error = current.rename_error.or(next.rename_error);
            }
        }
        Ok(restrictions)
    }

    pub(crate) async fn remove_columns(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_definition_id: i64,
        physicals: &[&str],
    ) -> Result<(), Status> {
        let selected = super::selection::for_table_on(&mut **tx, table_definition_id).await?;
        selected.validate()?;
        for entry in &selected.entries {
            entry.remove_columns(tx, table_definition_id, physicals).await?;
        }
        Ok(())
    }

    pub(crate) async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        columns: &[ManagedColumnDefinition],
        state: Option<&[ModuleDefinition]>,
    ) -> Result<(), Status> {
        let selected = super::selection::for_profile_on(&mut **tx, table.profile_name).await?;
        selected.validate()?;
        match state {
            Some(state) => {
                if selected.ids() != state.iter().map(|entry| entry.module_id()).collect::<Vec<_>>() {
                    return Err(Status::aborted("Module selection changed during table preparation; retry the request"));
                }
                for entry in state {
                    entry.definition(tx, phase, table, columns).await?;
                }
            }
            None => {
                for entry in &selected.entries {
                    entry.unprepared_definition().definition(tx, phase, table, columns).await?;
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn authorize_structured_search(
        &self,
        pool: &PgPool,
        role: &str,
        profile_name: &str,
        table_name: &str,
    ) -> Result<bool, Status> {
        let selected = super::selection::for_profile(pool, profile_name).await?;
        selected.validate()?;
        let canonical = common::alias::canonical_table_name(table_name);
        let mut authorized = false;
        for entry in &selected.entries {
            authorized |= entry.authorize_structured_search(pool, role, profile_name, &canonical).await?;
        }
        Ok(authorized)
    }

    pub(crate) async fn public_projections(
        &self,
        pool: &PgPool,
        context: &super::PublicProjectionContext<'_>,
    ) -> Result<super::PublicProjections, Status> {
        let selected = super::selection::for_profile(pool, context.profile_name).await?;
        selected.validate()?;
        let mut values = Vec::new();
        for entry in &selected.entries {
            values.extend(entry.public_projections(pool, context).await?);
        }
        Ok(super::PublicProjections::new(values))
    }

    pub(crate) async fn index_projections(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        table_definition_id: i64,
    ) -> Result<super::IndexProjections, Status> {
        let selected = super::selection::for_profile_on(&mut *connection, profile_name).await?;
        selected.validate()?;
        let mut values = Vec::new();
        for entry in &selected.entries {
            values.extend(entry.index_projections(connection, profile_name, table_definition_id).await?);
        }
        Ok(super::IndexProjections::new(values))
    }

    pub(crate) async fn value_bindings(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<super::ValueBindings, Status> {
        let selected = super::selection::for_table_on(&mut *connection, table_definition_id).await?;
        selected.validate()?;
        let mut values = Vec::new();
        for entry in &selected.entries {
            values.extend(entry.value_bindings(connection, table_definition_id).await?);
        }
        Ok(super::ValueBindings::new(values))
    }

    pub(crate) async fn load_value_bindings(
        &self,
        pool: &PgPool,
        table_definition_id: i64,
    ) -> Result<super::ValueBindings, Status> {
        let mut connection = pool.acquire().await.map_err(|error| {
            crate::error::internal(format!("Failed to load value bindings: {error}"))
        })?;
        self.value_bindings(&mut connection, table_definition_id).await
    }

    pub(crate) async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: super::ProfileCopyPhase,
        context: &super::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        let selected = super::selection::for_schema_on(&mut **tx, context.source_schema_id).await?;
        selected.validate()?;
        for entry in &selected.entries {
            entry.profile_copy(tx, phase, context).await?;
        }
        Ok(())
    }

    pub(crate) async fn bootstrap(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        let scopes = sqlx::query_as::<_, (i64, String)>("SELECT id, name FROM schemas ORDER BY id")
            .fetch_all(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to load module scopes: {error}")))?;
        for (schema_id, profile_name) in scopes {
            let selected = super::selection::for_profile_on(&mut **tx, &profile_name).await?;
            let context = super::ModuleContext {
                schema_id,
                profile_name: &profile_name,
                global: profile_name == crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME,
            };
            for entry in &selected.entries {
                entry.bootstrap(tx, context).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn delete_profile(&self, tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
        let selected = super::selection::for_schema_on(&mut **tx, schema_id).await?;
        selected.validate()?;
        for entry in &selected.entries {
            entry.delete_profile(tx, schema_id).await?;
        }
        Ok(())
    }

    fn validate_table_module_write(&self, table_name: &str, selected: &Self) -> Result<(), Status> {
        let canonical = common::alias::canonical_table_name(table_name);
        for entry in &self.entries {
            if entry.row_write_tables().contains(&canonical.as_str()) && !selected.contains(entry.id()) {
                return Err(Status::failed_precondition(format!(
                    "Module '{}' must be enabled to write '{}'", entry.id(), table_name,
                )));
            }
        }
        Ok(())
    }

    pub(crate) async fn row_input(
        &self,
        pool: &PgPool,
        input: &mut RowInput<'_>,
    ) -> Result<(), Status> {
        let selected = super::selection::for_profile(pool, input.table.profile_name).await?;
        selected.validate()?;
        selected.validate_row_options(input.options)?;
        self.validate_table_module_write(input.table.table_name, &selected)?;
        for entry in &selected.entries {
            entry.row_input(pool, input).await?;
        }
        Ok(())
    }

    pub(crate) async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_>,
    ) -> Result<Vec<ModuleWriteOutput>, Status> {
        let selected = super::selection::for_profile_on(&mut **tx, context.table.profile_name).await?;
        selected.validate()?;
        selected.validate_row_options(context.options)?;
        self.validate_table_module_write(context.table.table_name, &selected)?;
        let mut output = Vec::new();
        for entry in &selected.entries {
            if let Some(result) = entry.row(tx, phase, context).await? {
                output.push(result);
            }
        }
        Ok(output)
    }

    pub(crate) async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_>,
    ) -> Result<Vec<ModuleWriteState>, Status> {
        let selected = super::selection::for_profile_on(&mut **tx, input.table.profile_name).await?;
        selected.validate()?;
        selected.validate_row_options(input.options)?;
        self.validate_table_module_write(input.table.table_name, &selected)?;
        let mut state = Vec::with_capacity(selected.entries.len());
        for entry in &selected.entries {
            state.push(entry.prepare_write(tx, input).await?);
        }
        Ok(state)
    }

    /// Composable inside a larger domain workflow. The caller owns transaction
    /// commit/rollback and must propagate errors; this method never commits.
    pub(crate) async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &OperationContext<'_>,
        capability: &str,
        operation: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, Status> {
        let selected = super::selection::for_profile_on(&mut **tx, context.profile_name).await?;
        selected.operation_owner(capability, operation)?;
        for entry in &selected.entries {
            if entry.id() == capability {
                return entry.execute(tx, context, operation, input).await;
            }
        }
        Err(Status::not_found("Unknown capability"))
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

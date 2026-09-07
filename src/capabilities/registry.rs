use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;

use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;

use super::{
    DefinitionPhase, Extensions, OperationContext, RowContext, RowInput, RowPhase, RowResponse,
};
use crate::table_definition::managed_table::ManagedColumnDefinition;
use crate::table_definition::models::{ColumnSemantics, ExpandedColumn};
use crate::column_types::registry::ColumnTypeSpec;
use super::{ColumnPolicy, ColumnRestrictions, DefinitionContext, ExpansionContext, IndexContext, IntrinsicOptions};

pub(crate) type HookFuture<'a, T = ()> =
    Pin<Box<dyn Future<Output = Result<T, Status>> + Send + 'a>>;

/// A capability owns domain rules and storage. These hooks expose lifecycle
/// boundaries, not the server's entire application state. Implement only the
/// boundaries the domain needs. Database access is intentionally SQLx: module
/// storage can participate in the exact transaction used for ordinary records.
pub(crate) trait Capability: Sync {
    fn id(&self) -> &'static str;

    fn profile_blueprint(&self) -> Option<&dyn super::ProfileBlueprint> {
        None
    }

    fn column_roles(&self) -> &'static [super::ColumnRole] { &[] }

    fn allows_system_column_alias(&self, _canonical_alias: &str) -> bool { false }

    fn resolve_column_role<'a, 'db>(&'a self, _tx: &'a mut Transaction<'db, Postgres>, _table_definition_id: i64, _role: &'a str) -> HookFuture<'a, String> {
        Box::pin(async { Err(Status::failed_precondition("Capability does not resolve column roles")) })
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

    fn definition_column_names(&self, _state: &Extensions, _names: &mut HashSet<String>) {}

    fn column_policy(&self, _column: &ColumnDefinition, _state: &Extensions) -> Result<ColumnPolicy, Status> {
        Ok(ColumnPolicy::default())
    }

    fn indexes(&self, _context: &IndexContext<'_>) -> Result<Vec<String>, Status> {
        Ok(Vec::new())
    }

    fn reserved_tables(&self) -> &'static [&'static str] {
        &[]
    }

    fn system_tables(&self) -> &'static [super::SystemTablePolicy] {
        &[]
    }

    fn column_presentation(&self, _context: &super::ColumnPresentationContext<'_>) -> super::ColumnPresentation {
        super::ColumnPresentation::default()
    }

    /// Metadata is keyed by physical column identity; the platform maps it to
    /// public names only while constructing the response.
    fn column_metadata<'a>(
        &'a self,
        _pool: &'a PgPool,
        _table_definition_ids: &'a [i64],
    ) -> HookFuture<'a, Vec<(i64, String, ColumnSemantics)>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn column_restrictions<'a>(
        &'a self,
        _connection: &'a mut PgConnection,
        _table_definition_id: i64,
    ) -> HookFuture<'a, Vec<(i64, ColumnRestrictions)>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn remove_columns<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _table_definition_id: i64,
        _physicals: &'a [&'a str],
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn validate_table_rename(&self, _new_name: &str) -> Result<(), Status> {
        Ok(())
    }

    fn prepare_definition(
        &self,
        _request: &mut PostTableDefinitionRequest,
        _global: bool,
        _state: &mut Extensions,
    ) -> Result<(), Status> {
        Ok(())
    }

    fn validate_public_definition(&self, _request: &PostTableDefinitionRequest) -> Result<(), Status> {
        Ok(())
    }

    fn definition<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _phase: DefinitionPhase,
        _table: DefinitionContext<'a>,
        _columns: &'a [ManagedColumnDefinition],
        _state: &'a Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    /// Return true only after authorizing a module-owned search resource.
    /// False delegates to the platform's ordinary table READ permission.
    fn authorize_structured_search<'a>(
        &'a self,
        _pool: &'a PgPool,
        _role: &'a str,
        _profile_name: &'a str,
        _canonical_table_name: &'a str,
    ) -> HookFuture<'a, bool> {
        Box::pin(async { Ok(false) })
    }

    fn search_text_column(&self, _canonical_table_name: &str) -> Option<&'static str> {
        None
    }

    fn public_projections<'a>(
        &'a self,
        _pool: &'a PgPool,
        _context: &'a super::PublicProjectionContext<'_>,
    ) -> HookFuture<'a, Vec<Box<dyn super::PublicProjection>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn index_projections<'a>(
        &'a self,
        _connection: &'a mut PgConnection,
        _profile_name: &'a str,
        _table_definition_id: i64,
    ) -> HookFuture<'a, Vec<Box<dyn super::IndexProjection>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn value_bindings<'a>(
        &'a self,
        _connection: &'a mut PgConnection,
        _table_definition_id: i64,
    ) -> HookFuture<'a, Vec<std::sync::Arc<dyn super::ValueBinding>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn profile_copy<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _phase: super::ProfileCopyPhase,
        _context: &'a super::ProfileCopyContext<'_>,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn bootstrap<'a, 'db>(&'a self, _tx: &'a mut Transaction<'db, Postgres>) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn delete_profile<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _schema_id: i64,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn row_input<'a>(
        &'a self,
        _pool: &'a PgPool,
        _input: &'a mut RowInput<'_>,
        _state: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn row<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _phase: RowPhase,
        _context: &'a RowContext<'_>,
        _output: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn prepare_write<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _input: &'a mut RowInput<'_>,
        _state: &'a mut Extensions,
    ) -> HookFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn storage_error(&self, _error: &sqlx::Error, _state: &Extensions) -> Option<Status> {
        None
    }

    fn decorate_response(&self, _output: &Extensions, _response: &mut RowResponse<'_>) {}

    fn execute<'a, 'db>(
        &'a self,
        _tx: &'a mut Transaction<'db, Postgres>,
        _context: &'a OperationContext<'_>,
        _operation: &'a str,
        _input: &'a serde_json::Value,
    ) -> HookFuture<'a, serde_json::Value> {
        Box::pin(async { Err(Status::unimplemented("Operation is not implemented")) })
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CapabilityRegistry<'a> {
    entries: &'a [&'a dyn Capability],
}

impl<'a> CapabilityRegistry<'a> {
    pub(crate) const fn new(entries: &'a [&'a dyn Capability]) -> Self {
        Self { entries }
    }

    /// Reject ambiguous dispatch before invoking any module. Order is explicit:
    /// cross-domain workflows should use named operations, not hidden hook order.
    pub(crate) fn validate(&self) -> Result<(), Status> {
        self.validate_profile_blueprint_owners()?;
        let mut ids = HashSet::new();
        let mut types = HashSet::new();
        let mut system_tables = HashSet::new();
        let mut column_roles = HashSet::new();
        for entry in self.entries {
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

    pub(crate) async fn resolve_column_role(&self, tx: &mut Transaction<'_, Postgres>, table_definition_id: i64, role: &str) -> Result<String, Status> {
        self.column_role(role)?;
        let owner = self.entries.iter().find(|entry| entry.column_roles().iter().any(|definition| definition.name == role))
            .ok_or_else(|| crate::error::internal("Validated column role owner is missing"))?;
        owner.resolve_column_role(tx, table_definition_id, role).await
    }

    pub(super) fn profile_blueprints(&self) -> impl Iterator<Item = &dyn super::ProfileBlueprint> + '_ {
        self.entries.iter().filter_map(|entry| entry.profile_blueprint())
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

    pub(crate) fn validate_declarations(&self, columns: &[ColumnDefinition]) -> Result<(), Status> {
        self.validate()?;
        for entry in self.entries {
            entry.validate_declarations(columns)?;
        }
        Ok(())
    }

    pub(crate) fn expand_column(
        &self,
        column: &ColumnDefinition,
        context: &mut ExpansionContext<'_>,
    ) -> Result<Option<Vec<ExpandedColumn>>, Status> {
        for entry in self.entries {
            if let Some(columns) = entry.expand_column(column, context)? {
                return Ok(Some(columns));
            }
        }
        Ok(None)
    }

    pub(crate) fn definition_column_names(&self, state: &Extensions, names: &mut HashSet<String>) {
        for entry in self.entries {
            entry.definition_column_names(state, names);
        }
    }

    pub(crate) fn column_policy(&self, column: &ColumnDefinition, state: &Extensions) -> Result<ColumnPolicy, Status> {
        let mut policy = ColumnPolicy::default();
        for entry in self.entries {
            let next = entry.column_policy(column, state)?;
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
        for entry in self.entries {
            indexes.extend(entry.indexes(context)?);
        }
        Ok(indexes)
    }

    pub(crate) fn reserved_table(&self, canonical_name: &str) -> bool {
        self.entries.iter().any(|entry| entry.reserved_tables().contains(&canonical_name))
    }

    pub(crate) fn system_table_policy(&self, table_name: &str) -> Option<&'static super::SystemTablePolicy> {
        let canonical = common::alias::canonical_table_name(table_name);
        self.entries.iter().flat_map(|entry| entry.system_tables()).find(|policy| policy.name == canonical)
    }

    pub(crate) fn column_presentation(&self, context: &super::ColumnPresentationContext<'_>) -> Result<super::ColumnPresentation, Status> {
        self.validate()?;
        let mut presentation = super::ColumnPresentation::default();
        for entry in self.entries {
            let next = entry.column_presentation(context);
            presentation.read_only |= next.read_only;
            if let Some(data_type) = next.data_type {
                if presentation.data_type.is_some_and(|current| current != data_type) {
                    return Err(Status::failed_precondition("Capabilities assigned conflicting public column types"));
                }
                presentation.data_type = Some(data_type);
            }
        }
        Ok(presentation)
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
        for entry in self.entries {
            for (table_id, physical, semantics) in entry.column_metadata(pool, table_definition_ids).await? {
                if !table_definition_ids.contains(&table_id) {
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
        self.validate()?;
        let mut restrictions = std::collections::HashMap::<i64, ColumnRestrictions>::new();
        for entry in self.entries {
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
        self.validate()?;
        for entry in self.entries {
            entry.remove_columns(tx, table_definition_id, physicals).await?;
        }
        Ok(())
    }

    pub(crate) fn validate_table_rename(&self, new_name: &str) -> Result<(), Status> {
        for entry in self.entries {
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
            self.column_policy(column, &Extensions::default())?;
        }
        Ok(())
    }

    pub(crate) fn prepare_definition(
        &self,
        request: &mut PostTableDefinitionRequest,
        global: bool,
    ) -> Result<Extensions, Status> {
        self.validate()?;
        let mut state = Extensions::default();
        for entry in self.entries {
            entry.prepare_definition(request, global, &mut state)?;
        }
        Ok(state)
    }

    pub(crate) fn validate_public_definition(&self, request: &PostTableDefinitionRequest) -> Result<(), Status> {
        self.validate()?;
        for entry in self.entries {
            entry.validate_public_definition(request)?;
        }
        Ok(())
    }

    pub(crate) async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        columns: &[ManagedColumnDefinition],
        state: &Extensions,
    ) -> Result<(), Status> {
        self.validate()?;
        for entry in self.entries {
            entry.definition(tx, phase, table, columns, state).await?;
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
        self.validate()?;
        let canonical = common::alias::canonical_table_name(table_name);
        let mut authorized = false;
        for entry in self.entries {
            authorized |= entry.authorize_structured_search(pool, role, profile_name, &canonical).await?;
        }
        Ok(authorized)
    }

    pub(crate) fn search_text_column(&self, table_name: &str) -> Result<Option<&'static str>, Status> {
        self.validate()?;
        let canonical = common::alias::canonical_table_name(table_name);
        let mut column = None;
        for entry in self.entries {
            if let Some(next) = entry.search_text_column(&canonical) {
                if column.is_some_and(|current| current != next) {
                    return Err(Status::failed_precondition("Capabilities assigned conflicting search text columns"));
                }
                column = Some(next);
            }
        }
        Ok(column)
    }

    pub(crate) async fn public_projections(
        &self,
        pool: &PgPool,
        context: &super::PublicProjectionContext<'_>,
    ) -> Result<super::PublicProjections, Status> {
        self.validate()?;
        let mut projections = super::PublicProjections::default();
        for entry in self.entries {
            projections.0.extend(entry.public_projections(pool, context).await?);
        }
        Ok(projections)
    }

    pub(crate) async fn index_projections(
        &self,
        connection: &mut PgConnection,
        profile_name: &str,
        table_definition_id: i64,
    ) -> Result<super::IndexProjections, Status> {
        self.validate()?;
        let mut projections = super::IndexProjections::default();
        for entry in self.entries {
            projections.0.extend(entry.index_projections(connection, profile_name, table_definition_id).await?);
        }
        Ok(projections)
    }

    pub(crate) async fn value_bindings(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<super::ValueBindings, Status> {
        self.validate()?;
        let mut bindings = super::ValueBindings::default();
        for entry in self.entries {
            bindings.0.extend(entry.value_bindings(connection, table_definition_id).await?);
        }
        Ok(bindings)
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
        self.validate()?;
        for entry in self.entries {
            entry.profile_copy(tx, phase, context).await?;
        }
        Ok(())
    }

    pub(crate) async fn bootstrap(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        self.validate()?;
        for entry in self.entries {
            entry.bootstrap(tx).await?;
        }
        Ok(())
    }

    pub(crate) async fn delete_profile(&self, tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
        self.validate()?;
        for entry in self.entries {
            entry.delete_profile(tx, schema_id).await?;
        }
        Ok(())
    }

    pub(crate) async fn row_input(
        &self,
        pool: &PgPool,
        input: &mut RowInput<'_>,
    ) -> Result<Extensions, Status> {
        self.validate()?;
        let mut state = Extensions::default();
        for entry in self.entries {
            entry.row_input(pool, input, &mut state).await?;
        }
        Ok(state)
    }

    pub(crate) async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_>,
    ) -> Result<Extensions, Status> {
        self.validate()?;
        let mut output = Extensions::default();
        for entry in self.entries {
            entry.row(tx, phase, context, &mut output).await?;
        }
        Ok(output)
    }

    pub(crate) async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_>,
    ) -> Result<Extensions, Status> {
        self.validate()?;
        let mut state = Extensions::default();
        for entry in self.entries {
            entry.prepare_write(tx, input, &mut state).await?;
        }
        Ok(state)
    }

    pub(crate) fn storage_error(&self, error: &sqlx::Error, state: &Extensions) -> Option<Status> {
        self.entries.iter().find_map(|entry| entry.storage_error(error, state))
    }

    pub(crate) fn decorate_response(&self, output: &Extensions, response: &mut RowResponse<'_>) {
        for entry in self.entries {
            entry.decorate_response(output, response);
        }
    }

    pub(crate) fn operation_owner(
        &self,
        capability: &str,
        operation: &str,
    ) -> Result<&'a dyn Capability, Status> {
        self.validate()?;
        let entry = self
            .entries
            .iter()
            .copied()
            .find(|entry| entry.id() == capability)
            .ok_or_else(|| Status::not_found("Unknown capability"))?;
        if !entry.operations().contains(&operation) {
            return Err(Status::not_found("Unknown capability operation"));
        }
        Ok(entry)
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
        self.operation_owner(capability, operation)?
            .execute(tx, context, operation, input)
            .await
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

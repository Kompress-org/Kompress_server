use common::field_type::FieldType;
use std::collections::HashSet;

use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;

use super::*;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;
use crate::table_definition::managed_table::ManagedColumnDefinition;
use crate::table_definition::models::{
    ColumnSemantics, ColumnDeclaration, ExpandedColumn, TableDefinitionRequest,
};

/// Module-calculated columns and child rows are regenerated from editable inputs.
#[derive(Default)]
pub(crate) struct Outputs {
    pub whole_table: bool,
    pub columns: Vec<String>,
}

impl CapabilityRegistry {
    pub(crate) async fn outputs(&self, conn: &mut PgConnection, table: i64) -> Result<Outputs, Status> {
        for entry in for_table_on(conn, table).await?.entries {
            if let Module::Vat(module) = entry {
                return module.outputs(conn, table).await;
            }
        }
        Ok(Outputs::default())
    }

    pub(crate) async fn has_only_prefilled_rows(&self, conn: &mut PgConnection, table: i64) -> Result<bool, Status> {
        for entry in &self.entries {
            if let Module::Vat(module) = entry && module.has_only_prefilled_rows(conn, table).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) async fn copy_warnings(
        &self, tx: &mut Transaction<'_, Postgres>, schema: i64, ids: &[i64],
    ) -> Result<Vec<String>, Status> {
        let mut warnings = Vec::new();
        for entry in &self.entries {
            if let Module::Vat(module) = entry {
                warnings.extend(module.copy_warnings(tx, schema, ids).await?);
            }
        }
        Ok(warnings)
    }

    pub(crate) fn column_types(&self) -> impl Iterator<Item = &'static ColumnTypeSpec> + '_ {
        self.entries.iter().flat_map(|entry| entry.column_types())
    }

    pub(crate) fn allows_system_column_alias(&self, canonical_alias: &str) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.allows_system_column_alias(canonical_alias))
    }

    pub(crate) fn column_role(
        &self,
        role: crate::capabilities::contracts::ModuleColumnRole,
    ) -> Result<super::ColumnRole, Status> {
        self.validate()?;
        self.entries
            .iter()
            .filter(|entry| entry.id() == role.module_id())
            .flat_map(|entry| entry.column_roles())
            .find(|definition| definition.role == role)
            .cloned()
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-a9a77732f731",
                    &[("v0", role.as_str().to_string())],
                )
            })
    }

    pub(crate) fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        self.entries
            .iter()
            .find_map(|entry| entry.storage_type(field_type))
    }

    pub(crate) fn validation_type(&self, field_type: &FieldType) -> Option<Storage> {
        self.entries
            .iter()
            .find_map(|entry| entry.validation_type(field_type))
    }

    pub(crate) fn intrinsic_options(&self, field_type: &FieldType) -> Option<IntrinsicOptions> {
        self.entries
            .iter()
            .find_map(|entry| entry.intrinsic_options(field_type))
    }

    pub(crate) fn definition_modules(
        &self,
        request: &TableDefinitionRequest,
    ) -> Vec<&'static str> {
        self.entries
            .iter()
            .filter(|entry| entry.uses_definition(request))
            .map(|entry| entry.id())
            .collect()
    }

    pub(crate) fn validate_field_types<'b>(
        &self,
        field_types: impl IntoIterator<Item = &'b FieldType>,
    ) -> Result<(), Status> {
        let installed = super::registry();
        for field_type in field_types {
            if let Some(owner) = installed.entries.iter().find(|entry| {
                entry
                    .column_types()
                    .iter()
                    .any(|spec| spec.describes(field_type))
            }) {
                self.require_modules(&[owner.id()])?;
                for spec in owner
                    .column_types()
                    .iter()
                    .filter(|spec| spec.describes(field_type))
                {
                    self.require_modules(spec.required_modules)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn validate_declarations(&self, columns: &[ColumnDeclaration]) -> Result<(), Status> {
        self.validate()?;
        self.validate_field_types(columns.iter().map(|column| &column.field_type))?;
        for entry in &self.entries {
            entry.validate_declarations(columns)?;
        }
        Ok(())
    }

    pub(crate) fn expand_column(
        &self,
        column: &ColumnDeclaration,
        context: &mut ExpansionContext<'_>,
    ) -> Result<Option<Vec<ExpandedColumn>>, Status> {
        for entry in &self.entries {
            if let Some(columns) = entry.expand_column(column, context)? {
                return Ok(Some(columns));
            }
        }
        Ok(None)
    }

    pub(crate) fn definition_column_names(
        &self,
        state: &[ModuleDefinition],
        names: &mut HashSet<String>,
    ) {
        for entry in state {
            entry.definition_column_names(names);
        }
    }

    pub(crate) fn column_policy(
        &self,
        column: &ColumnDeclaration,
        state: Option<&[ModuleDefinition]>,
    ) -> Result<ColumnPolicy, Status> {
        let unprepared;
        let state = match state {
            Some(state) => state,
            None => {
                unprepared = self
                    .entries
                    .iter()
                    .map(|module| module.unprepared_definition())
                    .collect::<Vec<_>>();
                &unprepared
            }
        };
        let mut policy = ColumnPolicy::default();
        for entry in state {
            let next = entry.column_policy(column)?;
            policy.required |= next.required;
            if let Some(name) = next.physical_name {
                if policy
                    .physical_name
                    .as_ref()
                    .is_some_and(|existing| existing != &name)
                {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-6022e61b4806",
                    ));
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
        self.entries.iter().any(|entry| {
            entry.reserved_tables().contains(&canonical_name)
                || entry
                    .system_tables()
                    .iter()
                    .any(|policy| policy.name == canonical_name)
        })
    }

    pub(crate) fn system_table_policy(
        &self,
        table_name: &str,
    ) -> Option<&'static super::SystemTablePolicy> {
        let canonical = common::alias::canonical_table_name(table_name);
        self.entries
            .iter()
            .flat_map(|entry| entry.system_tables())
            .find(|policy| policy.name == canonical)
    }

    /// What the rows of a profile's table are, by the live declaration of the
    /// module owning it. A table no module owns, such as one a user made, and
    /// a table its owner does not declare hold records.
    pub(crate) fn profile_table_rows(
        &self,
        owner_module: Option<&str>,
        table_name: &str,
    ) -> crate::catalog::module_tables::exposure::ProfileRows {
        use crate::catalog::module_tables::exposure::ProfileRows;

        let canonical = common::alias::canonical_table_name(table_name);
        self.entries
            .iter()
            .filter(|entry| Some(entry.id()) == owner_module)
            .flat_map(|entry| entry.tables())
            .find(|table| common::alias::canonical_table_name(table.name()) == canonical)
            .map(|table| table.profile_rows())
            .unwrap_or(ProfileRows::Records)
    }

    pub(crate) fn column_presentation(
        &self,
        context: &super::ColumnPresentationContext<'_>,
    ) -> Result<super::ColumnPresentation, Status> {
        self.validate()?;
        let mut presentation = super::ColumnPresentation::default();
        presentation.read_only = super::registry()
            .system_table_policy(context.table_name)
            .is_some_and(|policy| policy.access == super::SystemAccess::Locked);
        for entry in &self.entries {
            let next = entry.column_presentation(context);
            presentation.read_only |= next.read_only;
            if let Some(required) = next.required_capability {
                if presentation
                    .required_capability
                    .is_some_and(|current| current != required)
                {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-4c856a54c37c",
                    ));
                }
                presentation.required_capability = Some(required);
            }
            if let Some(data_type) = next.data_type {
                if presentation
                    .data_type
                    .is_some_and(|current| current != data_type)
                {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-2efc55bf7ceb",
                    ));
                }
                presentation.data_type = Some(data_type);
            }
        }
        Ok(presentation)
    }

    pub(crate) fn column_visible(
        &self,
        context: &super::ColumnPresentationContext<'_>,
    ) -> Result<bool, Status> {
        let presentation = super::registry().column_presentation(context)?;
        Ok(match presentation.required_capability {
            None => true,
            Some(super::ColumnCapability::CurrencyConversion) => self
                .entries
                .iter()
                .any(|entry| entry.currency_conversion().is_some()),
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
            pool,
            table_definition_id,
            &[],
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to load column visibility: {error}"))
        })?;
        self.column_visibility(table_name, &mappings)
    }

    pub(crate) fn validate_table_rename(&self, new_name: &str) -> Result<(), Status> {
        if super::registry().reserved_table(&common::alias::canonical_table_name(new_name)) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-311e21cf6ff8",
            ));
        }
        for entry in &self.entries {
            entry.validate_table_rename(new_name)?;
        }
        Ok(())
    }

    pub(crate) fn validate_column_additions(
        &self,
        columns: &[ColumnDeclaration],
    ) -> Result<(), Status> {
        self.validate_declarations(columns)?;
        for column in columns {
            if self
                .column_types()
                .any(|spec| spec.describes(&column.field_type) && spec.creation_only)
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-e95d367a5db6",
                    &[("v0", column.field_type.to_string().to_ascii_uppercase())],
                ));
            }
            self.column_policy(column, None)?;
        }
        Ok(())
    }

    pub(crate) fn prepare_definition(
        &self,
        request: &mut TableDefinitionRequest,
        global: bool,
    ) -> Result<Vec<ModuleDefinition>, Status> {
        self.validate()?;
        let mut state = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            state.push(entry.prepare_definition(request, global)?);
        }
        Ok(state)
    }

    pub(crate) fn validate_public_definition(
        &self,
        request: &TableDefinitionRequest,
    ) -> Result<(), Status> {
        self.validate()?;
        for entry in &self.entries {
            entry.validate_public_definition(request)?;
        }
        Ok(())
    }

    pub(crate) async fn resolve_column_role(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_definition_id: i64,
        role: crate::capabilities::contracts::ModuleColumnRole,
    ) -> Result<String, Status> {
        let selected = super::selection::for_table_on(&mut **tx, table_definition_id).await?;
        selected.column_role(role)?;
        for entry in &selected.entries {
            if entry.id() == role.module_id() {
                return entry
                    .resolve_column_role(tx, table_definition_id, role)
                    .await;
            }
        }
        Err(crate::error::internal(
            "Validated column role owner is missing",
        ))
    }

    pub(crate) async fn column_metadata(
        &self,
        pool: &PgPool,
        table_definition_id: i64,
    ) -> Result<std::collections::HashMap<String, ColumnSemantics>, Status> {
        Ok(self
            .column_metadata_for_tables(pool, &[table_definition_id])
            .await?
            .into_iter()
            .map(|((_, physical), semantics)| (physical, semantics))
            .collect())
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
            enabled_tables.push((
                *table_id,
                super::selection::for_table(pool, *table_id).await?,
            ));
        }
        for entry in &self.entries {
            let owned: Vec<_> = enabled_tables
                .iter()
                .filter(|(_, selected)| selected.contains(entry.id()))
                .map(|(id, _)| *id)
                .collect();
            if owned.is_empty() {
                continue;
            }
            for (table_id, physical, semantics) in entry.column_metadata(pool, &owned).await? {
                if !owned.contains(&table_id) {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-806fb91ae7e7",
                    ));
                }
                if metadata.insert((table_id, physical), semantics).is_some() {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-be0c86a1a5cf",
                    ));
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
        let selected =
            super::selection::for_table_on(&mut *connection, table_definition_id).await?;
        selected.validate()?;
        let mut restrictions = std::collections::HashMap::<i64, ColumnRestrictions>::new();
        for entry in &selected.entries {
            for (id, next) in entry
                .column_restrictions(connection, table_definition_id)
                .await?
            {
                let current = restrictions.entry(id).or_default();
                current.required |= next.required;
                current.required_error = current.required_error.or(next.required_error);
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
            entry
                .remove_columns(tx, table_definition_id, physicals)
                .await?;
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
        if state.is_some_and(|state| {
            selected.ids()
                != state
                    .iter()
                    .map(|entry| entry.module_id())
                    .collect::<Vec<_>>()
        }) {
            return Err(crate::i18n::status(
                tonic::Code::Aborted,
                "server-96fead034337",
            ));
        }
        if phase == DefinitionPhase::ProfileCreated {
            for entry in &selected.entries {
                entry
                    .migrate_profile(
                        tx,
                        ModuleContext {
                            schema_id: table.schema_id,
                            profile_name: table.profile_name,
                            global: table.global,
                        },
                    )
                    .await?;
            }
        }
        match state {
            Some(state) => {
                for entry in state {
                    entry.definition(tx, phase, table, columns).await?;
                }
            }
            None => {
                for entry in &selected.entries {
                    entry
                        .unprepared_definition()
                        .definition(tx, phase, table, columns)
                        .await?;
                }
            }
        }
        Ok(())
    }
}

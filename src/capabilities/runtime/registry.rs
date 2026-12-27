use std::collections::HashSet;

use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::*;

#[derive(Clone, Copy)]
pub(crate) enum TableOwner {
    Core,
    Module(Module),
}

impl TryFrom<&str> for TableOwner {
    type Error = Status;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "core" => Ok(Self::Core),
            _ => registry()
                .entries
                .into_iter()
                .find(|module| module.id() == value)
                .map(Self::Module)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-2f57e1314a91",
                        &[("v0", format!("{}", value))],
                    )
                }),
        }
    }
}

#[cfg(test)]
mod table_owner_tests {
    use super::*;

    #[test]
    fn table_owner_selection_uses_registered_modules() {
        let installed = registry();
        let empty = CapabilityRegistry::new(Vec::new());
        assert!(empty.permits_table_owner(TableOwner::try_from("core").unwrap()));
        for id in installed.ids() {
            let owner = TableOwner::try_from(id).unwrap();
            assert!(installed.permits_table_owner(owner));
            assert!(!empty.permits_table_owner(owner));
        }
        assert!(TableOwner::try_from("unknown_module").is_err());
        assert!(TableOwner::try_from("").is_err());
    }
}

#[derive(Clone)]
pub(crate) struct CapabilityRegistry {
    pub(in crate::capabilities) entries: Vec<super::Module>,
}

impl CapabilityRegistry {
    pub(crate) fn new(entries: Vec<super::Module>) -> Self {
        Self { entries }
    }

    pub(crate) async fn register_global_tables(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), Status> {
        let mut registered = std::collections::HashMap::new();
        for module in &self.entries {
            for table in module.global_tables() {
                let key = (
                    module.migration_id(),
                    common::alias::canonical_table_name(table.name()),
                );
                if let Some(previous) = registered.get(&key) {
                    if previous != &table {
                        return Err(Status::failed_precondition(crate::i18n::text(
                            "server-extra-045357563a6e",
                        )));
                    }
                    continue;
                }
                crate::catalog::module_tables::registration::register_global_exposed(
                    tx,
                    module.migration_id(),
                    &table,
                )
                .await?;
                registered.insert(key, table);
            }
        }
        Ok(())
    }

    pub(crate) fn period_guard(&self) -> Result<Module, Status> {
        self.entries.iter().copied().find(Module::guards_closed_periods)
            .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-period-provider"))
    }

    pub(crate) fn ids(&self) -> Vec<&'static str> {
        self.entries.iter().map(|entry| entry.id()).collect()
    }

    pub(crate) fn migrations(
        &self,
    ) -> impl Iterator<Item = (&'static str, sqlx::migrate::Migrator)> + '_ {
        self.entries.iter().filter_map(|module| {
            module
                .migrations()
                .map(|migrator| (module.migration_id(), migrator))
        })
    }

    pub(crate) fn contains(&self, id: &str) -> bool {
        self.entries.iter().any(|entry| entry.id() == id)
    }

    /// The group of the tables stored under `owner`. Modules sharing their storage
    /// register tables under their migration id. Core tables have no group.
    pub(crate) fn table_group(&self, owner: &str) -> Option<TableGroup> {
        self.entries
            .iter()
            .find(|module| module.id() == owner || module.migration_id() == owner)
            .map(|module| module.table_group())
    }

    pub(crate) fn permits_table_owner(&self, owner: TableOwner) -> bool {
        match owner {
            TableOwner::Core => true,
            TableOwner::Module(module) => self.contains(module.id()),
        }
    }

    pub(crate) fn selected(&self, ids: &[String]) -> Result<Self, Status> {
        let mut unique = HashSet::new();
        for id in ids {
            if !unique.insert(id.as_str()) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-a7e65c3d3b78",
                    &[("v0", format!("{}", id))],
                ));
            }
            if !self.contains(id) {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-extra-37c41bad2c30",
                    &[("v0", format!("{}", id))],
                ));
            }
        }
        let selected = Self::new(
            self.entries
                .iter()
                .copied()
                .filter(|entry| unique.contains(entry.id()))
                .collect(),
        );
        selected.validate()?;
        selected.validate_exclusive_roles()?;
        selected.validate_conversion_selection()?;
        selected.document_format()?;
        Ok(selected)
    }

    fn validate_exclusive_roles(&self) -> Result<(), Status> {
        let mut roles = HashSet::new();
        for module in &self.entries {
            for role in module.exclusive_roles() {
                if *role == common::proto::kompress::table_definition::ModuleRole::Unspecified
                    || !roles.insert(*role)
                {
                    return Err(Status::failed_precondition(
                        "Only one module may provide each exclusive role",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn inventory_accounting_engine(&self) -> Result<&super::Module, Status> {
        self.inventory_accounting_provider()?.ok_or_else(|| {
            Status::failed_precondition(
                "Select an accounting engine that supports inventory accounting",
            )
        })
    }

    pub(crate) fn inventory_accounting_provider(&self) -> Result<Option<&super::Module>, Status> {
        use common::proto::kompress::table_definition::ModuleRole;
        self.validate_exclusive_roles()?;
        Ok(self
            .entries
            .iter()
            .find(|module| {
                module
                    .exclusive_roles()
                    .contains(&ModuleRole::AccountingEngine)
            })
            .filter(|module| module.supports_inventory_accounting()))
    }

    pub(crate) async fn guard_inventory_binding_removal(
        &self,
        connection: &mut sqlx::PgConnection,
        schema_id: i64,
        binding_id: i64,
    ) -> Result<(), Status> {
        for module in &self.entries {
            if module
                .uses_inventory_binding(connection, schema_id, binding_id)
                .await?
            {
                return Err(Status::failed_precondition(
                    "The inventory binding is used by an accounting rule",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn validate_dependencies(&self) -> Result<(), Status> {
        let exports = super::data_exports::ExportRegistry::installed(&super::registry())?;
        for module in &self.entries {
            let require = |id: &str| {
                if self.contains(id) {
                    return Ok(());
                }
                Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-extra-7faf312f4171",
                    &[("v0", module.id().to_string()), ("v1", id.to_string())],
                ))
            };
            for required in module.required_modules() {
                require(required)?;
            }
            for requested in module.requested_data() {
                require(exports.get(*requested)?.id().provider())?;
            }
        }
        Ok(())
    }

    pub(crate) fn document_format(
        &self,
    ) -> Result<Option<crate::documents::DocumentFormat>, Status> {
        let mut formats = self
            .entries
            .iter()
            .filter_map(|entry| entry.document_format());
        let format = formats.next();
        if formats.next().is_some() {
            return Err(Status::failed_precondition(crate::i18n::text(
                "server-extra-2beac877a78c",
            )));
        }
        Ok(format)
    }

    fn validate_conversion_selection(&self) -> Result<(), Status> {
        if self
            .entries
            .iter()
            .filter(|entry| entry.currency_conversion().is_some())
            .count()
            > 1
        {
            return Err(Status::failed_precondition(crate::i18n::text(
                "server-extra-b0ea5a3168a4",
            )));
        }
        Ok(())
    }

    pub(crate) fn currency_conversion(
        &self,
    ) -> Result<(&'static str, super::ModuleConversion), Status> {
        self.validate_conversion_selection()?;
        self.entries
            .iter()
            .find_map(|entry| {
                entry
                    .currency_conversion()
                    .map(|provider| (entry.id(), provider))
            })
            .ok_or_else(|| {
                Status::failed_precondition(crate::i18n::text("server-extra-2980b3f803f0"))
            })
    }

    pub(in crate::capabilities) fn blueprints(
        &self,
    ) -> impl Iterator<Item = super::ModuleBlueprint> + '_ {
        self.entries
            .iter()
            .filter_map(|entry| entry.profile_blueprint())
    }

    /// Reject ambiguous dispatch before invoking any module. Order is explicit:
    /// cross-domain workflows should use named operations, not hidden hook order.
    pub(crate) fn validate(&self) -> Result<(), Status> {
        self.validate_profile_blueprint_owners()?;
        let mut ids = HashSet::new();
        let mut types = HashSet::new();
        let mut system_tables = std::collections::HashMap::new();
        let mut column_roles = HashSet::new();
        for entry in &self.entries {
            if !valid_name(entry.id()) || !ids.insert(entry.id()) {
                return Err(Status::failed_precondition(crate::i18n::text(
                    "server-extra-82f0880088a0",
                )));
            }
            for table in entry.system_tables() {
                let previous = system_tables.insert(table.name, (entry.id(), entry.migration_id(), table));
                if !valid_name(table.name) || previous.is_some_and(|(owner, migration, policy)| {
                    owner == entry.id() || migration != entry.migration_id() || policy != table
                }) {
                    return Err(Status::failed_precondition(crate::i18n::text(
                        "server-extra-157a9378a605",
                    )));
                }
            }
            for role in entry.column_roles() {
                if role.role.module_id() != entry.id()
                    || !column_roles.insert(role.role)
                    || !entry
                        .column_types()
                        .iter()
                        .any(|spec| spec.describes(&role.field_type))
                {
                    return Err(Status::failed_precondition(crate::i18n::text(
                        "server-extra-c95b02f65625",
                    )));
                }
            }
            let mut operations = HashSet::new();
            for operation in entry.operations() {
                if !valid_name(operation) || !operations.insert(operation) {
                    return Err(Status::failed_precondition(crate::i18n::text(
                        "server-extra-cb3dd7355109",
                    )));
                }
            }
            for spec in entry.column_types() {
                if !types.insert(spec.kind.clone())
                    || crate::column_types::registry::CORE_COLUMN_TYPES
                        .iter()
                        .any(|core| core.describes(&spec.kind))
                {
                    return Err(Status::failed_precondition(crate::i18n::text(
                        "server-extra-46dd5126fc75",
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn require_modules(&self, ids: &[&str]) -> Result<(), Status> {
        for id in ids {
            if !self.contains(id) {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-73a793f299e9",
                    &[("v0", format!("{}", id))],
                ));
            }
        }
        Ok(())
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
                    return Err(Status::not_found(crate::i18n::text(
                        "server-extra-51e20560759a",
                    )));
                }
                return Ok(entry.id());
            }
        }
        Err(Status::not_found(crate::i18n::text(
            "server-extra-92285355a122",
        )))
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
        Err(Status::not_found(crate::i18n::text(
            "server-extra-92285355a122",
        )))
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

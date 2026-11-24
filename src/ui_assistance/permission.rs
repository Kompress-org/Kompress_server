//! What the caller may be guided to. Every decision here comes from the guards in
//! `auth::rbac`; this module only collects them so catalog search stays synchronous.
use super::internal;
use crate::auth::rbac::{self, roles};
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::table_definition::managed_table::ManagedTableKind;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use tonic::Status;
use ui_guide::{catalog::Requirement, types::*};

pub(super) struct Table {
    pub id: i64,
    pub name: String,
    pub kind: TableKind,
}

struct TableRow {
    id: i64,
    table_name: String,
    canonical_table_name: String,
    table_kind: String,
    owner: String,
    root_table: String,
    is_global: bool,
}

/// Only the tools that evaluate catalog requirements need per-table actions.
/// Without them a table requirement is denied.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TableActions {
    Load,
    Skip,
}

/// What to do when a profile's modules cannot be loaded. Most tools must fail:
/// an empty module set would wrongly tell the user that a module is off.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ModuleFailure {
    Fail,
    Report,
}

pub(super) struct PermissionContext {
    /// The profile exists and the caller may see something in it. An unknown
    /// profile and a hidden one are deliberately the same state.
    pub visible: bool,
    pub tables: Vec<Table>,
    pub modules: HashSet<ModuleId>,
    pub modules_healthy: bool,
    areas: HashSet<StructArea>,
    journal: HashSet<PermissionAction>,
    table_actions: HashMap<String, HashSet<PermissionAction>>,
    structural: bool,
    superadmin: bool,
}

pub(super) fn area_object(area: StructArea) -> &'static str {
    use rbac::area as a;
    match area {
        StructArea::Profile => a::PROFILE,
        StructArea::Table => a::TABLE,
        StructArea::Script => a::SCRIPT,
        StructArea::Validation => a::VALIDATION,
        StructArea::Role => a::ROLE,
        StructArea::User => a::USER,
        StructArea::Accounting => a::ACCOUNTING,
        StructArea::Analytics => a::ANALYTICS,
        StructArea::Backup => a::BACKUP,
    }
}

fn table_kind(stored: String) -> Result<TableKind, Status> {
    Ok(match ManagedTableKind::try_from(stored).map_err(internal)? {
        ManagedTableKind::SystemEditable | ManagedTableKind::SystemLocked => TableKind::System,
        ManagedTableKind::Dynamic => TableKind::Dynamic,
    })
}

impl PermissionContext {
    pub async fn load(
        pool: &PgPool,
        role: &str,
        profile: &str,
        table_actions: TableActions,
        module_failure: ModuleFailure,
    ) -> Result<Self, Status> {
        let mut context = Self {
            visible: false,
            tables: Vec::new(),
            modules: HashSet::new(),
            modules_healthy: true,
            areas: HashSet::new(),
            journal: HashSet::new(),
            table_actions: HashMap::new(),
            structural: roles::is_structural(role),
            superadmin: role == roles::SUPERADMIN,
        };
        for area in StructArea::ALL {
            if rbac::may_manage_area(role, area_object(*area))? {
                context.areas.insert(*area);
            }
        }
        let exists: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1 AND name <> $2) AS "exists!""#,
            profile,
            GLOBAL_SCHEMA_NAME,
        )
        .fetch_one(pool)
        .await
        .map_err(internal)?;
        if !exists {
            return Ok(context);
        }
        context
            .load_tables(pool, role, profile, table_actions)
            .await?;
        for action in PermissionAction::ALL {
            match rbac::authorize_journal_for_role(role, profile, action.as_str()) {
                Ok(()) => {
                    context.journal.insert(*action);
                }
                Err(status) if status.code() == tonic::Code::PermissionDenied => {}
                Err(status) => return Err(status),
            }
        }
        context.visible = !context.tables.is_empty()
            || !context.journal.is_empty()
            || context.areas.contains(&StructArea::Table);
        if context.visible {
            match crate::capabilities::for_profile(pool, profile).await {
                Ok(registry) => {
                    context.modules = registry
                        .ids()
                        .into_iter()
                        .filter_map(|id| id.parse().ok())
                        .collect();
                }
                Err(status) if module_failure == ModuleFailure::Report => {
                    // Keeps the detail server-side; the caller only learns it failed.
                    let _ = internal(status);
                    context.modules_healthy = false;
                }
                Err(status) => return Err(internal(status)),
            }
        }
        Ok(context)
    }

    /// The same list `GetTableCatalog` gives this role, for the same reason.
    async fn load_tables(
        &mut self,
        pool: &PgPool,
        role: &str,
        profile: &str,
        table_actions: TableActions,
    ) -> Result<(), Status> {
        let sees_every_table = self.areas.contains(&StructArea::Table);
        // Everything the per-table checks need comes from this one read, so a
        // profile's table count does not multiply its queries.
        let records = sqlx::query_as!(
            TableRow,
            r#"SELECT definition.id AS "id!", definition.table_name AS "table_name!",
                    definition.canonical_table_name AS "canonical_table_name!",
                    definition.table_kind AS "table_kind!", definition.is_global AS "is_global!", owner.name AS owner,
                    COALESCE(root.table_name, definition.table_name) AS "root_table!"
             FROM active_table_definitions definition
             JOIN schemas owner ON owner.id = definition.schema_id
             LEFT JOIN table_definitions root ON root.id = definition.root_table_definition_id
             WHERE (owner.name = $1 OR definition.is_global = TRUE)
             ORDER BY definition.table_name"#,
            profile,
        )
        .fetch_all(pool)
        .await
        .map_err(internal)?;
        let configuration = if table_actions == TableActions::Load && self.superadmin {
            rbac::configuration_tables(pool, profile).await?
        } else {
            HashSet::new()
        };
        // A name means what `resolve_table_object` says: the profile's own table
        // wins over a global one.
        let mut resolved: HashMap<&str, String> = HashMap::new();
        for record in &records {
            if !record.is_global || !resolved.contains_key(record.canonical_table_name.as_str()) {
                resolved.insert(
                    &record.canonical_table_name,
                    rbac::table_object(&record.owner, &record.root_table),
                );
            }
        }
        let actions: Vec<&str> = PermissionAction::ALL.iter().map(|a| a.as_str()).collect();
        for record in &records {
            let own_object = rbac::table_object(&record.owner, &record.root_table);
            if !sees_every_table && !rbac::may_see_object(role, &own_object)? {
                continue;
            }
            if table_actions == TableActions::Load {
                let canonical = record.canonical_table_name.as_str();
                let object = resolved.get(canonical).unwrap_or(&own_object);
                let allowed = rbac::allowed_table_actions(
                    role,
                    object,
                    configuration.contains(canonical),
                    &actions,
                )?
                .into_iter()
                .filter_map(|action| action.parse().ok())
                .collect();
                self.table_actions.insert(record.table_name.clone(), allowed);
            }
            self.tables.push(Table {
                id: record.id,
                name: record.table_name.clone(),
                kind: table_kind(record.table_kind.clone())?,
            });
        }
        Ok(())
    }

    /// Whether a catalog requirement holds. Anything not established above is false.
    pub fn permits(&self, requirement: &Requirement) -> bool {
        match requirement {
            Requirement::Authenticated => true,
            Requirement::Area(area) => self.areas.contains(area),
            Requirement::Journal(action) => self.journal.contains(action),
            Requirement::Table { table, action } => self
                .table_actions
                .get(table.as_str())
                .is_some_and(|actions| actions.contains(action)),
            Requirement::AnyTable(action) => self
                .table_actions
                .values()
                .any(|actions| actions.contains(action)),
            Requirement::Module(module) => self.modules.contains(module),
            Requirement::StructuralRole => self.structural,
            Requirement::Superadmin => self.superadmin,
            Requirement::AnyOf(items) => items.iter().any(|item| self.permits(item)),
            Requirement::AllOf(items) => {
                !items.is_empty() && items.iter().all(|item| self.permits(item))
            }
        }
    }

    /// A visible table by name. An ambiguous truncated name matches nothing.
    pub fn table(&self, name: &UserText) -> Option<&Table> {
        let mut tables = self
            .tables
            .iter()
            .filter(|t| UserText::new(&t.name) == *name);
        let first = tables.next();
        if tables.next().is_some() { None } else { first }
    }
}

#[cfg(test)]
impl PermissionContext {
    /// A caller who holds everything, or nothing beyond being logged in.
    pub(super) fn for_tests(names: &[String], privileged: bool) -> Self {
        let tables: Vec<Table> = names
            .iter()
            .enumerate()
            .map(|(id, name)| Table {
                id: id as i64,
                name: name.clone(),
                kind: TableKind::Dynamic,
            })
            .collect();
        let actions = || -> HashSet<PermissionAction> {
            if privileged {
                PermissionAction::ALL.iter().copied().collect()
            } else {
                HashSet::new()
            }
        };
        Self {
            visible: true,
            table_actions: names.iter().map(|name| (name.clone(), actions())).collect(),
            tables,
            modules: if privileged {
                ModuleId::ALL.iter().copied().collect()
            } else {
                HashSet::new()
            },
            modules_healthy: true,
            areas: if privileged {
                StructArea::ALL.iter().copied().collect()
            } else {
                HashSet::new()
            },
            journal: actions(),
            structural: privileged,
            superadmin: privileged,
        }
    }
}

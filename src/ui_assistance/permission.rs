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

/// Per-table action checks cost database lookups, so only the tools that evaluate
/// catalog requirements ask for them. Without them a table requirement is denied.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TableActions {
    Load,
    Skip,
}

pub(super) struct PermissionContext {
    /// The profile exists and the caller may see something in it. An unknown
    /// profile and a hidden one are deliberately the same state.
    pub visible: bool,
    pub tables: Vec<Table>,
    pub modules: HashSet<ModuleId>,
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
    ) -> Result<Self, Status> {
        let mut context = Self {
            visible: false,
            tables: Vec::new(),
            modules: HashSet::new(),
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
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1 AND name <> $2)",
        )
        .bind(profile)
        .bind(GLOBAL_SCHEMA_NAME)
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
            context.modules = crate::capabilities::for_profile(pool, profile)
                .await
                .map_err(internal)?
                .ids()
                .into_iter()
                .filter_map(|id| id.parse().ok())
                .collect();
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
        let records = sqlx::query_as::<_, (i64, String, String)>(
            "SELECT definition.id, definition.table_name, definition.table_kind
             FROM table_definitions definition
             JOIN schemas owner ON owner.id = definition.schema_id
             WHERE definition.deleted = FALSE AND (owner.name = $1 OR definition.is_global = TRUE)
             ORDER BY definition.table_name",
        )
        .bind(profile)
        .fetch_all(pool)
        .await
        .map_err(internal)?;
        let actions: Vec<&str> = PermissionAction::ALL.iter().map(|a| a.as_str()).collect();
        for (id, name, kind) in records {
            if !sees_every_table && !rbac::may_see_table_definition(pool, role, id).await? {
                continue;
            }
            if table_actions == TableActions::Load {
                let allowed = rbac::allowed_table_actions(pool, role, profile, &name, &actions)
                    .await?
                    .into_iter()
                    .filter_map(|action| action.parse().ok())
                    .collect();
                self.table_actions.insert(name.clone(), allowed);
            }
            self.tables.push(Table {
                id,
                name,
                kind: table_kind(kind)?,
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

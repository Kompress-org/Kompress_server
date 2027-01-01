//! Every table the installed modules declare, in one place.
//!
//! A module says once what a table is called, where it is stored, which catalogs
//! list it and who keeps its name. Questions about a name are answered from
//! these declarations, and the rules between modules are checked on them.

mod legacy_names;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::LazyLock;

use common::alias::canonical_table_name;
use tonic::Status;

use super::{CapabilityRegistry, Module, TableOwner};
use crate::catalog::module_tables::exposure::{ExposedTable, Listing, StorageSchema};
use crate::catalog::module_tables::reservation::{PrivateTable, Reservation};
use crate::catalog::shared::object_naming::{MAX_TABLE_NAME_LENGTH, is_physical_identifier};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TableDeclaration {
    Listed(Box<ExposedTable>),
    Private(PrivateTable),
}

pub(crate) struct DeclaredTable {
    pub(crate) owner: TableOwner,
    pub(crate) declaration: TableDeclaration,
}

impl DeclaredTable {
    fn listed(owner: TableOwner, table: ExposedTable) -> Self {
        Self { owner, declaration: TableDeclaration::Listed(Box::new(table)) }
    }

    /// The name in the catalog. Private storage has only the name it is stored under.
    pub(crate) fn name(&self) -> &str {
        match &self.declaration {
            TableDeclaration::Listed(table) => table.name(),
            TableDeclaration::Private(table) => table.relation,
        }
    }

    pub(crate) fn relation(&self) -> (StorageSchema, &str) {
        match &self.declaration {
            TableDeclaration::Listed(table) => table.stored_as(),
            TableDeclaration::Private(table) => (StorageSchema::Control, table.relation),
        }
    }

    pub(crate) fn reservation(&self) -> Reservation {
        match &self.declaration {
            TableDeclaration::Listed(table) => table.declared_reservation(),
            TableDeclaration::Private(table) => table.reservation,
        }
    }

    /// The prefix the name lacks to say which module the table belongs to. Core
    /// tables belong to none.
    fn missing_namespace(&self) -> Option<&'static str> {
        let TableOwner::Module(module) = self.owner else { return None };
        let namespace = module.table_namespace();
        let qualified = self.name().strip_prefix(namespace)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('_'));
        (!qualified).then_some(namespace)
    }

    /// Modules that share their storage declare its tables alike.
    fn is_shared_with(&self, other: &Self) -> bool {
        self.owner.id() != other.owner.id()
            && self.owner.storage_id() == other.owner.storage_id()
            && self.declaration == other.declaration
    }
}

/// A mistake in the declarations. It is in the program, so a user cannot cause it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum DeclarationConflict {
    #[error("{owner} declares '{name}', which is longer than {limit} bytes and leaves no room for the names of its indexes", limit = MAX_TABLE_NAME_LENGTH)]
    TooLong { owner: &'static str, name: String },
    #[error("{owner} declares '{name}', but a name is lowercase letters, digits and underscores")]
    Malformed { owner: &'static str, name: String },
    #[error("{owner} declares '{name}' without '{namespace}_' in front")]
    Unqualified { owner: &'static str, name: String, namespace: &'static str },
    #[error("{first} and {second} both declare the table '{name}'")]
    NameTaken { first: &'static str, second: &'static str, name: String },
    #[error("{first} and {second} both declare the storage '{relation}'")]
    RelationTaken { first: &'static str, second: &'static str, relation: String },
    #[error("{owner} lists '{name}' for profiles, but declares it for the global catalog only, or the other way round")]
    WrongListing { owner: &'static str, name: String },
    #[error("{owner} has rules for '{name}', which it does not declare")]
    Undeclared { owner: &'static str, name: &'static str },
}

pub(crate) struct TableCatalog {
    tables: Vec<DeclaredTable>,
    conflict: Option<DeclarationConflict>,
}

/// The declarations are part of the program, so they are read once.
pub(crate) fn installed() -> &'static TableCatalog {
    static INSTALLED: LazyLock<TableCatalog> = LazyLock::new(|| TableCatalog::of(&super::registry()));
    &INSTALLED
}

impl TableCatalog {
    fn of(registry: &CapabilityRegistry) -> Self {
        let mut tables = vec![DeclaredTable::listed(
            TableOwner::Core, crate::ledgers::numeric::quantity_ledger_declaration(),
        )];
        for &module in &registry.entries {
            let owner = TableOwner::Module(module);
            tables.extend(module.tables().into_iter().chain(module.global_tables()).map(|table| DeclaredTable::listed(owner, table)));
            tables.extend(module.private_tables().iter().map(|table| DeclaredTable {
                owner, declaration: TableDeclaration::Private(*table),
            }));
        }
        let conflict = conflict_between(&tables)
            .or_else(|| registry.entries.iter().find_map(|module| wrong_listing(module)))
            .or_else(|| registry.entries.iter().find_map(|module| undeclared(module, &tables)));
        Self { tables, conflict }
    }

    pub(crate) fn tables(&self) -> &[DeclaredTable] {
        &self.tables
    }

    /// Fails with an ordinary explanation. What exactly is wrong is in the log.
    pub(crate) fn validate(&self) -> Result<(), Status> {
        let Some(conflict) = &self.conflict else { return Ok(()) };
        tracing::error!(%conflict, "a module declares its tables incorrectly");
        Err(crate::i18n::status(tonic::Code::FailedPrecondition, match conflict {
            DeclarationConflict::NameTaken { .. } | DeclarationConflict::RelationTaken { .. } => "server-0484e4b3cd28",
            _ => "server-extra-157a9378a605",
        }))
    }

    /// Who keeps the name for `owner`. A name the module does not declare is free.
    pub(crate) fn reservation(&self, owner: &str, canonical_name: &str) -> Reservation {
        self.tables.iter()
            .find(|table| table.owner.id() == owner && table.name() == canonical_name)
            .map_or(Reservation::Free, DeclaredTable::reservation)
    }
}

/// Two tables of different modules cannot have one name, because a profile can
/// use both modules and a global table is visible in every profile.
fn conflict_between(tables: &[DeclaredTable]) -> Option<DeclarationConflict> {
    let mut names = HashMap::<_, &DeclaredTable>::new();
    let mut relations = HashMap::<_, &DeclaredTable>::new();
    for table in tables {
        let owner = table.owner.id();
        let (schema, relation) = table.relation();
        for name in [table.name(), relation] {
            if name.len() > MAX_TABLE_NAME_LENGTH {
                return Some(DeclarationConflict::TooLong { owner, name: name.into() });
            }
            if !is_physical_identifier(name) {
                return Some(DeclarationConflict::Malformed { owner, name: name.into() });
            }
        }
        if let Some(namespace) = table.missing_namespace()
            && !legacy_names::contains(table.owner.storage_id(), table.name())
        {
            return Some(DeclarationConflict::Unqualified { owner, name: table.name().into(), namespace });
        }
        if let Some(other) = names.insert(canonical_table_name(table.name()), table)
            && !table.is_shared_with(other)
        {
            return Some(DeclarationConflict::NameTaken { first: other.owner.id(), second: owner, name: table.name().into() });
        }
        if let Some(other) = relations.insert((schema, relation), table)
            && !table.is_shared_with(other)
        {
            return Some(DeclarationConflict::RelationTaken { first: other.owner.id(), second: owner, relation: relation.into() });
        }
    }
    None
}

/// A table for the global catalog is declared apart, because it is registered
/// once and not with each profile.
fn wrong_listing(module: &Module) -> Option<DeclarationConflict> {
    let for_profiles = module.tables().into_iter().find(|table| table.listing() == Listing::Global);
    let for_all = module.global_tables().into_iter().find(|table| table.listing() != Listing::Global);
    for_profiles.or(for_all).map(|table| DeclarationConflict::WrongListing { owner: module.id(), name: table.name().into() })
}

/// The rules of a module name tables too. Each must be a table the module lists,
/// and one with a fixed policy must keep its name.
fn undeclared(module: &Module, tables: &[DeclaredTable]) -> Option<DeclarationConflict> {
    let listed = |name: &str| {
        tables.iter().find(|table| {
            table.owner.id() == module.id() && table.name() == name && matches!(table.declaration, TableDeclaration::Listed(_))
        })
    };
    let fixed = module.system_tables().iter().map(|policy| policy.name)
        .find(|name| listed(name).is_none_or(|table| table.reservation() != Reservation::Reserved));
    let written = module.row_write_tables().iter().copied().find(|name| listed(name).is_none());
    fixed.or(written).map(|name| DeclarationConflict::Undeclared { owner: module.id(), name })
}

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::{PostTableDataResponse, PutTableDataResponse};
use prost_types::Value;
use uuid::Uuid;

use crate::catalog::row_data::{ColumnNames, PhysicalRow};

/// Request-local, typed data owned by a capability. The platform transports it
/// without depending on domain types. It is never persisted or sent to clients.
#[derive(Default)]
pub(crate) struct Extensions(HashMap<TypeId, Box<dyn Any + Send + Sync>>);

pub(crate) enum RowOptionsRequest {
    Accounting(crate::currency_conversion::CurrencyConversionOptions),
}

#[derive(Default)]
struct RequiredModules(Vec<&'static str>);

/// Immutable options can be shared across transaction retries. The fingerprint
/// participates in the record operation's idempotency hash.
#[derive(Clone, Debug)]
pub(crate) struct RowOptions {
    values: Arc<Extensions>,
    fingerprint: Vec<u8>,
}

impl RowOptions {
    pub(crate) fn new(values: Extensions, fingerprint: Vec<u8>) -> Self {
        Self { values: Arc::new(values), fingerprint }
    }

    pub(crate) fn values(&self) -> &Extensions {
        &self.values
    }

    pub(crate) fn fingerprint(&self) -> &[u8] {
        &self.fingerprint
    }
}

/// Domain adapters populate their existing public response fields here. The
/// storage pipeline only carries the response and opaque hook output.
pub(crate) enum RowResponse<'a> {
    Insert(&'a mut PostTableDataResponse),
    Update(&'a mut PutTableDataResponse),
}

impl Extensions {
    pub(crate) fn require_module(&mut self, id: &'static str) {
        if self.get::<RequiredModules>().is_none() {
            self.insert(RequiredModules::default());
        }
        let modules = self.get_mut::<RequiredModules>().unwrap();
        if !modules.0.contains(&id) {
            modules.0.push(id);
        }
    }

    pub(super) fn required_modules(&self) -> &[&'static str] {
        self.get::<RequiredModules>().map(|modules| modules.0.as_slice()).unwrap_or(&[])
    }

    pub(crate) fn insert<T: Any + Send + Sync>(&mut self, value: T) {
        self.0.insert(TypeId::of::<T>(), Box::new(value));
    }

    pub(crate) fn get<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.0.get(&TypeId::of::<T>())?.downcast_ref()
    }

    pub(crate) fn get_mut<T: Any + Send + Sync>(&mut self) -> Option<&mut T> {
        self.0.get_mut(&TypeId::of::<T>())?.downcast_mut()
    }
}

impl std::fmt::Debug for Extensions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Extensions")
            .field("types", &self.0.len())
            .finish()
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct TableContext<'a> {
    pub schema_id: i64,
    pub profile_name: &'a str,
    pub table_definition_id: i64,
    pub table_name: &'a str,
    /// Already resolved and quoted by the platform; never client SQL.
    pub qualified_table: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowMutation {
    Insert,
    Update,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowPhase {
    /// The current record is locked and platform revision checks have passed.
    BeforeWrite,
    /// Storage has been changed, but the transaction has not been committed.
    AfterWrite,
}

pub(crate) struct RowContext<'a> {
    pub table: TableContext<'a>,
    pub mutation: RowMutation,
    pub record_id: Option<i64>,
    pub revision: i64,
    pub actor_id: Option<Uuid>,
    pub previous: Option<&'a PhysicalRow<String>>,
    pub changes: Option<&'a PhysicalRow<Value>>,
    pub options: &'a Extensions,
}

/// Input has passed public-name resolution. This hook may normalize values,
/// but must preserve physical keys and leave authorization to the platform
/// plus any additional domain checks.
pub(crate) struct RowInput<'a> {
    pub table: TableContext<'a>,
    pub mutation: RowMutation,
    pub columns: &'a [ColumnDefinition],
    pub names: &'a ColumnNames,
    pub data: &'a mut PhysicalRow<Value>,
    pub options: &'a Extensions,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DefinitionPhase {
    ProfileCreated,
    BeforeCreate,
    AfterCreate,
    AfterChange,
    BeforeDelete,
}

/// Explicit domain operations use a separate entry point from record hooks.
/// The caller supplies an authenticated actor; the operation authorizes its
/// own resources before mutation and uses the caller's transaction.
pub(crate) struct OperationContext<'a> {
    pub actor_id: Uuid,
    pub role: &'a str,
    pub profile_name: &'a str,
}

#[derive(Clone, Copy)]
pub(crate) struct ModuleContext<'a> {
    pub schema_id: i64,
    pub profile_name: &'a str,
    pub global: bool,
}

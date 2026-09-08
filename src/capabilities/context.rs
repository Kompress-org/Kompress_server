use std::sync::Arc;

use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::{PostTableDataResponse, PutTableDataResponse};
use prost_types::Value;
use uuid::Uuid;

use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};

/// Immutable options can be shared across transaction retries. The fingerprint
/// participates in the record operation's idempotency hash.
#[derive(Clone, Debug)]
pub(crate) struct RowOptions {
    values: Arc<super::module::ModuleRowOptions>,
    fingerprint: Vec<u8>,
}

impl RowOptions {
    pub(crate) fn new(values: super::module::ModuleRowOptions, fingerprint: Vec<u8>) -> Self {
        Self { values: Arc::new(values), fingerprint }
    }

    pub(crate) fn values(&self) -> &super::module::ModuleRowOptions {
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

pub(crate) struct RowContext<'a, O = super::module::ModuleRowOptions> {
    pub table: TableContext<'a>,
    pub mutation: RowMutation,
    pub record_id: Option<i64>,
    pub revision: i64,
    pub actor_id: Option<Uuid>,
    pub previous: Option<&'a PhysicalRow<String>>,
    pub changes: Option<&'a PhysicalRow<Value>>,
    pub options: Option<&'a O>,
}

/// Input has passed public-name resolution. This hook may normalize values,
/// but must preserve physical keys and leave authorization to the platform
/// plus any additional domain checks.
pub(crate) struct RowInput<'a, O = super::module::ModuleRowOptions> {
    pub table: TableContext<'a>,
    pub mutation: RowMutation,
    pub columns: &'a [ColumnDefinition],
    pub names: &'a ColumnNames,
    pub data: &'a mut PhysicalRow<Value>,
    pub options: Option<&'a O>,
}

impl RowContext<'_> {
    pub(super) fn with_options<'a, O>(&'a self, options: Option<&'a O>) -> RowContext<'a, O> {
        RowContext {
            table: self.table,
            mutation: self.mutation,
            record_id: self.record_id,
            revision: self.revision,
            actor_id: self.actor_id,
            previous: self.previous,
            changes: self.changes,
            options,
        }
    }
}

impl RowInput<'_> {
    pub(super) fn with_options<'a, O>(&'a mut self, options: Option<&'a O>) -> RowInput<'a, O> {
        RowInput {
            table: self.table,
            mutation: self.mutation,
            columns: self.columns,
            names: self.names,
            data: &mut *self.data,
            options,
        }
    }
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

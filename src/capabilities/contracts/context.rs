use crate::table_definition::models::ColumnDeclaration;
use common::proto::kompress::tables_data::{PostTableDataResponse, PutTableDataResponse};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};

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

pub(crate) struct RowContext<'a, O> {
    pub table: TableContext<'a>,
    pub mutation: RowMutation,
    /// The after-write hook is saving results reached from another row.
    pub result_refresh: bool,
    pub record_id: Option<i64>,
    pub revision: i64,
    pub actor_id: Option<Uuid>,
    pub previous: Option<&'a PhysicalRow<Cell>>,
    pub changes: Option<&'a PhysicalRow<Cell>>,
    pub options: Option<&'a O>,
}

/// Input has passed public-name resolution. This hook may normalize values,
/// but must preserve physical keys and leave authorization to the platform
/// plus any additional domain checks.
pub(crate) struct RowInput<'a, O> {
    pub reference_match: common::proto::kompress::tables_data::ImportReferenceMatch,
    pub table: TableContext<'a>,
    pub mutation: RowMutation,
    pub columns: &'a [ColumnDeclaration],
    pub names: &'a ColumnNames,
    pub data: &'a mut PhysicalRow<Cell>,
    pub options: Option<&'a O>,
}

impl<T> RowContext<'_, T> {
    pub(in crate::capabilities) fn with_options<'a, O>(
        &'a self,
        options: Option<&'a O>,
    ) -> RowContext<'a, O> {
        RowContext {
            table: self.table,
            mutation: self.mutation,
            result_refresh: self.result_refresh,
            record_id: self.record_id,
            revision: self.revision,
            actor_id: self.actor_id,
            previous: self.previous,
            changes: self.changes,
            options,
        }
    }
}

impl<T> RowInput<'_, T> {
    pub(in crate::capabilities) fn with_options<'a, O>(
        &'a mut self,
        options: Option<&'a O>,
    ) -> RowInput<'a, O> {
        RowInput {
            reference_match: self.reference_match,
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
    BeforeRename,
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

#[derive(Clone, Copy)]
pub(crate) enum SaveOrigin<'a> {
    Direct,
    // A row can have both postings and recalculated inputs in the same save.
    Indirect {
        writer: (i64, i64),
        ledger_columns: &'a std::collections::BTreeSet<String>,
    },
}

/// Rows that modules make by themselves from other records. They come, change and
/// go with those records, so a person decides only about the records.
#[derive(Default)]
pub(crate) struct MadeRows {
    /// Everything that makes rows in this table now, by a name that a saved version
    /// can keep, with the columns by which it takes an existing row instead.
    pub makers: BTreeMap<String, Vec<Vec<i64>>>,
    /// Saving a record of these tables looks for its row in this table first.
    pub searched_from: BTreeSet<i64>,
    /// The requested rows that were made, with their maker and the record they follow.
    pub rows: BTreeMap<i64, MadeRow>,
}

pub(crate) struct MadeRow {
    pub maker: String,
    pub source: (i64, i64),
}

/// A record from before gets other linked rows, because the record it follows changed.
pub(crate) struct Relinked<'a> {
    pub table: i64,
    pub row: i64,
    /// Replaced links and all columns that follow them, including through other copies.
    pub replaced: &'a BTreeSet<i64>,
    /// Table, row and column of everything the same save decides anew, here and in
    /// the other rows that follow the same record.
    pub settled: &'a BTreeSet<(i64, i64, i64)>,
}

pub(crate) enum RecordEvent<'a> {
    // Deletions run before reference checks so modules can remove dependent rows.
    Saved {
        mutation: RowMutation,
        origin: SaveOrigin<'a>,
        previous: Option<&'a PhysicalRow<Cell>>,
        pool: &'a sqlx::PgPool,
        actor: Option<Uuid>,
        indexer: &'a tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    },
    Prepare { pool: &'a sqlx::PgPool, today: jiff::civil::Date, follows: &'a mut bool },
    Sealed { pool: &'a sqlx::PgPool, at: jiff::Timestamp, by: SealedBy },
}

/// The two ways in which a record is closed for good.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SealedBy {
    /// A provider accepted it.
    Delivery,
    /// Only a printed document was issued.
    Document,
}

/// Tables whose records a module issues itself, together with the rows below
/// them. Every profile can attach its own text templates to them.
#[derive(Default)]
pub(crate) struct IssuedTables {
    pub roots: BTreeSet<i64>,
    pub lists: BTreeSet<i64>,
}

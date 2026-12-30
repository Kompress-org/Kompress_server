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
    pub pass: Option<&'a crate::tables_data::protection::Pass>,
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
            pass: self.pass,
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
    // Imported rows run only the connections needed to settle their balances.
    Import { pending: &'a BTreeSet<i64> },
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

pub(crate) enum RecordEvent<'a> {
    // Deletions run before reference checks so modules can remove dependent rows.
    Saved {
        issued_sources: &'a [((i64, i64), (i64, i64))],
        mutation: RowMutation,
        origin: SaveOrigin<'a>,
        previous: Option<&'a PhysicalRow<Cell>>,
        pool: &'a sqlx::PgPool,
        actor: Option<Uuid>,
        indexer: &'a tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    },
    Sealed {
        pool: &'a sqlx::PgPool,
        at: jiff::Timestamp,
        by: SealedBy,
        /// The connection that posts the seal supplies the workspace for version rules.
        workspace: &'a mut Option<String>,
    },
}

/// The two ways in which a record is closed for good.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SealedBy {
    /// A provider accepted it.
    Delivery,
    /// Manual issue of a business record, independent of its file formats.
    Document,
}

/// Shared tables a module exposes as roots and lists for text attachments.
/// This is a catalog permission, independent of the source record's state.
#[derive(Default)]
pub(crate) struct IssuedTables {
    pub roots: BTreeSet<i64>,
    pub lists: BTreeSet<i64>,
}

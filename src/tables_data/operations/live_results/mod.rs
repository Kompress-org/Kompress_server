//! Keeps stored script results in step with the values they read.
//!
//! A script's result is stored with its row, so a change in another row has to
//! be followed to it: through LOOKUP links, linked values and the paths of
//! related aggregates. Each result waits for its inputs and each row is
//! validated once all its results are known. All of it belongs
//! to the transaction of the first change, so no reader sees a stale result.
//!
//! COPIED links keep the values they were given. A locked row or column keeps
//! its result too, except for columns chosen to stay live on a locked row.

mod hooks;
mod order;
mod readers;
mod refresh;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

use sqlx::{Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::ledgers::{Balance, TouchedTarget};
pub(super) use hooks::after_write;
pub(crate) use hooks::{changed as module_changed, journal_line};
use order::{Output, Work};
use super::put_table_data::EditHistory;
pub(super) use readers::Readers;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Local {
    Done,
    Inputs,
    All,
}

/// What a write did to its rows, in physical column names.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Changed {
    /// The row was created or deleted, so every sum over it changes.
    Whole,
    Columns(BTreeSet<String>),
}

/// Rows of one table that changed alike.
#[derive(Clone, Debug)]
pub(crate) struct Change {
    table: i64,
    rows: BTreeSet<i64>,
    changed: Changed,
    /// Rows the links pointed to before the write, by link column. A sum has
    /// to drop a row that moved elsewhere.
    previous: BTreeMap<String, BTreeSet<i64>>,
    local: Local,
}

impl Change {
    /// A row that was just created or deleted.
    pub(super) fn whole(table: i64, row: i64) -> Self {
        Self {
            table,
            rows: BTreeSet::from([row]),
            changed: Changed::Whole,
            previous: BTreeMap::new(),
            local: Local::Done,
        }
    }

    pub(super) fn updated(
        table: i64,
        row: i64,
        columns: BTreeSet<String>,
        before: &PhysicalRow<Cell>,
    ) -> Self {
        let previous = before
            .iter()
            .filter_map(|(name, cell)| Some((name.clone(), BTreeSet::from([cell.link_id()?]))))
            .collect();
        Self {
            table,
            rows: BTreeSet::from([row]),
            changed: Changed::Columns(columns),
            previous,
            local: Local::Done,
        }
    }

    fn inputs(table: i64, row: i64, columns: BTreeSet<String>, before: &PhysicalRow<Cell>) -> Self {
        Self { local: Local::Inputs, ..Self::updated(table, row, columns, before) }
    }

    fn balance((table, row, column): (i64, i64, String)) -> Self {
        Self {
            table,
            rows: BTreeSet::from([row]),
            changed: Changed::Columns(BTreeSet::from([column])),
            previous: BTreeMap::new(),
            local: Local::Inputs,
        }
    }

    /// Rows whose linked values read their targets again. `previous` has the
    /// rows that linked values pointed to until now.
    pub(super) fn reconnected(
        table: i64,
        rows: &[i64],
        outputs: BTreeSet<String>,
        previous: BTreeMap<String, BTreeSet<i64>>,
    ) -> Self {
        Self {
            table,
            rows: rows.iter().copied().collect(),
            changed: Changed::Columns(outputs),
            previous,
            local: Local::All,
        }
    }
}

/// Calculates rows again that a lock kept from following their inputs. What is
/// still held by something else keeps its result.
pub(crate) async fn catch_up(
    tx: &mut Transaction<'_, Postgres>,
    released: Vec<(i64, Vec<i64>)>,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let tables = released.iter().map(|(table, _)| *table).collect::<Vec<_>>();
    let active: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM active_table_definitions WHERE id = ANY($1)",
    )
    .bind(&tables)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut changes = Vec::new();
    for (table, rows) in released {
        if rows.is_empty() || !active.contains(&table) {
            continue;
        }
        // A sum may read a resumed LOOKUP on a line with no scripts at all.
        let lookups = crate::tables_data::row_locks::lookup_columns(&mut **tx, table).await?;
        changes.push(Change::reconnected(
            table, &rows, lookups.into_iter().collect(), BTreeMap::new(),
        ));
    }
    follow(tx, changes, &BTreeSet::new(), actor).await.map(|_| ())
}

pub(crate) fn newly_live<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    table: i64,
    added: BTreeSet<String>,
) -> Pin<Box<dyn Future<Output = Result<(), Status>> + Send + 'a>> {
    Box::pin(order::newly_live(tx, table, added))
}

/// Whether a posting into `targets` can change a result stored in another row.
pub(super) async fn postings_are_followed(
    tx: &mut Transaction<'_, Postgres>,
    targets: &[i64],
) -> Result<bool, Status> {
    Readers::default().follow_postings(tx, targets).await
}

/// Return every balance row touched, including postings by followed results.
pub(crate) fn follow<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    changes: Vec<Change>,
    ledgers: &'a BTreeSet<Balance>,
    actor: Option<Uuid>,
) -> Pin<Box<dyn Future<Output = Result<BTreeSet<TouchedTarget>, Status>> + Send + 'a>> {
    follow_from(tx, changes, ledgers, actor, None)
}

fn follow_from<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    changes: Vec<Change>,
    ledgers: &'a BTreeSet<Balance>,
    actor: Option<Uuid>,
    source: Option<TouchedTarget>,
) -> Pin<Box<dyn Future<Output = Result<BTreeSet<TouchedTarget>, Status>> + Send + 'a>> {
    Box::pin(order::run(tx, changes, ledgers, actor, source, None))
}

/// Keep the original write's history check and final callbacks while its
/// deferred results and their readers are calculated in dependency order.
pub(super) struct Saving<'a> {
    row: TouchedTarget,
    outputs: BTreeSet<Output>,
    readers: &'a Readers,
    before: &'a [crate::column_types::conversion::SavedConversion],
    history: Option<&'a EditHistory<'a>>,
    wrote_data: bool,
    pub(super) settled: bool,
    pub(super) changed: BTreeSet<String>,
    pub(super) effects: Vec<(i64, crate::steel::builtins::functions::ScriptLedgerEffects)>,
    pub(super) projections: Vec<super::link_projections::ProjectionWrite>,
}

impl<'a> Saving<'a> {
    pub(super) fn new(
        schema: &'a super::write_pipeline::WriteSchema,
        id: i64,
        before: &'a [crate::column_types::conversion::SavedConversion],
        history: Option<&'a EditHistory<'a>>,
        wrote_data: bool,
    ) -> Self {
        let mut outputs = schema.deferred.iter().cloned().map(Output::Script).collect::<BTreeSet<_>>();
        if schema.needs_settlement() {
            outputs.extend((0..schema.conversions.len()).map(Output::Convert));
            outputs.extend(schema.postings.iter().map(|posting| Output::Posting(posting.source.clone())));
        }
        Self {
            row: (schema.id, id), outputs, readers: &schema.readers, before, history, wrote_data,
            settled: false, changed: BTreeSet::new(), effects: Vec::new(), projections: Vec::new(),
        }
    }

    pub(super) fn follow<'b, 'c: 'b>(
        &'b mut self,
        tx: &'b mut Transaction<'c, Postgres>,
        change: Change,
        ledgers: &'b BTreeSet<Balance>,
        actor: Option<Uuid>,
    ) -> Pin<Box<dyn Future<Output = Result<BTreeSet<TouchedTarget>, Status>> + Send + 'b>> {
        Box::pin(order::run(tx, vec![change], ledgers, actor, None, Some(self)))
    }
}

pub(super) async fn current_values(
    tx: &mut Transaction<'_, Postgres>,
    schema: &super::write_pipeline::WriteSchema,
    id: i64,
) -> Result<PhysicalRow<Cell>, Status> {
    refresh::read(tx, schema, id).await?.map(|(values, _, _)| values)
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674"))
}

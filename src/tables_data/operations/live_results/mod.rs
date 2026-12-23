//! Keeps stored script results in step with the values they read.
//!
//! A script's result is stored with its row, so a change in another row has to
//! be followed to it: through LOOKUP links, linked values and the paths of
//! related aggregates. Every row reached is evaluated again with the ordinary
//! write stages, and what changes there is followed in turn. All of it belongs
//! to the transaction of the first change, so no reader sees a stale result.
//!
//! COPIED links keep the values they were given. Frozen rows refresh only
//! the results selected in the table lifecycle policy.

mod readers;
mod refresh;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;

use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::ledger_review::Effects;
use super::write_pipeline::WriteSchema;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::ledgers::TouchedTarget;
use crate::tables_data::row_locks::OwnerChain;
use readers::Readers;

/// One row's result may settle in a few steps when formulas share inputs. A
/// row that keeps changing depends on its own result.
const MAX_CHANGES_PER_ROW: usize = 25;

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
    /// The rows' own scripts have not seen the change yet.
    unsettled: bool,
    lookup_only: bool,
}

impl Change {
    /// A row that was just created or deleted.
    pub(super) fn whole(table: i64, row: i64) -> Self {
        Self {
            table,
            rows: BTreeSet::from([row]),
            changed: Changed::Whole,
            previous: BTreeMap::new(),
            unsettled: false,
            lookup_only: false,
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
            unsettled: false,
            lookup_only: false,
        }
    }

    /// Rows whose linked values read their targets again.
    pub(super) fn reconnected(table: i64, rows: &[i64], outputs: BTreeSet<String>) -> Self {
        Self {
            table,
            rows: rows.iter().copied().collect(),
            changed: Changed::Columns(outputs),
            previous: BTreeMap::new(),
            unsettled: true,
            lookup_only: false,
        }
    }
}

/// What the imported rows changed since the last recalculation.
#[derive(Default)]
pub(crate) struct ImportChanges {
    pub(super) rows: Vec<Change>,
    pub(super) ledgers: BTreeSet<TouchedTarget>,
}

impl ImportChanges {
    pub(crate) async fn follow(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        actor: Uuid,
    ) -> Result<(), Status> {
        let Self { rows, ledgers } = std::mem::take(self);
        follow(tx, rows, &ledgers, Some(actor)).await
    }
}

/// Recalculates everything that reads the changed rows or the `ledgers` rows a
/// posting touched. The ledger refresh has already settled the latter's own
/// scripts.
pub(crate) fn follow<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    changes: Vec<Change>,
    ledgers: &'a BTreeSet<TouchedTarget>,
    actor: Option<Uuid>,
) -> Pin<Box<dyn Future<Output = Result<(), Status>> + Send + 'a>> {
    follow_edit(tx, changes, ledgers, actor, Review::default())
}

#[derive(Default)]
pub(super) struct Review<'a> {
    pub document: Option<TouchedTarget>,
    pub effects: Option<&'a mut Effects>,
    pub rate_changes: Option<Vec<crate::modules::accounting::posting::AmountChange>>,
}

pub(super) fn document(table: i64, row: i64, owners: Option<&OwnerChain>) -> TouchedTarget {
    match owners.and_then(|owners| owners.levels.last()) {
        Some(root) => (root.table_id, root.rows[0].id),
        None => (table, row),
    }
}

pub(super) fn follow_edit<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    mut changes: Vec<Change>,
    ledgers: &'a BTreeSet<TouchedTarget>,
    actor: Option<Uuid>,
    mut review: Review<'a>,
) -> Pin<Box<dyn Future<Output = Result<(), Status>> + Send + 'a>> {
    Box::pin(async move {
        let mut required = false;
        // A copied-field refresh reviews only its direct ledger targets.
        let mut effects = review.effects.as_deref_mut().filter(|_| review.document.is_some());
        for change in &mut changes {
            change.lookup_only = review.document.is_some();
        }
        let mut readers = Readers::default();
        let mut schemas = HashMap::<i64, WriteSchema>::new();
        let mut counts = HashMap::<TouchedTarget, usize>::new();
        let mut pending = changes;
        pending.extend(readers.ledger_changes(tx, ledgers).await?);
        while !pending.is_empty() {
            let stale = readers.stale_rows(tx, pending).await?;
            pending = Vec::new();
            for ((table, row), lookup_only) in stale {
                if !schemas.contains_key(&table) {
                    schemas.insert(table, refresh::load_schema(tx, table).await?);
                }
                let schema = &schemas[&table];
                let Some(mut refreshed) = refresh::row(tx, schema, row, actor, effects.as_deref_mut(), review.rate_changes.as_mut()).await? else {
                    continue;
                };
                let count = counts.entry((table, row)).or_default();
                *count += 1;
                if *count > MAX_CHANGES_PER_ROW {
                    return Err(crate::i18n::status_args(
                        Code::FailedPrecondition,
                        "server-live-result-cycle",
                        &[("table", schema.table.table_name.clone()), ("row", row.to_string())],
                    ));
                }
                if lookup_only && refreshed.amount_document.is_some_and(|root| Some(root) != review.document) {
                    required = true;
                }
                if let Some(effects) = effects.as_deref_mut() {
                    effects.touched.extend(&refreshed.ledgers);
                }
                refreshed.change.lookup_only = lookup_only;
                pending.push(refreshed.change);
                pending.extend(readers.ledger_changes(tx, &refreshed.ledgers).await?);
            }
        }
        let amounts = review.rate_changes.unwrap_or_default();
        required |= !amounts.is_empty();
        if let Some(effects) = review.effects {
            effects.posted(tx, amounts).await?;
            effects.required |= required;
            effects.finish(tx, ledgers).await?;
        } else if required {
            return Err(super::owner_move::required());
        }
        Ok(())
    })
}

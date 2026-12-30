//! Keeps stored script results in step with the values they read.
//!
//! A script's result is stored with its row, so a change in another row has to
//! be followed to it: through LOOKUP links, linked values and the paths of
//! related aggregates. Each result waits for its inputs and each row is
//! validated once all its results are known. All of it belongs
//! to the transaction of the first change, so no reader sees a stale result.
//!
//! COPIED links keep the values they were given. A locked row or column keeps
//! its result too.

mod hooks;
mod order;
mod readers;
mod refresh;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

use sqlx::{Acquire, Postgres, Transaction};
use crate::error::internal;
use crate::tables_data::row_locks::{self, TreeRows};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::ledgers::{TouchedTarget, TouchedTargets};
pub(super) use hooks::{Results, after_write, run as run_callbacks};
use order::{Output, Work};
pub(super) use readers::Readers;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Local {
    Done(BTreeSet<String>),
    Inputs(BTreeSet<String>),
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
            lookup_only: false,
            local: Local::Done(BTreeSet::new()),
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
            lookup_only: false,
            local: Local::Done(BTreeSet::new()),
        }
    }

    /// The save has already evaluated its local inputs. Keep its virtual
    /// columns and old links, and let the database tell us about restores
    /// and other rows written in the same step. Postings come afterwards.
    pub(super) async fn saved(
        mut self,
        tx: &mut Transaction<'_, Postgres>,
        lookup_only: bool,
        unchanged_linked_values: BTreeSet<String>,
        period_date: Option<(i64, &Cell)>,
    ) -> Result<Vec<Self>, Status> {
        self.local = Local::Done(unchanged_linked_values);
        self.lookup_only = lookup_only;
        let mut changes = Vec::new();
        let mut recorded = false;
        for change in take(tx).await? {
            if change.table != self.table || change.rows != self.rows {
                changes.push(change);
                continue;
            }
            recorded = true;
            match (&mut self.changed, change.changed) {
                (_, Changed::Whole) => self.changed = Changed::Whole,
                (Changed::Columns(columns), Changed::Columns(more)) => columns.extend(more),
                _ => {}
            }
            for (name, ids) in change.previous {
                self.previous.entry(name).or_default().extend(ids);
            }
        }
        if recorded {
            changes.push(self);
        } else if let Some((schema, cell)) = period_date
            && matches!(&self.changed, Changed::Columns(columns) if !columns.is_empty())
        {
            // An override or source pin can change without changing a stored value.
            let date = match cell {
                Cell::Empty => None,
                Cell::Temporal(value) => Some(value.parse::<jiff::civil::Date>().map_err(internal)?),
                _ => return Err(internal("Expected a date in the period column")),
            };
            crate::capabilities::for_schema_on(&mut **tx, schema).await?.period_guard()?
                .ensure_dates_mutable(tx, schema, &BTreeSet::from([date])).await?;
        }
        Ok(changes)
    }

    fn inputs(table: i64, row: i64, columns: BTreeSet<String>, before: &PhysicalRow<Cell>) -> Self {
        Self { local: Local::Inputs(BTreeSet::new()), ..Self::updated(table, row, columns, before) }
    }

    fn balance((table, row, column): (i64, i64, String)) -> Self {
        Self {
            table,
            rows: BTreeSet::from([row]),
            changed: Changed::Columns(BTreeSet::from([column])),
            previous: BTreeMap::new(),
            lookup_only: false,
            local: Local::Inputs(BTreeSet::new()),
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
    calculate(tx, released, actor, &mut Review::default()).await
}

/// Reconnect every eligible row together. Probe the normal suspension trigger
/// first so version history can still read the old values of changed rows.
pub(crate) async fn unlock(
    tx: &mut Transaction<'_, Postgres>,
    released: TreeRows,
    actor: Option<Uuid>,
    review: &mut Review<'_>,
) -> Result<(), Status> {
    let mut groups = BTreeMap::<i64, BTreeSet<i64>>::new();
    for (table, ids) in released {
        groups.entry(table).or_default().extend(ids);
    }
    let mut held = Vec::new();
    let mut released = Vec::new();
    for (table, ids) in groups {
        let ids = ids.into_iter().collect::<Vec<_>>();
        // A column lock does not capture LOOKUPs. Keep enforcing its named
        // columns, but resume the rest when a temporary freeze ends. Sales
        // and period suspensions still have their own entries in $holds.
        let rows: Vec<i64> = sqlx::query_scalar(
            "SELECT row_id FROM table_row_lookup_suspensions h
             WHERE table_definition_id = $1 AND row_id = ANY($2)
               AND (lookup_values -> '$holds' <@ $3)
               AND EXISTS (SELECT 1 FROM active_table_definitions WHERE id = $1 AND schema_id = h.schema_id)
               AND NOT EXISTS (SELECT 1 FROM table_row_locks l
                               WHERE l.schema_id = h.schema_id AND l.table_definition_id = $1 AND l.row_id = h.row_id
                                 AND l.lock_level <> 'columns')
             ORDER BY row_id FOR UPDATE",
        ).bind(table).bind(&ids).bind(serde_json::json!([row_locks::LookupHold::Manual]))
            .fetch_all(&mut **tx).await.map_err(internal)?;
        if !rows.is_empty() {
            let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
            let open = row_locks::open_rows(tx, &source, table, &rows).await?;
            if !open.is_empty() {
                held.push((table, open));
            }
        }
        released.push((table, ids));
    }
    if !held.is_empty() {
        let mut saved = BTreeMap::new();
        for (table, ids) in &held {
            saved.insert(*table, row_locks::lookup_values(tx, *table, ids).await?);
        }
        let mut probe = tx.begin().await.map_err(internal)?;
        sqlx::query("SELECT * FROM public.take_live_changes()").execute(&mut *probe).await.map_err(internal)?;
        reconnect(&mut probe, &held).await?;
        let mut columns = BTreeMap::new();
        // A formula can read a linked field directly, with no projected column.
        let mut probe_review = Review { changed: Some(&mut columns), ..Default::default() };
        follow(&mut probe, Vec::new(), TouchedTargets::default(), actor, None, &mut probe_review).await?;
        let mut renamed = BTreeMap::new();
        for (table, ids) in &held {
            let live = row_locks::lookup_values(&mut probe, *table, ids).await?;
            for (key, before) in &saved[table].outputs {
                if live.outputs.get(key) != Some(before) {
                    columns.entry((*table, key.0)).or_default().insert(key.1.clone());
                }
            }
            for (key, before) in &saved[table].labels {
                let Some(after) = live.labels.get(key) else { continue };
                if before != after {
                    let (id, name, target) = key;
                    columns.entry((*table, *id)).or_default().insert(name.clone());
                    renamed.entry((*table, *id)).or_insert_with(Vec::new)
                        .push((name.clone(), *target, before.clone(), after.clone()));
                }
            }
        }
        probe.rollback().await.map_err(internal)?;
        columns.retain(|(table, id), _| held.iter().any(|(t, ids)| t == table && ids.binary_search(id).is_ok()));
        if !columns.is_empty() {
            review.required = true;
            Box::pin(super::ledger_review::before_unlock(tx, &columns, renamed, review.effects.as_deref_mut())).await?;
        }
        reconnect(tx, &held).await?;
    }
    review.unlocking = true;
    let result = calculate(tx, released, actor, review).await;
    review.unlocking = false;
    result
}

async fn reconnect(tx: &mut Transaction<'_, Postgres>, held: &TreeRows) -> Result<(), Status> {
    for (table, ids) in held {
        sqlx::query("DELETE FROM table_row_lookup_suspensions WHERE table_definition_id = $1 AND row_id = ANY($2)")
            .bind(table).bind(ids).execute(&mut **tx).await.map_err(internal)?;
    }
    Ok(())
}

async fn calculate(
    tx: &mut Transaction<'_, Postgres>,
    released: TreeRows,
    actor: Option<Uuid>,
    review: &mut Review<'_>,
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
        // A new formula or a released column lock needs evaluation even
        // without a row write. The suspension trigger supplies moved links.
        changes.push(Change {
            table,
            rows: rows.into_iter().collect(),
            changed: Changed::Columns(BTreeSet::new()),
            previous: BTreeMap::new(),
            lookup_only: false,
            local: Local::All,
        });
    }
    follow(tx, changes, TouchedTargets::default(), actor, None, review).await.map(|_| ())
}

/// Drain exactly the writes made since the last step, including trigger and
/// module writes. A NULL column list means the row entered or left the table.
async fn take(tx: &mut Transaction<'_, Postgres>) -> Result<Vec<Change>, Status> {
    type Previous = sqlx::types::Json<BTreeMap<String, i64>>;
    type Held = sqlx::types::Json<BTreeMap<String, serde_json::Value>>;
    type Dates = Vec<Option<jiff_sqlx::Date>>;
    let rows = sqlx::query_as::<_, (
        i64, i64, Option<Vec<String>>, Option<Previous>, bool, Option<Held>, Option<i64>, Option<Dates>,
    )>(
        "SELECT * FROM public.take_live_changes()",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut released = BTreeMap::<_, Vec<_>>::new();
    let mut changes = Vec::with_capacity(rows.len());
    let mut guarded = BTreeMap::<_, BTreeSet<_>>::new();
    for (table, row, columns, previous, all, held, schema, dates) in rows {
        if let (Some(schema), Some(dates)) = (schema, dates) {
            guarded.entry(schema).or_default().extend(dates.into_iter().map(|date| date.map(|d| d.to_jiff())));
        }
        if let Some(held) = held && !held.is_empty() {
            released.entry(table).or_default().push((row, changes.len(), held.0));
        }
        changes.push(Change {
            table,
            rows: BTreeSet::from([row]),
            changed: columns.map_or(Changed::Whole, |names| Changed::Columns(names.into_iter().collect())),
            previous: previous.into_iter().flat_map(|ids| ids.0)
                .map(|(name, id)| (name, BTreeSet::from([id]))).collect(),
            lookup_only: false,
            local: if all { Local::All } else { Local::Inputs(BTreeSet::new()) },
        });
    }
    for (schema, dates) in guarded {
        crate::capabilities::for_schema_on(&mut **tx, schema).await?.period_guard()?
            .ensure_dates_mutable(tx, schema, &dates).await?;
    }
    for (table, rows) in released {
        let ids = rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>();
        let outputs = rows[0].2.keys().cloned().collect::<Vec<_>>();
        let live = crate::tables_data::row_locks::live_lookup_values(tx, table, &ids, &outputs).await?;
        for (id, index, held) in rows {
            let Some(current) = live.get(&id) else { continue };
            changes[index].changed = Changed::Columns(held.into_iter().filter_map(|(name, value)| {
                (current.get(&name) != Some(&value)).then_some(name)
            }).collect());
        }
    }
    Ok(changes)
}

pub(crate) async fn settle(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    settle_with_pass(tx, actor, None).await
}

pub(crate) async fn settle_with_pass(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    pass: Option<std::sync::Arc<crate::tables_data::protection::Pass>>,
) -> Result<(), Status> {
    let mut review = Review { pass, ..Default::default() };
    follow(tx, Vec::new(), TouchedTargets::default(), actor, None, &mut review).await.map(|_| ())
}

pub(super) fn document(table: i64, row: i64, owners: Option<&crate::tables_data::row_locks::OwnerChain>) -> TouchedTarget {
    match owners.and_then(|owners| owners.levels.last()) {
        Some(root) => (root.table_id, root.rows[0].id),
        None => (table, row),
    }
}

/// One edit may run the graph again after a callback. Keep its decision and
/// first snapshots through the last round.
#[derive(Default)]
pub(crate) struct Review<'a> {
    pub pass: Option<std::sync::Arc<crate::tables_data::protection::Pass>>,
    pub document: Option<TouchedTarget>,
    pub(super) results: Option<&'a mut Results>,
    pub(super) effects: Option<&'a mut super::ledger_review::Effects>,
    pub required: bool,
    pub(super) unlocking: bool,
    pub(super) changed: Option<&'a mut BTreeMap<TouchedTarget, BTreeSet<String>>>,
    pub rate_changes: Option<Vec<crate::modules::accounting::posting::AmountChange>>,
}

/// Keep the same engine through the last callback so its cycle check spans
/// every batch. Box the call because callbacks can themselves release locks.
pub(super) fn follow<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    mut changes: Vec<Change>,
    ledgers: TouchedTargets,
    actor: Option<Uuid>,
    source: Option<TouchedTarget>,
    review: &'a mut Review<'_>,
) -> Pin<Box<dyn Future<Output = Result<TouchedTargets, Status>> + Send + 'a>> {
    Box::pin(async move {
        changes.extend(take(tx).await?);
        if changes.is_empty() {
            if let Some(results) = &mut review.results {
                results.postings(&ledgers);
            }
            return Ok(ledgers);
        }
        order::run(tx, changes, ledgers, actor, source, &mut BTreeMap::new(), review).await
    })
}

/// Keep the original write's final callbacks while its
/// deferred results and their readers are calculated in dependency order.
pub(super) struct Saving<'a> {
    pub(super) site: crate::table_validation::calculated::CheckSite<'a>,
    pub(super) import_index: Option<usize>,
    row: TouchedTarget,
    outputs: BTreeSet<Output>,
    readers: &'a Readers,
    rate_supplied: bool,
    date_supplied: bool,
    pub(super) changed: BTreeSet<String>,
    pub(super) effects: Vec<(i64, crate::steel::builtins::functions::ScriptLedgerEffects)>,
    pub(super) projections: Vec<super::link_projections::ProjectionWrite>,
}

impl<'a> Saving<'a> {
    pub(super) fn new(
        schema: &'a super::write_pipeline::WriteSchema,
        id: i64,
        changes: &PhysicalRow<Cell>,
        site: crate::table_validation::calculated::CheckSite<'a>,
    ) -> Self {
        let mut outputs = schema.deferred.iter().cloned().map(Output::Script).collect::<BTreeSet<_>>();
        if !schema.deferred.is_empty() {
            outputs.extend(schema.postings.iter().map(|posting| Output::Posting(posting.source.clone())));
        }
        Self {
            site, import_index: None, row: (schema.id, id), outputs, readers: &schema.readers,
            date_supplied: schema.rate.as_ref().is_some_and(|rate| changes.contains_key(&rate.date)),
            rate_supplied: schema.rate.as_ref().is_some_and(|rate| changes.contains_key(&rate.rate)),
            changed: BTreeSet::new(), effects: Vec::new(), projections: Vec::new(),
        }
    }

    pub(super) fn follow<'b, 'c: 'b>(
        saves: &'b mut BTreeMap<TouchedTarget, Self>,
        tx: &'b mut Transaction<'c, Postgres>,
        mut changes: Vec<Change>,
        ledgers: TouchedTargets,
        actor: Option<Uuid>,
        review: &'b mut Review<'_>,
    ) -> Pin<Box<dyn Future<Output = Result<TouchedTargets, Status>> + Send + 'b>> {
        Box::pin(async move {
            if !ledgers.rows.is_empty() {
                changes.extend(take(tx).await?);
            }
            order::run(tx, changes, ledgers, actor, None, saves, review).await
        })
    }
}

pub(super) async fn current_values(
    tx: &mut Transaction<'_, Postgres>,
    schema: &super::write_pipeline::WriteSchema,
    id: i64,
) -> Result<PhysicalRow<Cell>, Status> {
    refresh::read(tx, schema, id).await?.map(|(values, _)| values)
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674"))
}

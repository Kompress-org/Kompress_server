//! Expand column dependencies only where a changed row reaches them. Working
//! directly on (row, output) also orders recursive columns: a parent waits for
//! each affected child, even when both hold the very same formula.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::super::write_pipeline::{RateInput, WriteSchema};
use super::{Change, Changed, Readers, Review, Saving, refresh};
use crate::ledgers::TouchedTarget;
use crate::tables_data::row_locks::ResultColumns;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Output {
    Script(String),
    Posting(String),
    Rate,
}

#[derive(Default)]
pub(super) struct Dirty {
    pub(super) lookup_only: bool,
    pub(super) rate_input: RateInput,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Work {
    pub(super) row: TouchedTarget,
    pub(super) output: Output,
}

#[derive(Default)]
struct Plan {
    inputs: BTreeMap<Work, BTreeSet<Work>>,
    links: BTreeSet<Work>,
}

#[derive(Default)]
struct Engine {
    readers: Readers,
    editing: BTreeSet<TouchedTarget>,
    schemas: HashMap<i64, WriteSchema>,
    rows: BTreeMap<TouchedTarget, Option<refresh::Row>>,
    dirty: BTreeMap<Work, Dirty>,
    completed: BTreeSet<Work>,
    finished: BTreeSet<TouchedTarget>,
    touched: BTreeSet<TouchedTarget>,
}

impl Engine {
    async fn open(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        work: &Work,
    ) -> Result<bool, Status> {
        let (table, id) = work.row;
        if !self.schemas.contains_key(&table) {
            self.schemas
                .insert(table, refresh::load_schema(tx, table).await?);
        }
        if !self.rows.contains_key(&work.row) {
            self.rows.insert(
                work.row,
                refresh::open(
                    tx,
                    &self.schemas[&table],
                    id,
                    self.editing.contains(&work.row),
                )
                .await?,
            );
        }
        let Some(row) = &self.rows[&work.row] else {
            return Ok(false);
        };
        Ok(match &work.output {
            Output::Script(name) => row.scope.allows(name) && !row.held.contains(name),
            Output::Posting(_) => matches!(row.scope, ResultColumns::Open),
            Output::Rate => matches!(row.scope, ResultColumns::Open)
                && self.schemas[&table].rate.as_ref().is_some_and(|rate| {
                    !row.held.contains(&rate.date) && !row.held.contains(&rate.rate)
                }),
        })
    }

    fn cycle(&self, work: &Work) -> Status {
        crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-live-result-cycle",
            &[
                ("table", self.schemas[&work.row.0].table.table_name.clone()),
                ("row", work.row.1.to_string()),
            ],
        )
    }

    async fn collect(&mut self, tx: &mut Transaction<'_, Postgres>) -> Result<Plan, Status> {
        let mut plan = Plan::default();
        let mut pending = self.dirty.keys().cloned().collect::<BTreeSet<_>>();
        let mut seen = BTreeSet::new();
        while let Some(work) = pending.pop_first() {
            if !seen.insert(work.clone()) || !self.open(tx, &work).await? {
                continue;
            }
            plan.inputs.entry(work.clone()).or_default();
            let (table, id) = work.row;
            let row = self.rows[&work.row].as_ref().unwrap();
            let schema = &self.schemas[&table];
            // A missing quote can become available between two saves.
            if work.output != Output::Rate && !self.editing.contains(&work.row)
                && let Some(cause) = self.dirty.get(&work)
                && let Some(rate) = &schema.rate
                && (row.before[&rate.rate].is_empty()
                    || (row.manual.contains(&rate.rate) && row.before[&rate.date].is_empty()))
            {
                let rate = Work { row: work.row, output: Output::Rate };
                if !self.completed.contains(&rate) {
                    let lookup_only = cause.lookup_only;
                    self.dirty.entry(rate.clone()).or_default().lookup_only |= lookup_only;
                    pending.insert(rate);
                }
            }
            let mut possible = if matches!(row.scope, ResultColumns::Open) {
                self.readers.targets(tx, &work).await?
            } else {
                Vec::new()
            };
            match &work.output {
                Output::Script(name) if !row.manual.contains(name) => {
                    let columns = BTreeSet::from([name.clone()]);
                    if schema.logical_types[name].link_target().is_some() {
                        plan.links.insert(work.clone());
                    }
                    possible.push(Change::inputs(table, id, columns, &row.before));
                }
                Output::Rate => {
                    let rate = schema.rate.as_ref().unwrap();
                    let columns = BTreeSet::from([rate.date.clone(), rate.rate.clone()]);
                    possible.push(Change::inputs(table, id, columns, &row.before));
                }
                _ => {}
            }
            for reader in self.readers.stale(tx, possible).await?.into_keys() {
                if self.open(tx, &reader).await? {
                    plan.inputs
                        .entry(reader.clone())
                        .or_default()
                        .insert(work.clone());
                    pending.insert(reader);
                }
            }
        }
        Ok(plan)
    }

    async fn apply(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        work: &Work,
        saving: Option<&mut Saving<'_>>,
        review: &mut Review<'_>,
        dirty: Dirty,
    ) -> Result<bool, Status> {
        if self.finished.contains(&work.row) || !self.completed.insert(work.clone()) {
            return Err(self.cycle(work));
        }
        let (table, id) = work.row;
        let schema = &self.schemas[&table];
        let row = self.rows.get_mut(&work.row).unwrap().as_mut().unwrap();
        // Copied-field reviews include only the edited row's own postings.
        let mut effects = review.effects.as_deref_mut()
            .filter(|_| saving.is_some() || review.document.is_some());
        let ledgers = row.apply(tx, schema, id, &work.output, &dirty, saving, effects.as_deref_mut()).await?;
        if let Some(effects) = effects {
            effects.touched.extend(&ledgers);
        }
        self.touched.extend(ledgers);
        if work.output == Output::Rate && review.document.is_some()
            && let Some(rate) = &schema.rate
            && row.changed.contains(&rate.rate) && !row.before[&rate.rate].is_empty()
        {
            review.rate_changes.get_or_insert_default();
        }
        // Only readers of the written columns become dirty. The output
        // itself is complete, and reaching it through an input is a cycle.
        let mut changes = super::take(tx).await?;
        // A posting breaks the path. Only the result on this row carries it on.
        if dirty.lookup_only {
            for change in &mut changes {
                if change.table == table && change.rows.contains(&id) {
                    change.lookup_only = true;
                    if let Changed::Columns(columns) = &change.changed
                        && columns.iter().any(|name| schema.logical_types.get(name).is_some_and(|ty| ty.is_numeric()))
                        && review.document != Some(row.document)
                    {
                        review.required = true;
                    }
                }
            }
        }
        let changed = !changes.is_empty();
        for (reader, cause) in self.readers.stale(tx, changes).await? {
            if self.open(tx, &reader).await? {
                if self.completed.contains(&reader) {
                    return Err(self.cycle(&reader));
                }
                let dirty = self.dirty.entry(reader).or_default();
                dirty.lookup_only |= cause.lookup_only;
                dirty.rate_input = dirty.rate_input.max(cause.rate_input);
            }
        }
        Ok(changed)
    }
}

impl Plan {
    /// Settle calculated links and their prerequisites first. A move can
    /// introduce a reader under a different parent or remove an old edge.
    fn ready(&self) -> Option<Work> {
        let mut priority = self.links.clone();
        let mut pending = self.links.clone();
        while let Some(work) = pending.pop_first() {
            for input in &self.inputs[&work] {
                if priority.insert(input.clone()) {
                    pending.insert(input.clone());
                }
            }
        }
        self.inputs
            .iter()
            .filter(|(_, inputs)| inputs.is_empty())
            .min_by_key(|(work, _)| !priority.contains(*work))
            .map(|(work, _)| work.clone())
    }

    /// A new contribution can be zero. If its only missing inputs are
    /// the sums it feeds, try it once. A sum that moves will immediately
    /// reach the completed contribution again and refuse the cycle.
    fn new_contribution(&self, engine: &Engine, sums: &BTreeSet<Work>) -> Option<Work> {
        engine.dirty.keys().find(|work| {
            engine.editing.contains(&work.row) && matches!(work.output, Output::Script(_))
                && !self.links.contains(*work)
                && self.inputs.get(*work).is_some_and(|inputs| inputs.iter().all(|sum| {
                    sums.contains(sum) && sum.row != work.row && self.inputs[sum].contains(*work)
                }))
        }).cloned()
    }

    fn remove(&mut self, work: &Work) {
        self.inputs.remove(work);
        self.links.remove(work);
        for inputs in self.inputs.values_mut() {
            inputs.remove(work);
        }
    }
}

pub(super) async fn run(
    tx: &mut Transaction<'_, Postgres>,
    changes: Vec<Change>,
    balances: &BTreeSet<TouchedTarget>,
    actor: Option<Uuid>,
    source: Option<TouchedTarget>,
    saves: &mut BTreeMap<TouchedTarget, Saving<'_>>,
    review: &mut Review<'_>,
) -> Result<BTreeSet<TouchedTarget>, Status> {
    let membership = balances.is_empty()
        && changes
            .iter()
            .all(|change| change.changed == Changed::Whole);
    let mut engine = Engine {
        editing: saves.keys().copied().collect(),
        readers: saves.values().next().map(|save| save.readers.clone()).unwrap_or_default(),
        ..Default::default()
    };
    engine.finished.extend(source);
    engine.touched.extend(balances);
    engine.dirty = engine.readers.stale(tx, changes).await?;
    settle(tx, engine, membership, actor, saves, review).await
}

/// A policy change resumes only the newly selected formulas on waiting rows.
/// Ledger columns receive their values from postings, never from this scan.
pub(super) async fn newly_live(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    mut added: BTreeSet<String>,
) -> Result<(), Status> {
    if added.is_empty() {
        return Ok(());
    }
    let schema = refresh::load_schema(tx, table).await?;
    added.retain(|column| schema.has_script(column));
    if added.is_empty() {
        return Ok(());
    }
    let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} current_rows WHERE NOT deleted ORDER BY id", schema.source.read_sql(),
    )))
    .fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut engine = Engine::default();
    let written = super::take(tx).await?;
    engine.dirty = engine.readers.stale(tx, written).await?;
    for id in ids {
        if let Some(row) = refresh::open(tx, &schema, id, false).await?
            && matches!(row.scope, ResultColumns::Chosen(_))
        {
            engine.rows.insert((table, id), Some(row));
            engine.dirty.extend(added.iter().map(|name| (Work {
                row: (table, id), output: Output::Script(name.clone()),
            }, Dirty::default())));
        }
    }
    engine.schemas.insert(table, schema);
    settle(tx, engine, false, None, &mut BTreeMap::new(), &mut Review::default()).await.map(|_| ())
}

async fn settle(
    tx: &mut Transaction<'_, Postgres>,
    mut engine: Engine,
    membership: bool,
    actor: Option<Uuid>,
    saves: &mut BTreeMap<TouchedTarget, Saving<'_>>,
    review: &mut Review<'_>,
) -> Result<BTreeSet<TouchedTarget>, Status> {
    let mut sums = if membership {
        engine.dirty.keys().cloned().collect()
    } else {
        BTreeSet::new()
    };

    for save in saves.values() {
        for output in &save.outputs {
            engine.dirty.entry(Work {
                row: save.row,
                output: output.clone(),
            }).or_insert_with(|| Dirty { lookup_only: review.document.is_some(), ..Default::default() });
        }
    }

    loop {
        // Each pass consumes a node or rejects a loop. A link move can rebuild
        // the remaining edges, but never runs a completed output twice. The rows,
        // declared outputs and posting origins in this transaction are finite.
        while !engine.dirty.is_empty() {
            let mut plan = engine.collect(tx).await?;
            engine.dirty.retain(|work, _| plan.inputs.contains_key(work));
            while !engine.dirty.is_empty() {
                let Some(work) = plan.ready().or_else(|| plan.new_contribution(&engine, &sums)) else {
                    let (work, dirty) = engine.dirty.pop_first().unwrap();
                    // Adding an empty contribution can leave a recursive sum
                    // exactly as it was. No input changed around that loop.
                    if sums.remove(&work)
                        && matches!(work.output, Output::Script(_))
                        && !engine
                            .apply(tx, &work, saves.get_mut(&work.row), review, dirty)
                            .await?
                    {
                        plan.remove(&work);
                        continue;
                    }
                    return Err(engine.cycle(&work));
                };
                let link = plan.links.contains(&work);
                plan.remove(&work);
                if let Some(dirty) = engine.dirty.remove(&work)
                    && engine
                        .apply(tx, &work, saves.get_mut(&work.row), review, dirty)
                        .await?
                    && (link || engine.dirty.keys().any(|reader| !plan.inputs.contains_key(reader)))
                {
                    break;
                }
            }
        }
        // A callback can start another set of changes. Finish each row
        // once. A posting reaching its own input would revisit a finished
        // row and is refused, so callbacks cannot keep each other running.
        let finished = engine.finished.len();
        for (key @ (table, id), row) in std::mem::take(&mut engine.rows) {
            if let Some(row) = row
                && !row.changed.is_empty()
            {
                if let Some(save) = saves.get_mut(&key) {
                    save.changed.extend(row.changed);
                    continue;
                }
                engine.finished.insert(key);
                row.finish(tx, &engine.schemas[&table], id, actor, review).await?;
            }
        }
        if engine.finished.len() == finished {
            return Ok(engine.touched);
        }
        let posted = super::take(tx).await?;
        if posted.is_empty() {
            return Ok(engine.touched);
        }
        sums.clear();
        engine.dirty = engine.readers.stale(tx, posted).await?;
    }
}

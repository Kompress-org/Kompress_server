//! Expand column dependencies only where a changed row reaches them. Working
//! directly on (row, output) also orders recursive columns: a parent waits for
//! each affected child, even when both hold the very same formula.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::super::write_pipeline::WriteSchema;
use super::{Change, Changed, Readers, Saving, refresh};
use crate::ledgers::TouchedTarget;
use crate::tables_data::row_locks::ResultColumns;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Output {
    Script(String),
    Posting(String),
    Convert(usize),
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
    editing: Option<TouchedTarget>,
    schemas: HashMap<i64, WriteSchema>,
    rows: BTreeMap<TouchedTarget, Option<refresh::Row>>,
    dirty: BTreeSet<Work>,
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
                    self.editing == Some(work.row),
                )
                .await?,
            );
        }
        let Some(row) = &self.rows[&work.row] else {
            return Ok(false);
        };
        Ok(match &work.output {
            Output::Script(name) => row.scope.allows(name) && !row.held.contains(name),
            Output::Posting(_) | Output::Convert(_) => matches!(row.scope, ResultColumns::Open),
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
        let mut pending = self.dirty.clone();
        let mut seen = BTreeSet::new();
        while let Some(work) = pending.pop_first() {
            if !seen.insert(work.clone()) || !self.open(tx, &work).await? {
                continue;
            }
            plan.inputs.entry(work.clone()).or_default();
            let (table, id) = work.row;
            let row = self.rows[&work.row].as_ref().unwrap();
            let schema = &self.schemas[&table];
            let mut possible = if matches!(row.scope, ResultColumns::Open) {
                self.readers.targets(tx, &work).await?
            } else {
                Vec::new()
            };
            let mut next = BTreeSet::new();
            match &work.output {
                Output::Script(name) if !row.manual.contains(name) => {
                    let columns = BTreeSet::from([name.clone()]);
                    if schema.logical_types[name].link_target().is_some() {
                        plan.links.insert(work.clone());
                    }
                    possible.push(Change::inputs(table, id, columns, &row.before));
                }
                Output::Convert(index) => {
                    plan.links.insert(work.clone());
                    let columns = schema.conversions[*index]
                        .outputs()
                        .map(str::to_owned)
                        .into();
                    possible.push(Change::inputs(table, id, columns, &row.before));
                }
                _ => {}
            }
            next.extend(self.readers.stale(tx, possible).await?);
            for reader in next {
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
        actor: Option<Uuid>,
        saving: Option<&mut Saving<'_>>,
    ) -> Result<bool, Status> {
        if self.finished.contains(&work.row) || !self.completed.insert(work.clone()) {
            return Err(self.cycle(work));
        }
        let (table, id) = work.row;
        let schema = &self.schemas[&table];
        let row = self.rows.get_mut(&work.row).unwrap().as_mut().unwrap();
        let edit = saving.filter(|save| save.row == work.row);
        self.touched.extend(row.apply(tx, schema, id, &work.output, actor, edit).await?);
        // Only readers of the written columns become dirty. The output
        // itself is complete, and reaching it through an input is a cycle.
        let changes = super::take(tx).await?;
        let changed = !changes.is_empty();
        for reader in self.readers.stale(tx, changes).await? {
            if self.open(tx, &reader).await? {
                if self.completed.contains(&reader) {
                    return Err(self.cycle(&reader));
                }
                self.dirty.insert(reader);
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
        let row = engine.editing?;
        engine.dirty.iter().find(|work| {
            work.row == row && matches!(work.output, Output::Script(_))
                && !self.links.contains(*work)
                && self.inputs.get(*work).is_some_and(|inputs| inputs.iter().all(|sum| {
                    sums.contains(sum) && sum.row != row && self.inputs[sum].contains(*work)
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
    saving: Option<&mut Saving<'_>>,
) -> Result<BTreeSet<TouchedTarget>, Status> {
    let membership = balances.is_empty()
        && changes
            .iter()
            .all(|change| change.changed == Changed::Whole);
    let mut engine = Engine {
        editing: saving.as_ref().map(|save| save.row),
        readers: saving.as_ref().map(|save| save.readers.clone()).unwrap_or_default(),
        ..Default::default()
    };
    engine.finished.extend(source);
    engine.touched.extend(balances);
    engine.dirty = engine.readers.stale(tx, changes).await?;
    settle(tx, engine, membership, actor, saving).await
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
            engine.dirty.extend(added.iter().map(|name| Work {
                row: (table, id), output: Output::Script(name.clone()),
            }));
        }
    }
    engine.schemas.insert(table, schema);
    settle(tx, engine, false, None, None).await.map(|_| ())
}

async fn settle(
    tx: &mut Transaction<'_, Postgres>,
    mut engine: Engine,
    membership: bool,
    actor: Option<Uuid>,
    mut saving: Option<&mut Saving<'_>>,
) -> Result<BTreeSet<TouchedTarget>, Status> {
    let mut sums = if membership {
        engine.dirty.clone()
    } else {
        BTreeSet::new()
    };

    if let Some(save) = saving.as_ref() {
        for output in &save.outputs {
            engine.dirty.insert(Work {
                row: save.row,
                output: output.clone(),
            });
        }
    }

    loop {
        // Each pass consumes a node or rejects a loop. A link move can rebuild
        // the remaining edges, but never runs a completed output twice. The rows,
        // declared outputs and posting origins in this transaction are finite.
        while !engine.dirty.is_empty() {
            let mut plan = engine.collect(tx).await?;
            engine.dirty.retain(|work| plan.inputs.contains_key(work));
            while !engine.dirty.is_empty() {
                let Some(work) = plan.ready().or_else(|| plan.new_contribution(&engine, &sums)) else {
                    let work = engine.dirty.pop_first().unwrap();
                    // Adding an empty contribution can leave a recursive sum
                    // exactly as it was. No input changed around that loop.
                    if sums.remove(&work)
                        && matches!(work.output, Output::Script(_))
                        && !engine
                            .apply(tx, &work, actor, saving.as_deref_mut())
                            .await?
                    {
                        plan.remove(&work);
                        continue;
                    }
                    return Err(engine.cycle(&work));
                };
                let link = plan.links.contains(&work);
                plan.remove(&work);
                if engine.dirty.remove(&work)
                    && engine
                        .apply(tx, &work, actor, saving.as_deref_mut())
                        .await?
                    && (link || engine.dirty.iter().any(|reader| !plan.inputs.contains_key(reader)))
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
                if let Some(save) = saving.as_deref_mut().filter(|save| save.row == key) {
                    save.changed.extend(row.changed);
                    continue;
                }
                engine.finished.insert(key);
                row.finish(tx, &engine.schemas[&table], id, actor).await?;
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

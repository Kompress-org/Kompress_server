//! Expand column dependencies only where a changed row reaches them. Working
//! directly on (row, output) also orders recursive columns: a parent waits for
//! each affected child, even when both hold the very same formula.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::super::write_pipeline::{RateInput, WriteSchema};
use super::{Change, Changed, Local, Readers, Review, Saving, refresh};
use crate::ledgers::{TouchedTarget, TouchedTargets};
use crate::table_validation::calculated::{CheckSite, related};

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
    priority: BTreeSet<Work>,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Cause {
    Output(Work),
    Posted(TouchedTarget),
}

#[derive(Default)]
struct Causes {
    // Index each run separately: a later run can have entirely different inputs.
    runs: Vec<(Cause, BTreeSet<usize>)>,
    seen: BTreeSet<Cause>,
    pending: BTreeMap<Work, BTreeSet<usize>>,
    changed: BTreeMap<TouchedTarget, BTreeSet<usize>>,
}

impl Causes {
    fn any(&self, inputs: &BTreeSet<usize>, matches: impl Fn(&Cause) -> bool) -> bool {
        let mut pending = inputs.clone();
        let mut visited = BTreeSet::new();
        while let Some(index) = pending.pop_last() {
            if visited.insert(index) {
                let (cause, parents) = &self.runs[index];
                if matches(cause) {
                    return true;
                }
                pending.extend(parents);
            }
        }
        false
    }

    fn start(&mut self, work: &Work) -> Option<usize> {
        let inputs = self.pending.remove(work).unwrap_or_default();
        self.follow(Cause::Output(work.clone()), inputs)
    }

    fn posted(&mut self, row: TouchedTarget, inputs: BTreeSet<usize>, readers: &BTreeMap<Work, Dirty>) -> Option<()> {
        let run = self.follow(Cause::Posted(row), inputs)?;
        for reader in readers.keys() {
            self.pending.entry(reader.clone()).or_default().insert(run);
        }
        Some(())
    }

    /// No chain repeats a cause, so even a sequence of postings must end. A row
    /// may read its own posting, as long as that does not post it again.
    fn follow(&mut self, cause: Cause, inputs: BTreeSet<usize>) -> Option<usize> {
        if self.seen.contains(&cause) && self.any(&inputs, |earlier| *earlier == cause) {
            return None;
        }
        self.seen.insert(cause.clone());
        self.runs.push((cause, inputs));
        Some(self.runs.len() - 1)
    }

    fn next_row(&self) -> Option<TouchedTarget> {
        self.changed.iter().find_map(|(&row, inputs)| {
            let waiting = self.any(inputs, |cause| matches!(cause,
                Cause::Output(work) if work.row != row && self.changed.contains_key(&work.row)
            ));
            (!waiting).then_some(row)
        }).or_else(|| self.changed.keys().next().copied())
    }
}

#[derive(Default)]
struct Engine {
    pass: Option<std::sync::Arc<crate::tables_data::protection::Pass>>,
    actor: Option<Uuid>,
    readers: Readers,
    editing: BTreeSet<TouchedTarget>,
    reviewed: BTreeSet<TouchedTarget>,
    schemas: HashMap<(i64, bool), WriteSchema>,
    rows: BTreeMap<TouchedTarget, Option<refresh::Row>>,
    dirty: BTreeMap<Work, Dirty>,
    causes: Causes,
    touched: TouchedTargets,
}

impl Engine {
    fn schema_key(&self, (table, id): TouchedTarget) -> (i64, bool) {
        (table, self.reviewed.contains(&(table, id)))
    }

    async fn open(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        work: &Work,
    ) -> Result<bool, Status> {
        let (table, id) = work.row;
        if !self.rows.contains_key(&work.row) && let Some(pass) = &self.pass {
            if pass.recalculates(tx, work.row).await? {
                self.reviewed.insert(work.row);
            } else {
                self.reviewed.remove(&work.row);
            }
        }
        let key = self.schema_key(work.row);
        if !self.schemas.contains_key(&key) {
            let mut schema = refresh::load_schema(tx, table).await?;
            if key.1 {
                schema.pass = self.pass.clone();
            }
            self.schemas.insert(key, schema);
        }
        if !self.rows.contains_key(&work.row) {
            let schema = &self.schemas[&key];
            let editing = self.editing.contains(&work.row);
            let row = match refresh::open(tx, schema, id, editing).await {
                Err(status) if !editing && common::grpc_error::protected_record(&status).is_some() => {
                    return Err(related(tx, self.actor, table, &schema.table.table_name, CheckSite::Dependent(id), status).await);
                }
                result => result?,
            };
            self.rows.insert(work.row, row);
        }
        let Some(row) = &self.rows[&work.row] else {
            return Ok(false);
        };
        Ok(match &work.output {
            Output::Script(name) => !row.held.contains(name),
            Output::Posting(_) => true,
            Output::Rate => self.schemas[&key].rate.as_ref().is_some_and(|rate| {
                !row.held.contains(&rate.date) && !row.held.contains(&rate.rate)
            }),
        })
    }

    fn cycle(&self, (table, id): TouchedTarget) -> Status {
        crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-live-result-cycle",
            &[
                ("table", self.schemas[&self.schema_key((table, id))].table.table_name.clone()),
                ("row", id.to_string()),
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
            let schema = &self.schemas[&self.schema_key(work.row)];
            // A missing quote can become available between two saves.
            if work.output != Output::Rate && !self.editing.contains(&work.row)
                && let Some(cause) = self.dirty.get(&work)
                && let Some(rate) = &schema.rate
                && (row.before[&rate.rate].is_empty()
                    || (row.manual.contains(&rate.rate) && row.before[&rate.date].is_empty()))
            {
                let rate = Work { row: work.row, output: Output::Rate };
                if !self.causes.seen.contains(&Cause::Output(rate.clone())) {
                    let lookup_only = cause.lookup_only;
                    self.dirty.entry(rate.clone()).or_default().lookup_only |= lookup_only;
                    pending.insert(rate);
                }
            }
            let mut possible = self.readers.targets(tx, &work).await?;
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
            for reader in self.readers.stale(tx, possible, None).await?.into_keys() {
                if self.open(tx, &reader).await? {
                    plan.inputs
                        .entry(reader.clone())
                        .or_default()
                        .insert(work.clone());
                    pending.insert(reader);
                }
            }
        }
        plan.prioritize_links();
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
        let run = self.causes.start(work).ok_or_else(|| self.cycle(work.row))?;
        let (table, id) = work.row;
        let schema = &self.schemas[&self.schema_key(work.row)];
        let row = self.rows.get_mut(&work.row).unwrap().as_mut().unwrap();
        // Copied-field reviews include only the edited row's own postings.
        let mut effects = review.effects.as_deref_mut()
            .filter(|_| saving.is_some() || review.document.is_some() || review.unlocking);
        let previous = std::mem::take(&mut row.changed);
        let import_index = saving.as_ref().and_then(|save| save.import_index);
        let result = row.apply(
            tx, schema, id, self.actor, &work.output, &dirty, saving, effects.as_deref_mut(), review.results.as_deref_mut(),
        ).await;
        let (ledgers, unchanged) = match (result, import_index) {
            (Err(status), Some(index)) => return Err(crate::tables_data::import::import_row_failure(status, index)),
            (Err(status), None) if !self.editing.contains(&work.row) => {
                return Err(related(
                    tx, self.actor, table, &schema.table.table_name, CheckSite::Dependent(id), status,
                ).await);
            }
            (result, _) => result?,
        };
        if let Some(results) = &mut review.results {
            results.postings(&ledgers);
        }
        if let Some(effects) = effects {
            effects.touched.extend(&ledgers.rows);
        }
        self.touched.extend(ledgers);
        if work.output == Output::Rate && review.document.is_some()
            && let Some(rate) = &schema.rate
            && row.changed.contains(&rate.rate) && !row.before[&rate.rate].is_empty()
        {
            review.rate_changes.get_or_insert_default();
        }
        if !row.changed.is_empty() {
            review.required |= review.unlocking;
            if let Some(changed) = &mut review.changed {
                changed.entry(work.row).or_default().extend(row.changed.iter().cloned());
            }
        }
        if !row.changed.is_empty() && !self.editing.contains(&work.row) {
            self.causes.changed.entry(work.row).or_default().insert(run);
        }
        row.changed.extend(previous);
        let mut changes = super::take(tx).await?;
        for change in &mut changes {
            if change.table != table || !change.rows.contains(&id) {
                continue;
            }
            // Removing the old currency's overrides resumes only readers of the
            // new rate. Repeating the formula that moved the link would cycle.
            if work.output == Output::Rate || !unchanged.is_empty() {
                change.local = Local::Inputs(unchanged.clone());
            }
            // A posting breaks the path. Only the result on this row carries it on.
            if dirty.lookup_only {
                change.lookup_only = true;
                if matches!(work.output, Output::Script(_))
                    && let Changed::Columns(columns) = &change.changed
                    && columns.iter().any(|name| schema.logical_types.get(name).is_some_and(|ty| ty.is_numeric()))
                    && review.document != Some(row.document)
                {
                    review.required = true;
                }
            }
        }
        let changed = !changes.is_empty();
        for (reader, cause) in self.readers.stale(tx, changes, review.results.as_deref_mut()).await? {
            if self.open(tx, &reader).await? {
                self.causes.pending.entry(reader.clone()).or_default().insert(run);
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
    fn prioritize_links(&mut self) {
        self.priority = self.links.clone();
        let mut pending = self.links.clone();
        while let Some(work) = pending.pop_first() {
            for input in &self.inputs[&work] {
                if self.priority.insert(input.clone()) {
                    pending.insert(input.clone());
                }
            }
        }
    }

    fn ready(&self, links_only: bool) -> Option<Work> {
        let mut other = None;
        for (work, inputs) in &self.inputs {
            if inputs.is_empty() {
                if self.priority.contains(work) {
                    return Some(work.clone());
                }
                if !links_only && other.is_none() {
                    other = Some(work.clone());
                }
            }
        }
        other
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
    balances: TouchedTargets,
    actor: Option<Uuid>,
    source: Option<TouchedTarget>,
    saves: &mut BTreeMap<TouchedTarget, Saving<'_>>,
    review: &mut Review<'_>,
) -> Result<TouchedTargets, Status> {
    let membership = balances.rows.is_empty()
        && changes
            .iter()
            .all(|change| change.changed == Changed::Whole);
    let mut engine = Engine {
        pass: review.pass.clone(),
        actor,
        touched: balances,
        editing: saves.keys().copied().collect(),
        readers: saves.values().next().map(|save| save.readers.clone()).unwrap_or_default(),
        ..Default::default()
    };
    if let Some(results) = &mut review.results {
        results.postings(&engine.touched);
    }
    engine.dirty = engine.readers.stale(tx, changes, review.results.as_deref_mut()).await?;
    if let Some(row) = source {
        engine.causes.posted(row, BTreeSet::new(), &engine.dirty);
    }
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
        while !engine.dirty.is_empty() {
            let mut plan = engine.collect(tx).await?;
            engine.dirty.retain(|work, _| plan.inputs.contains_key(work));
            let mut replan = false;
            while !engine.dirty.is_empty() {
                // Finish the ready link moves together before looking up their new readers.
                let ready = plan.ready(replan);
                if replan && ready.is_none() {
                    break;
                }
                let Some(work) = ready.or_else(|| plan.new_contribution(&engine, &sums)) else {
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
                    return Err(engine.cycle(work.row));
                };
                let link = plan.links.contains(&work);
                plan.remove(&work);
                if let Some(dirty) = engine.dirty.remove(&work)
                    && engine
                        .apply(tx, &work, saves.get_mut(&work.row), review, dirty)
                        .await?
                {
                    replan = replan || link
                        || engine.dirty.keys().any(|reader| !plan.inputs.contains_key(reader));
                }
            }
        }
        let Some(key @ (table, id)) = engine.causes.next_row() else {
            for (key, save) in saves.iter_mut() {
                if let Some(Some(row)) = engine.rows.remove(key) {
                    save.changed.extend(row.changed);
                }
            }
            return Ok(engine.touched);
        };
        let row = engine.rows.remove(&key).unwrap().unwrap();
        let inputs = engine.causes.changed.remove(&key).unwrap();
        let schema = &engine.schemas[&engine.schema_key(key)];
        if let Err(status) = row.finish(tx, schema, id, actor, review).await {
            return Err(related(
                tx, actor, table, &schema.table.table_name, CheckSite::Dependent(id), status,
            ).await);
        }
        let posted = super::take(tx).await?;
        if !posted.is_empty() {
            sums.clear();
            // The hooks may have written or locked a row that was only looked at.
            engine.rows.retain(|_, row| row.as_ref().is_some_and(|row| !row.changed.is_empty()));
            engine.dirty = engine.readers.stale(tx, posted, review.results.as_deref_mut()).await?;
            engine.causes.posted(key, inputs, &engine.dirty).ok_or_else(|| engine.cycle(key))?;
        }
    }
}

use super::data::Store;
use super::evaluate::{Eval, Values, fit, input};
use super::select::{Memory, Selection};
use super::sources::Scope;
use super::taken::{Line, SharedRows, Taken};
use super::*;
use crate::{
    auth::rbac::{self, action},
    column_types::storage::Storage,
};
use prost::Message;
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, atomic::AtomicUsize};

pub(super) mod certain;

pub(super) enum Purpose {
    Preview,
    Allow,
    Follow { previous: Taken, deleting: Option<(i64, i64)>, direct: bool },
}

#[derive(Clone)]
pub(super) struct Edit {
    pub table: api::Table,
    pub sources: Vec<InputSource>,
    pub row: Option<i64>,
    pub values: Values,
    pub keep_empty: Vec<i64>,
}

#[derive(Default)]
pub(super) struct Plan {
    pub review: api::Review,
    pub edits: Vec<Edit>,
    pub version_rows: Vec<made::VersionRow>,
    pub removals: Vec<(api::Table, i64)>,
    pub shared: SharedRows,
    pub taken: Option<Taken>,
    pub made: super::taken::Made,
    pub tracking_changed: bool,
    prior: Option<Line>,
    direct: bool,
    pub left_out: BTreeSet<(i64, i64)>,
    memories: Vec<(Memory, Edit)>,
    claimed: BTreeSet<(i64, i64)>,
    /// Only link a row that was found, whatever the source says about it.
    keep_found: bool,
    /// How many edits are written, so that a refusal can be told to its row.
    pub written: Arc<AtomicUsize>,
}

pub(super) fn change(
    before: Option<&Cell>,
    after: &Cell,
    accepted: bool,
    shared: bool,
) -> (api::CellState, bool) {
    use api::CellState::*;
    if shared {
        return (Shared, false);
    }
    let state = match before {
        None => New,
        Some(v) if after.is_empty() || v.same_value(after) => Same,
        Some(v) if v.is_empty() => Filled,
        Some(_) => Different,
    };
    (
        state,
        matches!(state, New | Filled) || state == Different && accepted,
    )
}

impl Plan {
    pub(super) fn track_versions(&mut self, eval: &Eval<'_, '_>, scope: &Scope, group: &api::Group) -> Result<()> {
        for target in &group.targets {
            if let Some(id) = eval.rows.get(&target.key).and_then(Cell::link_id) {
                self.version_rows.push(made::VersionRow::new(
                    &scope.definition, eval.path.root.id, group, eval.source.id, target, id, id < 0,
                )?);
            }
        }
        Ok(())
    }

    // Negative ids name earlier inserts in this plan. Only real links and
    // readable names go into the review or into the ordinary write path.
    pub(super) fn push(&mut self, table: &api::Table, row: Option<i64>, values: Values, pairs: &[api::Pair]) -> Cell {
        if row.is_none() || !values.is_empty() {
            self.edits.push(Edit {
                table: table.clone(),
                sources: Vec::new(),
                row,
                values,
                keep_empty: pairs.iter().filter(|p| p.lock_empty)
                    .filter_map(|p| p.column.as_ref().map(|c| c.id)).collect(),
            });
        }
        link(row.unwrap_or(-(self.edits.len() as i64)))
    }

    // A source link is written last, once target IDs are known, but before deleting
    // obsolete rows. A failed removal (for instance a paid invoice) rolls it back.
    fn link_source(&mut self, def: &api::Connection, root: &data::Record, previous: &Taken) -> Result<()> {
        let mut values = Values::new();
        for (target, output) in super::super::source_links(def) {
            let column = need(&output.column)?;
            let target_id = |taken: &Taken| {
                taken.rows.iter().find_map(|line| line.targets.get(&target.key).copied())
            };
            let current = root.read(column)?.link_id();
            let next = match &self.taken {
                Some(taken) => Some(target_id(taken).ok_or_else(invalid)?),
                None => None,
            };
            if current == next {
                continue;
            }
            if current.is_some() && current != target_id(previous) {
                return Err(taken::change_source(need(&def.source)?));
            }
            values.insert(column.id, next.map_or(Cell::Empty, link));
        }
        if !values.is_empty() {
            self.push(need(&def.source)?, Some(root.id), values, &[]);
        }
        Ok(())
    }

    fn digest(&self, definition: &api::Connection) -> String {
        let mut hash = Sha256::new();
        hash.update(definition.encode_length_delimited_to_vec());
        hash.update(self.review.encode_length_delimited_to_vec());
        for edit in &self.edits {
            hash.update(edit.table.id.to_be_bytes());
            hash.update(edit.row.unwrap_or_default().to_be_bytes());
            hash.update((edit.values.len() as u64).to_be_bytes());
            for (id, value) in &edit.values {
                hash.update(id.to_be_bytes());
                hash.update(value.to_proto().encode_length_delimited_to_vec());
            }
        }
        format!("{:x}", hash.finalize())
    }

    pub fn verify(&self, digest: &str) -> Result<()> {
        if self.review.digest != digest {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-connect-review-stale",
            ));
        }
        if !self.review.complete {
            return Err(missing());
        }
        Ok(())
    }

    pub async fn compute(
        store: &mut Store<'_>,
        scope: &Scope,
        request: &api::ReviewRequest,
        purpose: Purpose,
    ) -> Result<Self> {
        store.set_cache_reads(true);
        let result = Self::compute_inner(store, scope, request, purpose).await;
        store.set_cache_reads(false);
        result
    }

    async fn compute_inner(
        store: &mut Store<'_>,
        scope: &Scope,
        request: &api::ReviewRequest,
        purpose: Purpose,
    ) -> Result<Self> {
        let allowing = matches!(purpose, Purpose::Allow);
        let mut plan = Plan::default();
        let mut previous = Taken::default();
        let mut omitted = None;
        let root = if let Purpose::Follow { previous: saved, deleting, direct } = purpose {
            previous = saved;
            omitted = deleting;
            plan.direct = direct;
            let table = need(&scope.definition.source)?.id;
            let root = store.get_by_id(table, request.source, true).await?.ok_or_else(missing)?;
            if deleting == Some((table, root.id)) || !scope.matches(&root) {
                plan.link_source(&scope.definition, &root, &previous)?;
                plan.removals = previous.removals(&Taken::default(), &scope.definition, &mut plan.shared)?;
                return Ok(plan);
            }
            plan.taken = Some(Taken { source: root.id, created: previous.created.clone(), ..Default::default() });
            root
        } else {
            scope.root(store, request.source, allowing).await?
        };
        let mut doc = scope.document(store, &root, plan.taken.is_none(), omitted).await?;
        doc.check_owner()?;
        plan.review.display = doc.summary.display.clone();
        plan.review.other_year = doc.summary.other_year.clone();
        if allowing && doc.summary.rows == doc.summary.linked + doc.summary.left_out {
            return Err(missing());
        }
        plan.review.complete = true;
        let mut answers = HashMap::new();
        for answer in &request.answers {
            if answers
                .insert((answer.group.as_str(), answer.source_row), answer)
                .is_some()
            {
                return Err(invalid());
            }
        }
        let mut prior_map = HashMap::new();
        if plan.taken.is_some() {
            for line in &previous.rows {
                prior_map.entry((line.group.as_str(), line.source)).or_insert(line);
            }
        }
        let mut numbers = HashMap::new();
        let mut earlier = HashMap::new();
        for group in &scope.definition.groups {
            if group.each_of.is_some() {
                let taken = plan.taken.as_mut().ok_or_else(invalid)?;
                if taken.keep_group(&previous, need(&scope.definition.source)?, &root, group)? {
                    continue;
                }
                doc.load_linked(store, &root, group).await?;
            }
            let path = doc.source_path(&root, group);
            if plan.taken.is_some() {
                let mut per_target: Vec<(i64, Vec<i64>)> = group
                    .targets
                    .iter()
                    .map(|t| Ok((need(&t.table)?.id, Vec::new())))
                    .collect::<Result<_>>()?;
                for source in path.rows {
                    let Some(prior) = prior_map.get(&(group.key.as_str(), source.id)) else {
                        continue;
                    };
                    for (target, (_, ids)) in group.targets.iter().zip(&mut per_target) {
                        if let Some(&id) = prior.targets.get(&target.key) {
                            ids.push(id);
                        }
                    }
                }
                for (table, ids) in per_target {
                    if !ids.is_empty() {
                        store.prefetch_ids(table, &ids, scope.definition.follow).await?;
                    }
                }
            }
            // How many pieces are in a package only a person knows.
            let suggested = certain::suggested(group);
            let packed = if plan.taken.is_none() && !suggested.is_empty() && let Some(first) = path.rows.first() {
                store.packed(first.table, &path.rows.iter().map(|row| row.id).collect::<Vec<_>>()).await?
            } else {
                BTreeSet::new()
            };
            for source in path.rows {
                let state = doc.state(group, source);
                let mut row = api::ReviewRow {
                    group: group.key.clone(),
                    source_row: source.id,
                    state: state.into(),
                    source: if plan.taken.is_some() {
                        vec![]
                    } else {
                        store.relation(source.table).await?.source_fields(source)
                    },
                    ..Default::default()
                };
                let empty = api::Answer::default();
                let mut selection = api::Answer::default();
                let answer = answers
                    .remove(&(group.key.as_str(), source.id))
                    .unwrap_or(&empty);
                let mut eval = Eval {
                    store,
                    path: &path,
                    source,
                    parts: vec![],
                    answer,
                    numbers: &mut numbers,
                    rows: earlier.clone(),
                    defaults: HashMap::new(),
                    questions: vec![],
                    missing_result: false,
                    allow_fixed: true,
                    person_only: if packed.contains(&source.id) { suggested.clone() } else { BTreeSet::new() },
                };
                if let Some(taken) = &mut plan.taken {
                    plan.prior = prior_map.get(&(group.key.as_str(), source.id)).copied().cloned();
                    let line = Line::read(group, &mut eval).await?;
                    line.select(plan.prior.as_ref(), group, &mut selection);
                    eval.answer = &selection;
                    taken.rows.push(line);
                    plan.line(&mut eval, scope, group, &mut row, false).await?;
                    let line = plan.taken.as_mut().and_then(|t| t.rows.last_mut()).ok_or_else(invalid)?;
                    for t in &group.targets {
                        if let Some(id) = eval.rows.get(&t.key).and_then(Cell::link_id) {
                            line.targets.insert(t.key.clone(), id);
                        }
                    }
                    if group.each.is_none() {
                        earlier = eval.rows;
                    }
                    continue;
                }
                if state == api::RowState::Waiting {
                    plan.line(&mut eval, scope, group, &mut row, allowing).await?;
                    plan.review.complete &= !eval.questions.iter().any(|q| q.missing)
                        && !row.targets.iter().any(|t| {
                            t.needs_choice || t.cells.iter().any(|cell| cell.missing)
                        });
                }
                if state != api::RowState::Waiting || row.choice() == api::Choice::LeaveOut {
                    for pair in group.targets.iter().flat_map(|t| &t.pairs) {
                        eval.show_parts(need(&pair.value)?).await?;
                    }
                }
                if group.each.is_none() {
                    if state == api::RowState::Waiting && row.choice() != api::Choice::LeaveOut {
                        earlier = eval.rows;
                    } else if state == api::RowState::Linked
                        && let Some(main) = doc.linked_main(eval.store, group).await?
                    {
                        // Only the stored links decide which rows an already taken group supplies.
                        eval.answer = &empty;
                        eval.use_linked(group, main).await?;
                        earlier = eval.rows;
                    }
                }
                row.source.extend(eval.parts);
                row.questions = eval.questions;
                for typed in &answer.typed {
                    if let Some(value) = &typed.value
                        && !input(value, None)?.is_empty()
                        && !row.targets.iter().any(|target| {
                            target.key == typed.target && target.row == 0
                                && (target.needs_choice || target.cells.iter().any(|cell| {
                                    cell.column.as_ref().is_some_and(|c| c.id == typed.column)
                                }))
                        })
                    {
                        return Err(invalid());
                    }
                }
                plan.review.rows.push(row);
            }
        }
        if let Some(taken) = &plan.taken {
            plan.tracking_changed = previous.rows != taken.rows || previous.inputs != taken.inputs;
            plan.removals = previous.removals(taken, &scope.definition, &mut plan.shared)?;
            plan.link_source(&scope.definition, &root, &previous)?;
            return Ok(plan);
        }
        if !answers.is_empty() {
            return Err(invalid());
        }
        let memories = plan.changed_memories();
        plan.edits.extend(memories);
        if allowing {
            for edit in &plan.edits {
                let action = if edit.row.is_some() {
                    action::UPDATE
                } else {
                    action::INSERT
                };
                rbac::authorize_catalogue_on(store.db, store.role, edit.table.id, action).await?;
            }
        }
        plan.review.digest = plan.digest(&scope.definition);
        Ok(plan)
    }

    async fn line(
        &mut self,
        eval: &mut Eval<'_, '_>,
        scope: &Scope,
        group: &api::Group,
        out: &mut api::ReviewRow,
        allowing: bool,
    ) -> Result<()> {
        let answer = eval.answer;
        let choice = api::Choice::try_from(answer.choice).map_err(|_| invalid())?;
        let main_rows = if choice == api::Choice::Link {
            answer.main_rows.as_slice()
        } else {
            &[]
        };
        let shared = main_rows.len() > 1;
        let initial = eval.rows.clone();
        let mut shown = HashMap::<_, Cell>::new();
        for index in 0..main_rows.len().max(1) {
            eval.rows.clone_from(&initial);
            let mut selected = eval
                .select(scope, group, choice, main_rows.get(index).copied(), &self.memories, &self.edits)
                .await?;
            out.choice = selected.choice.into();
            let leave_out = selected.choice == api::Choice::LeaveOut;
            if leave_out {
                if allowing {
                    let main = group
                        .targets
                        .iter()
                        .find(|t| t.key == group.main)
                        .ok_or_else(invalid)?;
                    rbac::authorize_catalogue_on(
                        eval.store.db,
                        eval.store.role,
                        need(&main.table)?.id,
                        action::UPDATE,
                    )
                    .await?;
                }
                self.left_out.insert((eval.source.table, eval.source.id));
                eval.questions.clear();
            } else {
                if index == 0 && self.taken.is_none() {
                    eval.confirm_inputs(group, selected.choice).await?;
                }
                for target in &group.targets {
                    let pick = selected.targets.get(&target.key).ok_or_else(invalid)?;
                    let main = group.main == target.key;
                    if let Some(taken) = &mut self.taken {
                        // Selection already supplied the link. Only our own rows follow edits.
                        if let Some(row) = &pick.row
                            && !taken.created.contains(&(target.key.clone(), row.id))
                        {
                            continue;
                        }
                        let line = taken.rows.last_mut().ok_or_else(invalid)?;
                        let back = if main { group.link_back.as_ref() } else { None };
                        let next = self.edits.len();
                        if let Some((values, sources)) = line.values(eval, scope, group, target, pick.row.as_ref(),
                            self.prior.as_ref(), back).await?
                        {
                            let value = self.push(need(&target.table)?, pick.row.as_ref().map(|r| r.id), values, &target.pairs);
                            eval.rows.insert(target.key.clone(), value);
                            if let Some(edit) = self.edits.get_mut(next) {
                                edit.sources = sources;
                                for source in &mut edit.sources {
                                    source.saved = self.direct && source.source_table == eval.path.root.table;
                                }
                            }
                        }
                        continue;
                    }
                    let key = (
                        target.key.clone(),
                        pick.row.as_ref().map_or(0, |row| row.id),
                        pick.needs_choice,
                    );
                    // Several deliveries can use the same new row, including its temporary id.
                    if !main && let Some(value) = shown.get(&key) {
                        eval.rows.insert(target.key.clone(), value.clone());
                        continue;
                    }
                    let back = if main { group.link_back.as_ref() } else { None };
                    let review = self
                        .target(eval, target, pick, back, main && shared)
                        .await?;
                    let value = eval.rows.get(&target.key).cloned().unwrap_or(Cell::Empty);
                    if shown.insert(key, value).is_none() {
                        out.targets.push(review);
                    }
                }
                if self.taken.is_none() {
                    self.track_versions(eval, scope, group)?;
                }
            }
            if index == 0 {
                for target in &group.targets {
                    if let Some(memory) = selected
                        .targets
                        .get_mut(&target.key)
                        .and_then(|p| p.memory.take())
                    {
                        self.remember(eval, target, memory, leave_out).await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// The remembered choices that are new or say something else than before.
    fn changed_memories(&mut self) -> Vec<Edit> {
        let mut edits = Vec::new();
        for (memory, mut edit) in self.memories.drain(..) {
            if memory.retired {
                continue;
            }
            if let Some(old) = memory.old {
                edit.values.retain(|id, v| !old.cells.get(id).is_some_and(|before| before.same_value(v)));
            }
            if edit.row.is_none() || !edit.values.is_empty() {
                edits.push(edit);
            }
        }
        edits
    }

    async fn remember(
        &mut self,
        eval: &mut Eval<'_, '_>,
        target: &api::Target,
        mut memory: Memory,
        leave_out: bool,
    ) -> Result<()> {
        let config = need(&target.remember)?;
        // A key can reference a new row from earlier in this same group.
        if memory.keys.is_none() && !leave_out {
            memory.keys = eval.memory_keys(&config.keys).await?;
        }
        let Some(mut values) = memory.keys.clone() else {
            return Ok(());
        };
        let table = need(&config.table)?;
        let relation = eval.store.relation(table.id).await?;
        let picked = if leave_out {
            Cell::Empty
        } else {
            eval.rows.get(&target.key).cloned().unwrap_or(Cell::Empty)
        };
        values.insert(relation.column(need(&config.row)?.id)?.id, picked);
        for input in &config.inputs {
            if let Some(q) = eval.questions.iter().find(|q| q.key == input.ask) {
                let column = relation.column(need(&input.column)?.id)?;
                let value = fit(super::evaluate::input(need(&q.value)?, Some(column))?, column)?;
                let chosen = eval.answer.inputs.contains_key(&input.ask)
                    || eval.defaults.get(&input.ask).is_some_and(|v| !v.is_empty());
                if !value.is_empty() && chosen {
                    memory.inputs.insert(input.ask.clone(), value.clone());
                }
                // What the connection only suggests is no choice of a person, also
                // when somebody allowed the review with it.
                if !chosen {
                    continue;
                }
                values.insert(column.id, value);
            }
        }
        let edit = Edit {
            table: table.clone(),
            sources: Vec::new(),
            row: memory.old.as_ref().map(|r| r.id),
            keep_empty: Vec::new(),
            values,
        };
        if let Some((prior, entry)) = self
            .memories
            .iter_mut()
            .find(|(prior, e)| e.table.id == table.id && prior.keys == memory.keys)
        {
            prior.inputs = memory.inputs;
            *entry = edit;
        } else {
            self.memories.push((memory, edit));
        }
        Ok(())
    }

    async fn target(
        &mut self,
        eval: &mut Eval<'_, '_>,
        target: &api::Target,
        pick: &Selection,
        back: Option<&api::Column>,
        shared: bool,
    ) -> Result<api::ReviewTarget> {
        let table = need(&target.table)?;
        let relation = eval.store.relation(table.id).await?;
        let old = pick.row.as_ref();
        let mut out = api::ReviewTarget {
            key: target.key.clone(),
            needs_choice: pick.needs_choice,
            ..Default::default()
        };
        if let Some(row) = old {
            out.row = row.id;
            out.display = eval.store.label(table.id, row.id).await?;
            if back.is_some() && !self.claimed.insert((row.table, row.id)) {
                return Err(crate::i18n::status(
                    Code::FailedPrecondition,
                    "server-connect-review-linked",
                ));
            }
        }
        for &id in &pick.candidates {
            out.candidates.push(api::Candidate {
                row: id,
                display: eval.store.label(table.id, id).await?,
            });
        }
        if pick.needs_choice || eval.rows.get(&target.key).and_then(Cell::link_id).is_some_and(|id| id < 0) {
            return Ok(out);
        }
        let links = eval.store.links(table.id).await?;
        let required = eval.store.required(table.id).await?;
        let mut values = Values::new();
        let mut sources = Vec::new();
        // A row that its module lets nobody change, such as a company from a
        // register, is linked as it is. Its values are only shown. Otherwise the
        // review would offer what no save accepts.
        let mut only_link = old.is_some() && target.remember.is_some();
        if let Some(row) = old && !only_link && eval.store.unchangeable(table.id, row.id).await? {
            only_link = true;
            for pair in &target.pairs {
                let column = need(&pair.column)?;
                let value = row.read(column)?;
                let shown = relation.column(column.id)?.preview_value(&value);
                let mut cell = api::Cell {
                    column: Some(column.clone()),
                    state: api::CellState::Same.into(),
                    before: Some(shown.clone()),
                    after: Some(shown),
                    ..Default::default()
                };
                if let (Some(link), Some(id)) = (links.get(&column.id), value.link_id()) {
                    cell.before_display = eval.store.label(link.target, id).await?;
                    cell.after_display.clone_from(&cell.before_display);
                }
                out.cells.push(cell);
            }
        }
        // A remembered choice supplies a link. Its fields describe a new
        // row only, never edits to a row picked from the catalogue.
        let pairs = if only_link {
            &[][..]
        } else {
            target.pairs.as_slice()
        };
        for pair in pairs {
            let column = need(&pair.column)?;
            let mapping = relation.column(column.id)?;
            let expr = need(&pair.value)?;
            let before = old.map(|r| r.read(column)).transpose()?;
            let (question, next) = match &expr.kind {
                Some(api::value::Kind::Ask(ask)) => (true, ask.suggest_next),
                _ => (false, false),
            };
            let typed = eval.answer.typed.iter()
                .find(|t| t.target == target.key && t.column == column.id)
                .and_then(|t| t.value.as_ref())
                .map(|v| input(v, Some(mapping)))
                .transpose()?
                .filter(|v| !v.is_empty());
            eval.missing_result = false;
            let mut suggested = if let Some(value) = typed {
                if old.is_some() || links.contains_key(&column.id) {
                    return Err(invalid());
                }
                eval.show_parts(expr).await?;
                value
            } else if next && before.as_ref().is_some_and(|v| !v.is_empty()) {
                before.clone().ok_or_else(invalid)?
            } else {
                let asked = eval.questions.len();
                let value = eval.value(expr, Some(column)).await?;
                if blank(&value) {
                    sources.extend(eval.blank_sources(expr, column).await?);
                }
                match &before {
                    // The row already answers what the source leaves open.
                    Some(old) if question && value.is_empty() && !old.is_empty() => {
                        eval.questions.truncate(asked);
                        old.clone()
                    }
                    _ => value,
                }
            };
            if let Cell::Money(amount) = &suggested
                && let Some(currency) = mapping.currency.as_deref()
                && amount.currency().iso_alpha_code != currency
            {
                eval.missing_result = true;
                suggested = Cell::Empty;
            }
            let after = fit(suggested.clone(), mapping)?;
            let unrounded = (mapping.field_type.is_money() && !suggested.same_value(&after))
                .then(|| suggested.to_proto());
            let total = shared
                && matches!(
                    Storage::of(&mapping.field_type),
                    Some(Storage::Decimal | Storage::Integer | Storage::BigInt)
                );
            let offered = (!after.link_id().is_some_and(|id| id < 0)).then(|| mapping.preview_value(&after));
            let ticked = eval
                .answer
                .accepted
                .iter()
                .any(|a| a.target == target.key && a.row == out.row
                    && a.column == column.id && a.after == offered);
            let (state, write) = change(before.as_ref(), &after, ticked, total);
            let empty = if write {
                after.is_empty()
            } else {
                before.as_ref().is_none_or(Cell::is_empty)
            };
            let mut cell = api::Cell {
                column: Some(column.clone()),
                state: state.into(),
                accepted: write && state == api::CellState::Different,
                missing: empty && (eval.missing_result || required.contains(&column.id)),
                unrounded,
                before: before.as_ref().map(|value| mapping.preview_value(value)),
                after: offered,
                ..Default::default()
            };
            if let Some(link) = links.get(&column.id) {
                if let Some(id) = before.as_ref().and_then(Cell::link_id) {
                    cell.before_display = eval.store.label(link.target, id).await?;
                }
                if let Some(id) = after.link_id() {
                    if id < 0 {
                        let edit = self.edits.get((-1 - id) as usize).ok_or_else(invalid)?;
                        if edit.table.id != link.target {
                            return Err(invalid());
                        }
                        cell.after_display = edit.table.name.clone();
                    } else {
                        cell.after_display = eval.store.label(link.target, id).await?;
                    }
                }
            }
            let write = write && !(self.keep_found && old.is_some());
            if write && (old.is_some() || !after.is_empty()) {
                values.insert(column.id, after);
            }
            out.cells.push(cell);
        }
        let next = self.edits.len();
        if let Some(back) = back {
            values.insert(relation.column(back.id)?.id, link(eval.source.id));
        }
        let value = self.push(table, old.map(|r| r.id), values, &[]);
        eval.rows.insert(target.key.clone(), value);
        if let Some(edit) = self.edits.get_mut(next) {
            edit.sources = sources;
        }
        Ok(out)
    }
}

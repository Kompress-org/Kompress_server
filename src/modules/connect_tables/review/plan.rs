use super::data::Store;
use super::evaluate::{Eval, Values, fit, input};
use super::select::{Memory, Selection};
use super::sources::Scope;
use super::taken::{Line, Taken};
use super::*;
use crate::{
    auth::rbac::{self, action},
    column_types::storage::Storage,
};
use prost::Message;
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};

pub(super) enum Purpose {
    Preview,
    Allow,
    Check(Taken),
}

pub(super) struct Edit {
    pub table: api::Table,
    pub row: Option<i64>,
    pub values: Values,
}

#[derive(Default)]
pub(super) struct Plan {
    pub review: api::Review,
    pub edits: Vec<Edit>,
    pub taken: Option<Taken>,
    pub removals: Vec<(api::Table, i64)>,
    changed: BTreeSet<i64>,
    offered: BTreeSet<i64>,
    comparing: bool,
    pub left_out: BTreeSet<(i64, i64)>,
    memories: Vec<(Memory, Edit)>,
    claimed: BTreeSet<(i64, i64)>,
    withdrawn: BTreeSet<String>,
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
    // Negative ids name earlier inserts in this plan. Only real links and
    // readable names go into the review or into the ordinary write path.
    fn push(&mut self, table: &api::Table, row: Option<i64>, values: Values) -> Cell {
        if row.is_none() || !values.is_empty() {
            self.edits.push(Edit {
                table: table.clone(),
                row,
                values,
            });
        }
        link(row.unwrap_or(-(self.edits.len() as i64)))
    }

    fn digest(&self, definition: &api::Connection) -> String {
        let mut hash = Sha256::new();
        hash.update(definition.encode_length_delimited_to_vec());
        hash.update(self.review.encode_length_delimited_to_vec());
        for (table, id) in &self.removals {
            hash.update(table.id.to_be_bytes());
            hash.update(id.to_be_bytes());
        }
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
        let allowing = matches!(purpose, Purpose::Allow);
        let root = scope.root(store, request.source, allowing).await?;
        let doc = scope.document(store, &root).await?;
        doc.check_owner()?;
        let mut plan = Plan::default();
        plan.review.display = doc.summary.display.clone();
        plan.review.other_year = doc.summary.other_year.clone();
        let repeat = scope.definition.compare_taken;
        let mut previous = Taken::default();
        if repeat {
            previous = match purpose {
                Purpose::Check(saved) => saved,
                _ => Taken::load(store, scope, root.id).await?,
            };
            previous.forget_deleted(store, &scope.definition).await?;
            plan.taken = Some(Taken { source: root.id, created: previous.created.clone(), ..Default::default() });
        } else if allowing && doc.summary.rows == doc.summary.linked + doc.summary.left_out {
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
        let mut numbers = HashMap::new();
        let mut earlier = HashMap::new();
        for group in &scope.definition.groups {
            let sources = doc.rows(&root, group);
            for source in sources {
                let mut state = doc.state(group, source);
                let mut answer = answers.remove(&(group.key.as_str(), source.id)).cloned().unwrap_or_default();
                let mut line = Line::default();
                if repeat {
                    line = Line::read(group, &root, source)?;
                    answer.create.clear();
                    answer.rows.retain(|key, _| group.targets.iter().any(|t| t.key == *key && !t.can_create));
                    plan.changed.clear();
                    plan.offered = line.offered.keys().copied().collect();
                    plan.comparing = false;
                    if let Some(old) = previous.rows.iter().find(|r| r.group == group.key && r.source == source.id) {
                        line.select(old, group, &mut answer)?;
                        for &id in line.offered.keys() {
                            if line.changed(old, id)? { plan.changed.insert(id); }
                        }
                        plan.comparing = true;
                        state = api::RowState::Comparing;
                    } else if state == api::RowState::Waiting {
                        answer.choice = api::Choice::Create.into();
                    } else {
                        return Err(crate::i18n::status(Code::FailedPrecondition, "server-connect-review-linked"));
                    }
                }
                let active = repeat || state == api::RowState::Waiting;
                let mut row = api::ReviewRow {
                    group: group.key.clone(),
                    source_row: source.id,
                    state: state.into(),
                    source: store.relation(source.table).await?.source_fields(source),
                    ..Default::default()
                };
                let mut eval = Eval {
                    store,
                    root: &root,
                    source,
                    sources,
                    parts: vec![],
                    answer: &answer,
                    numbers: &mut numbers,
                    rows: earlier.clone(),
                    defaults: HashMap::new(),
                    questions: vec![],
                    missing_result: false,
                    allow_fixed: true,
                };
                if active {
                    plan.line(&mut eval, scope, group, &mut row, allowing).await?;
                    plan.review.complete &= !eval.questions.iter().any(|q| q.missing)
                        && !row.targets.iter().any(|t| {
                            t.needs_choice || t.cells.iter().any(|cell| cell.missing)
                        });
                }
                if !active || row.choice() == api::Choice::LeaveOut {
                    for pair in group.targets.iter().flat_map(|t| &t.pairs) {
                        eval.show_parts(need(&pair.value)?).await?;
                    }
                }
                if let Some(taken) = &mut plan.taken {
                    for target in &group.targets {
                        if let Some(id) = eval.rows.get(&target.key).and_then(Cell::link_id) {
                            line.targets.insert(target.key.clone(), id);
                        }
                    }
                    taken.rows.push(line);
                }
                if group.each.is_none() && active {
                    earlier = eval.rows;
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
                if !plan.comparing || row.targets.iter().any(|t| t.needs_choice || t.cells.iter().any(|c| c.state() != api::CellState::Same)) {
                    plan.review.rows.push(row);
                }
            }
        }
        if let Some(taken) = &mut plan.taken {
            for old in &previous.rows {
                if taken.rows.iter().any(|r| r.group == old.group && r.source == old.source) { continue; }
                let remove = !answers.remove(&(old.group.as_str(), old.source)).is_some_and(|a| a.keep_removed);
                plan.review.rows.push(api::ReviewRow {
                    group: old.group.clone(),
                    source_row: old.source,
                    state: api::RowState::Removed.into(),
                    source: old.removed_fields(store, &scope.definition).await?,
                    remove,
                    ..Default::default()
                });
                if !remove { taken.rows.push(old.clone()); }
            }
            if !previous.rows.is_empty() && plan.review.rows.is_empty() {
                plan.review.complete = false;
            }
            plan.removals = previous.removals(taken, &scope.definition)?;
        }
        if !answers.is_empty() {
            return Err(invalid());
        }
        for (memory, mut edit) in plan.memories.drain(..) {
            if memory.retired {
                continue;
            }
            if let Some(old) = memory.old {
                edit.values.retain(|id, v| !old.cells.get(id).is_some_and(|before| before.same_value(v)));
            }
            if edit.row.is_none() || !edit.values.is_empty() {
                plan.edits.push(edit);
            }
        }
        if allowing {
            for (table, _) in &plan.removals {
                rbac::authorize_catalogue_on(store.db, store.role, table.id, action::DELETE).await?;
            }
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
                .select(scope, group, choice, main_rows.get(index).copied(), &self.memories, &self.edits, self.comparing)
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
                if index == 0 {
                    eval.confirm_inputs(group, selected.choice).await?;
                }
                let mut proposals = Vec::new();
                self.withdrawn.clear();
                for target in &group.targets {
                    let pick = selected.targets.get(&target.key).ok_or_else(invalid)?;
                    let main = group.main == target.key;
                    // Recreate deleted source rows, but leave optional, answer-only rows deleted.
                    if self.comparing && target.can_create && !main && pick.row.is_none()
                        && !target.pairs.iter().any(|p| p.column.as_ref().is_some_and(|c| self.offered.contains(&c.id)))
                    {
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
                    let asked = eval.questions.len();
                    let review = self
                        .target(eval, target, pick, back, main && shared)
                        .await?;
                    let value = eval.rows.get(&target.key).cloned().unwrap_or(Cell::Empty);
                    if self.comparing && review.row == 0 {
                        proposals.push((&target.key, asked..eval.questions.len()));
                    }
                    if shown.insert(key, value).is_none() {
                        out.targets.push(review);
                    }
                }
                // A later link can decline a proposed row, including its questions.
                for (key, questions) in proposals.into_iter().rev() {
                    if self.withdrawn.contains(key) {
                        out.targets.retain(|t| &t.key != key);
                        eval.questions.drain(questions);
                    }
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

    async fn remember(
        &mut self,
        eval: &mut Eval<'_, '_>,
        target: &api::Target,
        mut memory: Memory,
        leave_out: bool,
    ) -> Result<()> {
        let config = need(&target.remember)?;
        // A key can reference a new row from earlier in this same group.
        if memory.keys.values().any(Cell::is_empty) && !leave_out {
            memory.keys = eval.pairs(&config.keys).await?;
        }
        if memory.keys.values().any(Cell::is_empty) {
            return Ok(());
        }
        let table = need(&config.table)?;
        let relation = eval.store.relation(table.id).await?;
        let mut values = memory.keys.clone();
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
                if !value.is_empty() && (eval.answer.inputs.contains_key(&input.ask)
                    || eval.defaults.get(&input.ask).is_some_and(|v| !v.is_empty()))
                {
                    memory.inputs.insert(input.ask.clone(), value.clone());
                }
                values.insert(column.id, value);
            }
        }
        let edit = Edit {
            table: table.clone(),
            row: memory.old.as_ref().map(|r| r.id),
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
        let mut values = Values::new();
        // A remembered choice supplies a link. Its fields describe a new
        // row only, never edits to a row picked from the catalogue.
        let pairs = if (target.remember.is_some() || self.taken.is_some() && !target.find.is_empty()) && old.is_some() {
            &[][..]
        } else {
            target.pairs.as_slice()
        };
        if self.comparing {
            eval.allow_fixed = old.is_none();
        }
        for pair in pairs {
            let column = need(&pair.column)?;
            let mapping = relation.column(column.id)?;
            let expr = need(&pair.value)?;
            let before = old.map(|r| r.read(column)).transpose()?;
            let comparing = self.comparing && old.is_some();
            if comparing && !self.offered.contains(&column.id) {
                continue;
            }
            if comparing && !self.changed.contains(&column.id)
                && let Some(api::value::Kind::First(list)) = &expr.kind
                && let Some(first) = list.values.first()
                && eval.value(first, Some(column)).await?.is_empty()
            {
                continue;
            }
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
            let asked = eval.questions.len();
            let mut suggested = if let Some(value) = typed {
                if old.is_some() || relation.links.contains_key(&column.id) {
                    return Err(invalid());
                }
                eval.show_parts(expr).await?;
                value
            } else if next && before.as_ref().is_some_and(|v| !v.is_empty()) {
                before.clone().ok_or_else(invalid)?
            } else {
                let value = eval.value(expr, Some(column)).await?;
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
            let offered = (!after.link_id().is_some_and(|id| id < 0)).then(|| after.to_proto());
            let matches = |a: &api::Accepted| a.target == target.key && a.row == out.row
                && a.column == column.id && a.after == offered;
            let ticked = eval.answer.accepted.iter().any(matches)
                || comparing && self.changed.contains(&column.id)
                    && !eval.answer.declined.iter().any(matches);
            let (state, write) = if comparing && before.as_ref().is_some_and(|v| !v.same_value(&after)) {
                (api::CellState::Different, ticked)
            } else {
                change(before.as_ref(), &after, ticked, total)
            };
            let declined = comparing && state == api::CellState::Different && !write;
            if declined {
                eval.questions.truncate(asked);
            }
            let empty = if write {
                after.is_empty()
            } else {
                before.as_ref().is_none_or(Cell::is_empty)
            };
            let mut cell = api::Cell {
                column: Some(column.clone()),
                state: state.into(),
                accepted: write && state == api::CellState::Different,
                missing: !declined && empty && (eval.missing_result || relation.required.contains(&column.id)),
                unrounded,
                before: before.as_ref().map(Cell::to_proto),
                after: offered,
                ..Default::default()
            };
            if let Some(link) = relation.links.get(&column.id) {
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
            if declined
                && let Some(api::value::Kind::Row(key)) = &expr.kind
            {
                // Keep the actual link. A suggested insert may already serve another line.
                eval.rows.insert(key.clone(), need(&before)?.clone());
                let rows = &need(&self.taken)?.rows;
                let insert = after.link_id()
                    .filter(|id| *id < 0 && !rows.iter().any(|r| r.targets.get(key) == Some(id)));
                // An insert with a later edit behind it keeps its number, so it stays in the review.
                if insert.is_none_or(|id| (-id) as usize == self.edits.len()) {
                    if insert.is_some() {
                        self.edits.pop();
                    }
                    self.withdrawn.insert(key.clone());
                }
            }
            if write && (old.is_some() || !after.is_empty()) {
                values.insert(column.id, after);
            }
            out.cells.push(cell);
        }
        if (!self.comparing || old.is_none()) && let Some(back) = back {
            values.insert(relation.column(back.id)?.id, link(eval.source.id));
        }
        let value = self.push(table, old.map(|r| r.id), values);
        eval.rows.insert(target.key.clone(), value);
        Ok(out)
    }
}

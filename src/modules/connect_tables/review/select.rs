use super::data::{Filter, Record};
use super::evaluate::{Eval, Values, usable};
use super::plan::Edit;
use super::*;
use std::collections::{BTreeSet, HashMap};

#[derive(Default)]
pub(super) struct Selection {
    pub row: Option<Record>,
    pub candidates: BTreeSet<i64>,
    pub needs_choice: bool,
    pub memory: Option<Memory>,
}

#[derive(Clone)]
pub(super) struct Memory {
    pub keys: Values,
    pub old: Option<Record>,
    pub retired: bool,
    // Answers the person typed or confirmed before, by ask key.
    pub inputs: HashMap<String, Cell>,
}

pub(super) struct Selected {
    pub choice: api::Choice,
    pub targets: HashMap<String, Selection>,
}

fn requested(
    answer: &api::Answer,
    target: &api::Target,
    main: bool,
    choice: api::Choice,
) -> Result<bool> {
    let create = answer.create.contains(&target.key) || main && choice == api::Choice::Create;
    if create && (!target.can_create || answer.rows.contains_key(&target.key)) {
        return Err(invalid());
    }
    Ok(create)
}

impl Eval<'_, '_> {
    pub(super) async fn remember(&mut self, remember: &api::Remember) -> Result<Memory> {
        let keys = self.pairs(&remember.keys).await?;
        let table = need(&remember.table)?.id;
        let old = if usable(&keys) {
            let mut rows = self.store.rows(table, Filter::equal(&keys)).await?;
            match rows.len() {
                0 | 1 => rows.pop(),
                _ => {
                    return Err(crate::i18n::status(
                        Code::FailedPrecondition,
                        "server-connect-review-duplicate",
                    ));
                }
            }
        } else {
            None
        };
        if let Some(row) = &old {
            for input in &remember.inputs {
                self.defaults
                    .insert(input.ask.clone(), row.read(need(&input.column)?)?);
            }
        }
        // Retirement leaves the unique key occupied. Leave that row untouched.
        let retired = old.is_none() && usable(&keys) && !self.store.rows(table, Filter {
            include_retired: true,
            ..Filter::equal(&keys)
        }).await?.is_empty();
        Ok(Memory { keys, old, retired, inputs: HashMap::new() })
    }

    pub(super) async fn use_linked(&mut self, group: &api::Group, main: Record) -> Result<()> {
        self.rows.insert(group.main.clone(), link(main.id));
        let pick = Selection { row: Some(main), ..Default::default() };
        let mut picks = HashMap::from([(group.main.clone(), pick)]);
        self.follow(group, &mut picks, true).await
    }

    // Follow reached_by backwards from a picked receipt, then its card.
    // Repeating the walk for each delivery keeps the two cards distinct.
    // A row that is already taken may lead to a retired one, which is then left empty.
    async fn follow(
        &mut self,
        group: &api::Group,
        picks: &mut HashMap<String, Selection>,
        taken: bool,
    ) -> Result<()> {
        for (i, target) in group.targets.iter().enumerate().rev() {
            let Some(via) = &target.reached_by else {
                continue;
            };
            if self.answer.rows.contains_key(&target.key) || self.answer.create.contains(&target.key) {
                continue;
            }
            let owner = need(&via.table)?.id;
            let Some(later) = group.targets[i + 1..]
                .iter()
                .find(|t| t.table.as_ref().is_some_and(|x| x.id == owner))
            else {
                return Err(invalid());
            };
            let Some(parent) = picks.get(&later.key).and_then(|p| p.row.as_ref()) else {
                continue;
            };
            let table = need(&target.table)?.id;
            let row = match parent.read(via)?.link_id() {
                Some(id) if taken => self.store.get_by_id(table, id, false).await?,
                Some(id) => Some(self.store.get(table, id).await?),
                None => None,
            };
            let pick = picks.entry(target.key.clone()).or_default();
            pick.needs_choice = row.is_none();
            pick.row = row;
            self.rows.insert(
                target.key.clone(),
                pick.row.as_ref().map_or(Cell::Empty, |r| link(r.id)),
            );
        }
        Ok(())
    }

    pub async fn select(
        &mut self,
        scope: &sources::Scope,
        group: &api::Group,
        choice: api::Choice,
        main_id: Option<i64>,
        prior: Option<&taken::Line>,
        pending: &[(Memory, Edit)],
        planned: &[Edit],
    ) -> Result<Selected> {
        use api::Choice;
        let mut picks = HashMap::new();
        for t in &group.targets {
            let table = need(&t.table)?.id;
            self.store.relation(table).await?;
            let id = if t.key == group.main {
                main_id
            } else {
                self.answer.rows.get(&t.key).copied()
            };
            if let Some(id) = id {
                // A draft keeps an address that was retired after it was written.
                let Some(row) = self.store.get_by_id(table, id, scope.definition.follow).await? else {
                    if scope.definition.follow && !t.can_create { continue; }
                    return Err(missing());
                };
                self.rows.insert(t.key.clone(), link(row.id));
                picks.insert(
                    t.key.clone(),
                    Selection {
                        row: Some(row),
                        ..Default::default()
                    },
                );
            }
        }
        self.follow(group, &mut picks, false).await?;
        let mut leave_out = choice == Choice::LeaveOut;
        for t in &group.targets {
            let table = need(&t.table)?.id;
            let main = t.key == group.main;
            let create = requested(self.answer, t, main, choice)?;
            let pick = picks.entry(t.key.clone()).or_default();
            if let Some(remember) = &t.remember {
                let memory = self.remember(remember).await?;
                let owner = need(&remember.table)?.id;
                let column = need(&remember.row)?.id;
                // The first line may already have picked or planned this item.
                if !main && !leave_out && pick.row.is_none()
                    && let Some((prior, edit)) = pending.iter()
                        .find(|(prior, edit)| prior.keys == memory.keys && edit.table.id == owner)
                    && let Some(id) = edit.values.get(&column).and_then(Cell::link_id)
                {
                    self.defaults.extend(prior.inputs.clone());
                    pick.memory = Some(memory);
                    pick.needs_choice = false;
                    if id > 0 {
                        pick.row = Some(self.store.get(table, id).await?);
                    }
                    self.rows.insert(t.key.clone(), link(id));
                    continue;
                }
                if !leave_out
                    && !create
                    && pick.row.is_none()
                    && !pick.needs_choice
                    && let Some(old) = &memory.old
                {
                    if let Some(id) = old.read(need(&remember.row)?)?.link_id() {
                        pick.row = self.store.rows(table, Filter {
                            id: Some(id), ..Default::default()
                        }).await?.pop();
                        pick.needs_choice = pick.row.is_none();
                    } else if choice == Choice::Unspecified
                        && group.can_leave_out
                        && main_id.is_none()
                    {
                        leave_out = true;
                    }
                }
                pick.memory = Some(memory);
            }
            if leave_out {
                continue;
            }
            if !create && pick.row.is_none() && !pick.needs_choice {
                let mut found = self.find(table, &t.find, None, if scope.definition.follow && !main { planned } else { &[] }).await?;
                if t.suggest_last
                    && let Some(row) = taken::Taken::last_pick(self.store, scope, t).await?
                {
                    found.rows.insert(row.id, row);
                }
                if main && let Some(back) = &group.link_back {
                    found
                        .rows
                        .retain(|_, row| row.cells.get(&back.id).is_some_and(Cell::is_empty));
                }
                if let Some(row) = found.agreed().filter(|r| r.id < 0) {
                    self.rows.insert(t.key.clone(), link(row.id));
                    continue;
                }
                found.rows.retain(|id, _| *id > 0);
                if scope.definition.follow && t.can_create && found.rows.len() > 1 {
                    // Nobody is asked here. The row used until now stays while it still fits.
                    let used = prior.and_then(|line| line.targets.get(&t.key)).copied();
                    if !used.is_some_and(|id| found.rows.contains_key(&id)) {
                        return Err(self.ambiguous(scope, t).await?);
                    }
                    found.rows.retain(|id, _| Some(*id) == used);
                }
                pick.row = found.agreed().cloned();
                pick.candidates.extend(found.rows.keys().copied());
                pick.needs_choice = pick.row.is_none()
                    && (!pick.candidates.is_empty()
                        || t.remember.is_some()
                        || !t.can_create
                        || main && choice == Choice::Link);
            }
            if let Some(row) = &pick.row {
                self.rows.insert(t.key.clone(), link(row.id));
            }
        }
        if leave_out {
            if !group.can_leave_out {
                return Err(invalid());
            }
            return Ok(Selected {
                choice: Choice::LeaveOut,
                targets: picks,
            });
        }
        self.follow(group, &mut picks, false).await?;
        let main = picks.get_mut(&group.main).ok_or_else(invalid)?;
        let mut effective = if let Some(row) = &main.row {
            if let Some(back) = &group.link_back
                && !row.read(back)?.is_empty()
                && !(scope.definition.follow && row.read(back)?.link_id() == Some(self.source.id))
            {
                return Err(crate::i18n::status(
                    Code::FailedPrecondition,
                    "server-connect-review-linked",
                ));
            }
            Choice::Link
        } else if main.needs_choice {
            if choice == Choice::Link {
                Choice::Link
            } else {
                Choice::Unspecified
            }
        } else {
            Choice::Create
        };
        if !scope.definition.follow && group.link_back.is_some() {
            let open = self.fitting(group, false).await?;
            // The goods may already be in one of these. Only the person knows.
            if choice == Choice::Unspecified && effective == Choice::Create && !open.is_empty() {
                main.needs_choice = true;
                effective = Choice::Unspecified;
            }
            main.candidates.extend(open);
        }
        Ok(Selected {
            choice: effective,
            targets: picks,
        })
    }

    // Several active rows fit. Another one would only add to them.
    async fn ambiguous(&mut self, scope: &sources::Scope, target: &api::Target) -> Result<Status> {
        let table = need(&target.table)?;
        let relation = self.store.relation(table.id).await?;
        let mut columns = Vec::new();
        for pair in target.find.iter().flat_map(|test| &test.pairs) {
            let name = &relation.column(need(&pair.column)?.id)?.display_name;
            if !columns.contains(name) {
                columns.push(name.clone());
            }
        }
        Ok(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-connect-ambiguous",
            &[
                ("name", scope.definition.name.clone()),
                ("table", relation.source.relation.clone()),
                ("columns", columns.join(", ")),
            ],
        ))
    }

    // A mapped link is either a selected row (item, supplier) or the
    // result of the preceding link tests (cards for that item and supplier).
    // Loose: a card that names only one of them, and not another one, fits too.
    pub(super) async fn fitting(&mut self, group: &api::Group, loose: bool) -> Result<Vec<i64>> {
        let mut choices: HashMap<String, Vec<Cell>> = self
            .rows
            .iter()
            .filter(|(_, v)| v.link_id().is_some_and(|id| id > 0))
            .map(|(key, v)| (key.clone(), vec![v.clone()]))
            .collect();
        for t in &group.targets {
            let main = t.key == group.main;
            let mut filter = Filter { loose, ..Filter::default() };
            for pair in &t.pairs {
                if let Some(api::value::Kind::Row(key)) = &need(&pair.value)?.kind {
                    let Some(ids) = choices.get(key) else {
                        filter.tests.clear();
                        break;
                    };
                    filter.tests.push((need(&pair.column)?.id, ids.clone()));
                }
            }
            if filter.tests.is_empty() {
                continue;
            }
            if main {
                filter.empty = Some(need(&group.link_back)?.id);
            }
            let rows = self.store.rows(need(&t.table)?.id, filter).await?;
            if main {
                return Ok(rows.into_iter().map(|r| r.id).collect());
            }
            choices.insert(t.key.clone(), rows.iter().map(|r| link(r.id)).collect());
        }
        Ok(vec![])
    }
}

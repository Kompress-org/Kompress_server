//! Plans what the program can do without asking. Every open row is looked at
//! alone. A row that is not certain leaves nothing behind in the plan, and only
//! the rows that need it wait with it. The review of a person is not touched.

use super::super::data::{Filter, Record};
use super::super::evaluate::usable;
use super::super::sources::{Document, SourcePath};
use super::*;
use api::value::Kind;
use std::collections::BTreeMap;

/// A group of the connection and a source row in it.
pub(in crate::modules::connect_tables::review) type Place = (String, i64);

type Numbers = HashMap<i64, (u128, usize)>;

pub(in crate::modules::connect_tables::review) struct Wanted<'a> {
    /// The rows nobody linked or marked yet, by table and row.
    pub open: &'a BTreeSet<(i64, i64)>,
    /// Of these, the ones a person has to do, with the reason.
    pub doubts: &'a BTreeMap<(i64, i64), String>,
    /// What a table refused when it was written, with the reason.
    pub refused: &'a BTreeMap<Place, String>,
}

/// What is known about one open row.
pub(in crate::modules::connect_tables::review) struct Verdict {
    pub row: (i64, i64),
    /// The link column of the record it would get.
    pub back: i64,
    /// Why it waits for a person.
    pub doubt: Option<String>,
    /// What a person should know before it is created.
    pub notice: Option<String>,
    /// Known values of a new record, by the name of the column.
    pub values: BTreeMap<String, String>,
}

pub(in crate::modules::connect_tables::review) struct Certain {
    pub plan: Plan,
    pub verdicts: Vec<Verdict>,
    /// Which row each edit of the plan belongs to.
    pub places: Vec<Option<Place>>,
}

/// What stands in the way of one row. Anything else ends the whole look.
pub(in crate::modules::connect_tables::review) fn doubtful(error: Status) -> Result<String> {
    match error.code() {
        Code::InvalidArgument
        | Code::FailedPrecondition
        | Code::NotFound
        | Code::PermissionDenied
        | Code::AlreadyExists
        | Code::OutOfRange => Ok(error.message().to_owned()),
        _ => Err(error),
    }
}

fn named(key: &str, name: &str) -> String {
    crate::i18n::text_args(key, &[("name", name.to_owned())])
}

fn label(target: &api::Target) -> &str {
    match &target.table {
        Some(table) if target.label.is_empty() => &table.name,
        _ => &target.label,
    }
}

/// The rows of other groups that the rows of this one are made with.
fn needs(group: &api::Group) -> BTreeSet<&str> {
    let mut keys = BTreeSet::new();
    let mut values = Vec::new();
    for target in &group.targets {
        let remembered = target.remember.iter().flat_map(|remember| &remember.keys);
        let found = target.find.iter().flat_map(|test| &test.pairs);
        let pairs = target.pairs.iter().chain(found).chain(remembered);
        values.extend(pairs.filter_map(|pair| pair.value.as_ref()));
    }
    while let Some(value) = values.pop() {
        let tests = match &value.kind {
            Some(Kind::Row(key)) => {
                keys.insert(key.as_str());
                continue;
            }
            Some(Kind::Multiply(op) | Kind::Divide(op)) => {
                values.extend(op.left.as_deref());
                values.extend(op.right.as_deref());
                continue;
            }
            Some(Kind::First(list)) => {
                values.extend(&list.values);
                continue;
            }
            Some(Kind::Ask(ask)) => {
                values.extend(ask.initial.as_deref());
                continue;
            }
            Some(Kind::Lookup(lookup)) => &lookup.find,
            Some(Kind::Child(child)) => &child.find,
            Some(Kind::Reduced(reduced)) => &reduced.find,
            _ => continue,
        };
        let pairs = tests.iter().flat_map(|test| &test.pairs);
        values.extend(pairs.filter_map(|pair| pair.value.as_ref()));
    }
    keys.retain(|key| !group.targets.iter().any(|target| target.key == *key));
    keys
}

/// Numbers are written with spaces, dots and leading zeros or without them.
fn contradicts(known: Option<&Cell>, told: &Cell) -> bool {
    let plain = |cell: &Cell| {
        let signs = cell
            .to_string()
            .chars()
            .filter(|sign| sign.is_alphanumeric())
            .collect::<String>();
        signs.trim_start_matches('0').to_uppercase()
    };
    let Some(known) = known.filter(|known| !known.is_empty()) else {
        return false;
    };
    !told.is_empty() && told.link_id().is_none() && plain(known) != plain(told)
}

/// The plan before a row, to go back to.
struct Mark {
    edits: usize,
    memories: usize,
    claimed: BTreeSet<(i64, i64)>,
    left_out: BTreeSet<(i64, i64)>,
    numbers: Numbers,
}

impl Mark {
    fn of(plan: &Plan, numbers: &Numbers) -> Self {
        Self {
            edits: plan.edits.len(),
            memories: plan.memories.len(),
            claimed: plan.claimed.clone(),
            left_out: plan.left_out.clone(),
            numbers: numbers.clone(),
        }
    }

    fn undo(&self, plan: &mut Plan, numbers: &mut Numbers) {
        plan.edits.truncate(self.edits);
        plan.memories.truncate(self.memories);
        plan.claimed.clone_from(&self.claimed);
        plan.left_out.clone_from(&self.left_out);
        numbers.clone_from(&self.numbers);
    }
}

/// What a look at one row gave.
#[derive(Default)]
struct Tried {
    rows: HashMap<String, Cell>,
    left_out: bool,
    doubt: Option<String>,
    notice: Option<String>,
    values: BTreeMap<String, String>,
}

struct Look<'a> {
    scope: &'a Scope,
    group: &'a api::Group,
    path: &'a SourcePath<'a>,
    source: &'a Record,
    /// What the earlier groups supply.
    earlier: &'a HashMap<String, Cell>,
}

impl Look<'_> {
    fn answer(&self, choice: api::Choice, create: &[String]) -> api::Answer {
        api::Answer {
            group: self.group.key.clone(),
            source_row: self.source.id,
            choice: choice.into(),
            create: create.to_vec(),
            ..Default::default()
        }
    }

    fn eval<'e, 'db>(
        &'e self,
        store: &'e mut Store<'db>,
        answer: &'e api::Answer,
        numbers: &'e mut Numbers,
    ) -> Eval<'e, 'db> {
        Eval {
            store,
            path: self.path,
            source: self.source,
            parts: vec![],
            answer,
            rows: self.earlier.clone(),
            defaults: HashMap::new(),
            questions: vec![],
            missing_result: false,
            allow_fixed: true,
            numbers,
        }
    }

    /// The rows a linked record leads to.
    async fn linked(
        &self,
        store: &mut Store<'_>,
        numbers: &mut Numbers,
        main: Record,
    ) -> Result<Option<HashMap<String, Cell>>> {
        let answer = self.answer(api::Choice::Unspecified, &[]);
        let mut eval = self.eval(store, &answer, numbers);
        match eval.use_linked(self.group, main).await {
            Ok(()) => Ok(Some(eval.rows)),
            Err(error) => doubtful(error).map(|_| None),
        }
    }

    /// Plans the row with the answers the program gives by itself. Remembered
    /// answers come first, and goods nobody remembers are new.
    async fn plan(
        &self,
        plan: &mut Plan,
        store: &mut Store<'_>,
        numbers: &mut Numbers,
    ) -> Result<Tried> {
        let mark = Mark::of(plan, numbers);
        let mut create = Vec::new();
        loop {
            let answer = self.answer(api::Choice::Unspecified, &create);
            let mut out = api::ReviewRow::default();
            let mut eval = self.eval(&mut *store, &answer, &mut *numbers);
            plan.line(&mut eval, self.scope, self.group, &mut out, false)
                .await?;
            if out.choice() == api::Choice::LeaveOut {
                return Ok(Tried {
                    left_out: true,
                    ..Default::default()
                });
            }
            let fresh = self.new_goods(&mut eval, &out).await?;
            if !fresh.is_empty() {
                drop(eval);
                create.extend(fresh);
                mark.undo(plan, numbers);
                continue;
            }
            let mut tried = Tried {
                doubt: self.problem(&out, &eval.questions),
                values: self.known(&out),
                ..Default::default()
            };
            if tried.doubt.is_none() {
                (tried.doubt, tried.notice) = self.recognise(&mut eval, &out).await?;
            }
            tried.rows = eval.rows;
            return Ok(tried);
        }
    }

    /// What a new record would get when a person creates it, however uncertain
    /// the rest of the row is.
    async fn values(
        &self,
        plan: &mut Plan,
        store: &mut Store<'_>,
        numbers: &mut Numbers,
    ) -> Result<BTreeMap<String, String>> {
        let answer = self.answer(api::Choice::Create, &[]);
        let mut out = api::ReviewRow::default();
        let mut eval = self.eval(store, &answer, numbers);
        match plan
            .line(&mut eval, self.scope, self.group, &mut out, false)
            .await
        {
            Ok(()) => Ok(self.known(&out)),
            Err(error) => doubtful(error).map(|_| BTreeMap::new()),
        }
    }

    /// Only what the connection reads for certain. A suggested number is not,
    /// and neither is a row that does not exist yet.
    fn known(&self, out: &api::ReviewRow) -> BTreeMap<String, String> {
        let main = self
            .group
            .targets
            .iter()
            .find(|target| target.key == self.group.main);
        let shown = out
            .targets
            .iter()
            .find(|target| target.key == self.group.main && target.row == 0);
        let (Some(main), Some(shown)) = (main, shown) else {
            return BTreeMap::new();
        };
        let numbered = |id: i64| {
            main.pairs.iter().any(|pair| {
                pair.column.as_ref().is_some_and(|column| column.id == id)
                    && matches!(pair.value.as_ref().and_then(|value| value.kind.as_ref()),
                        Some(Kind::Ask(ask)) if ask.suggest_next)
            })
        };
        let known = |cell: &api::Cell| {
            let column = cell.column.as_ref()?;
            let value = Cell::from_request(cell.after.clone()?, &column.name).ok()?;
            (!value.is_empty() && !numbered(column.id))
                .then(|| (column.name.clone(), value.to_string()))
        };
        shown.cells.iter().filter_map(known).collect()
    }

    /// The goods and similar rows that nobody ever chose for these keys. A
    /// choice that can not be remembered would be asked for again and again.
    async fn new_goods(
        &self,
        eval: &mut Eval<'_, '_>,
        out: &api::ReviewRow,
    ) -> Result<Vec<String>> {
        let mut fresh = Vec::new();
        for target in &self.group.targets {
            let open = out.targets.iter().any(|shown| {
                shown.key == target.key && shown.needs_choice && shown.candidates.is_empty()
            });
            let Some(remember) = target
                .remember
                .as_ref()
                .filter(|_| open && target.can_create && target.key != self.group.main)
            else {
                continue;
            };
            let memory = eval.remember(remember).await?;
            let nameless = memory.keys.values().any(Cell::is_empty);
            if !nameless && memory.old.is_none() && !memory.retired {
                fresh.push(target.key.clone());
            }
        }
        Ok(fresh)
    }

    /// What the review would ask a person about.
    fn problem(&self, out: &api::ReviewRow, questions: &[api::Question]) -> Option<String> {
        if let Some(open) = out.targets.iter().find(|target| target.needs_choice) {
            let target = self
                .group
                .targets
                .iter()
                .find(|target| target.key == open.key);
            return Some(named("server-checklist-choose", target.map_or("", label)));
        }
        // A row that was found stays as it is, also with empty columns.
        let mut cells = out
            .targets
            .iter()
            .filter(|target| target.row == 0 || target.key == self.group.main)
            .flat_map(|target| &target.cells);
        let cell = cells
            .find(|cell| cell.missing)
            .and_then(|cell| cell.column.as_ref());
        let question = questions.iter().find(|question| question.missing);
        let name = cell
            .map(|column| column.name.as_str())
            .or(question.map(|question| question.label.as_str()))?;
        Some(named("server-checklist-missing", name))
    }

    /// A found row has to fit everything the document says about it, not only
    /// one of its numbers. Without any number nobody can tell whether a new row
    /// is really new. That does not stop the program, but a person has to know.
    async fn recognise(
        &self,
        eval: &mut Eval<'_, '_>,
        out: &api::ReviewRow,
    ) -> Result<(Option<String>, Option<String>)> {
        let mut notice = None;
        for target in self
            .group
            .targets
            .iter()
            .filter(|target| !target.find.is_empty())
        {
            let Some(shown) = out.targets.iter().find(|shown| shown.key == target.key) else {
                continue;
            };
            let table = need(&target.table)?.id;
            let found = match shown.row {
                0 => None,
                row => eval.store.get_by_id(table, row, false).await?,
            };
            let mut asked = false;
            for test in &target.find {
                if !eval.meets(&test.only_when).await? {
                    continue;
                }
                let values = eval.pairs(&test.pairs).await?;
                if let Some(row) = &found {
                    if values
                        .iter()
                        .any(|(id, value)| contradicts(row.cells.get(id), value))
                    {
                        return Ok((
                            Some(named("server-checklist-contradiction", label(target))),
                            None,
                        ));
                    }
                } else if usable(&values) {
                    asked = true;
                    let any = Filter {
                        include_retired: true,
                        ..Filter::equal(&values)
                    };
                    if !eval.store.rows(table, any).await?.is_empty() {
                        return Ok((Some(named("server-checklist-retired", label(target))), None));
                    }
                }
            }
            if found.is_none() && !asked && notice.is_none() {
                notice = Some(match self.group.each {
                    None => crate::i18n::text("server-checklist-nameless"),
                    Some(_) => named("server-checklist-unknown", label(target)),
                });
            }
        }
        Ok((None, notice))
    }
}

/// The rights that were asked for already, by table and whether to add or change.
type Rights = HashMap<(i64, bool), bool>;

async fn permitted(
    store: &mut Store<'_>,
    rights: &mut Rights,
    table: i64,
    add: bool,
) -> Result<bool> {
    if let Some(known) = rights.get(&(table, add)) {
        return Ok(*known);
    }
    let action = if add { action::INSERT } else { action::UPDATE };
    let right = match rbac::authorize_catalogue_on(store.db, store.role, table, action).await {
        Ok(()) => true,
        Err(error) if error.code() == Code::PermissionDenied => false,
        Err(error) => return Err(error),
    };
    rights.insert((table, add), right);
    Ok(right)
}

/// The first table in which the person may not write what this row needs.
async fn forbidden(
    plan: &Plan,
    mark: &Mark,
    store: &mut Store<'_>,
    rights: &mut Rights,
) -> Result<Option<String>> {
    let remembered = plan.memories[mark.memories..]
        .iter()
        .filter(|(memory, _)| memory.old.is_none() && !memory.retired)
        .map(|(_, edit)| edit);
    for edit in plan.edits[mark.edits..].iter().chain(remembered) {
        if !permitted(store, rights, edit.table.id, edit.row.is_none()).await? {
            return Ok(Some(named("server-checklist-right", &edit.table.name)));
        }
    }
    Ok(None)
}

/// Why a row has to wait for one of another group.
fn waits(scope: &Scope, key: &str) -> String {
    let mut targets = scope
        .definition
        .groups
        .iter()
        .flat_map(|group| &group.targets);
    let target = targets.find(|target| target.key == key);
    named("server-checklist-waits", target.map_or(key, label))
}

/// One pass over all rows. Also names the groups that only help other rows,
/// such as the supplier, and helped none of them.
async fn pass(
    store: &mut Store<'_>,
    scope: &Scope,
    root: &Record,
    doc: &Document,
    wanted: &Wanted<'_>,
    unused: &BTreeSet<String>,
) -> Result<(Certain, BTreeSet<String>)> {
    let mut plan = Plan {
        keep_found: true,
        ..Default::default()
    };
    let (mut verdicts, mut places) = (Vec::new(), Vec::new());
    let (mut numbers, mut rights) = (Numbers::new(), Rights::new());
    let mut earlier = HashMap::new();
    // Why a helping group supplies nothing. No item of its own can say it.
    let mut failed = BTreeMap::<&str, String>::new();
    let mut helpers = Vec::new();
    let mut used = BTreeSet::<&str>::new();
    let mut notice = None;
    for group in scope
        .definition
        .groups
        .iter()
        .filter(|group| group.each_of.is_none())
    {
        let back = group.link_back.as_ref().map(|column| column.id);
        // Nothing would tell that such a row was made before.
        if back.is_none() && (group.each.is_some() || unused.contains(&group.key)) {
            continue;
        }
        let path = doc.source_path(root, group);
        let needed = needs(group);
        for source in path.rows {
            let row = (source.table, source.id);
            let place = (group.key.clone(), source.id);
            let state = doc.state(group, source);
            let look = Look {
                scope,
                group,
                path: &path,
                source,
                earlier: &earlier,
            };
            if state == api::RowState::Linked && group.each.is_none() {
                let linked = match doc.linked_main(store, group).await? {
                    Some(main) => look.linked(store, &mut numbers, main).await?,
                    None => None,
                };
                if let Some(rows) = linked {
                    earlier = rows;
                }
                continue;
            }
            if state != api::RowState::Waiting || back.is_some() && !wanted.open.contains(&row) {
                continue;
            }
            let mark = Mark::of(&plan, &numbers);
            let missing = needed
                .iter()
                .find(|key| earlier.get(**key).is_none_or(Cell::is_empty));
            let known = wanted
                .doubts
                .get(&row)
                .or_else(|| wanted.refused.get(&place))
                .cloned();
            let doubt = known.or_else(|| {
                missing.map(|key| {
                    failed
                        .get(key)
                        .cloned()
                        .unwrap_or_else(|| waits(scope, key))
                })
            });
            let mut tried = match doubt {
                Some(doubt) => Tried {
                    doubt: Some(doubt),
                    ..Default::default()
                },
                None => match look.plan(&mut plan, store, &mut numbers).await {
                    Ok(tried) => tried,
                    Err(error) => Tried {
                        doubt: Some(doubtful(error)?),
                        ..Default::default()
                    },
                },
            };
            if tried.doubt.is_none() {
                tried.doubt = forbidden(&plan, &mark, store, &mut rights).await?;
            }
            if let Some(doubt) = &tried.doubt {
                mark.undo(&mut plan, &mut numbers);
                if back.is_none() {
                    failed.extend(
                        group
                            .targets
                            .iter()
                            .map(|target| (target.key.as_str(), doubt.clone())),
                    );
                } else if tried.values.is_empty() {
                    tried.values = look.values(&mut plan, store, &mut numbers).await?;
                    mark.undo(&mut plan, &mut numbers);
                }
            } else {
                places.resize(plan.edits.len(), Some(place));
                if back.is_none() {
                    if plan.edits.len() > mark.edits {
                        helpers.push(group);
                    }
                    notice = tried.notice.take();
                } else {
                    // Told once, with the first row that brings the new supplier.
                    if !needed.is_empty() && tried.notice.is_none() {
                        tried.notice = notice.take();
                    }
                    used.extend(&needed);
                }
                if group.each.is_none() && !tried.left_out {
                    earlier = tried.rows;
                }
            }
            if let Some(back) = back {
                verdicts.push(Verdict {
                    row,
                    back,
                    doubt: tried.doubt,
                    notice: tried.notice,
                    values: tried.values,
                });
            }
        }
    }
    for edit in plan.changed_memories() {
        // Changing what was remembered is a help for the next time, not a part of this document.
        if edit.row.is_none() || permitted(store, &mut rights, edit.table.id, false).await? {
            plan.edits.push(edit);
            places.push(None);
        }
    }
    let idle = helpers
        .into_iter()
        .filter(|group| {
            !group
                .targets
                .iter()
                .any(|target| used.contains(target.key.as_str()))
        })
        .map(|group| group.key.clone())
        .collect();
    let certain = Certain {
        plan,
        verdicts,
        places,
    };
    Ok((certain, idle))
}

impl Plan {
    /// Everything that is certain about the open rows of a document, and why
    /// the others are not. A supplier is made only together with a row for it.
    pub(in crate::modules::connect_tables::review) async fn certain(
        store: &mut Store<'_>,
        scope: &Scope,
        root: &Record,
        doc: &Document,
        wanted: &Wanted<'_>,
    ) -> Result<Certain> {
        store.set_cache_reads(true);
        let result = async {
            let (certain, idle) = pass(store, scope, root, doc, wanted, &BTreeSet::new()).await?;
            if idle.is_empty() {
                return Ok(certain);
            }
            let (planned, _) = pass(store, scope, root, doc, wanted, &idle).await?;
            Ok(Certain {
                verdicts: certain.verdicts,
                ..planned
            })
        }
        .await;
        store.set_cache_reads(false);
        result
    }
}

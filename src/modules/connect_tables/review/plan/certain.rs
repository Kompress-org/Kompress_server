//! Plans what the program can do without asking. Every open row is looked at
//! alone. A row that is not certain leaves nothing behind in the plan, and only
//! the rows that need it wait with it. The review of a person is not touched.

use super::super::data::{Filter, Record};
use super::super::evaluate::usable;
use super::super::repeats::{Measure, number, origin};
use super::super::sources::{Document, SourcePath};
use super::*;
use crate::catalog::shared::link_paths::MAX_DEPTH;
use crate::column_types::iban::plain_iban;
use api::value::Kind;
use common::proto::kompress::common::CellValue;
use rust_decimal::Decimal;
use std::collections::BTreeMap;

/// A group of the connection and a source row in it.
pub(in crate::modules::connect_tables::review) type Place = (String, i64);

type Numbers = HashMap<i64, (u128, usize)>;

pub(in crate::modules::connect_tables::review) struct Wanted<'a> {
    /// Only look up existing records for the form, even in a helping group.
    pub forms: bool,
    /// The rows to look at, by table and row.
    pub open: &'a BTreeSet<(i64, i64)>,
    /// Of these, the ones a person has to do, with the reason.
    pub doubts: &'a BTreeMap<(i64, i64), String>,
    /// Rows with a count that is not one of single pieces.
    pub packed: &'a BTreeSet<(i64, i64)>,
    /// Of these, the ones counted in a measure such as a kilogram.
    pub measured: &'a BTreeSet<(i64, i64)>,
    /// The columns of the source with a count or an amount, those with the unit
    /// of a count, and the one with the number of the document.
    pub measures: &'a BTreeMap<i64, Measure>,
    pub units: &'a BTreeSet<i64>,
    pub number: Option<i64>,
    /// Bank accounts nobody confirmed, without spaces and in capitals.
    pub unconfirmed: &'a BTreeSet<String>,
    /// What a table refused when it was written, with the reason.
    pub refused: &'a BTreeMap<Place, String>,
    /// The table of the remembered choices refused one.
    pub forget: bool,
}

/// What a new record would get in one column.
pub(in crate::modules::connect_tables::review) struct Filled {
    pub column: i64,
    pub name: String,
    pub value: Cell,
    pub display: String,
    /// A count or an amount of the document. Neither a rate nor the price of one
    /// piece is one.
    pub size: bool,
}

/// A record without a link that may be the one a row would create.
pub(in crate::modules::connect_tables::review) struct Same {
    pub record: i64,
    /// Empty when it has none.
    pub name: String,
}

/// What is known about one open row.
pub(in crate::modules::connect_tables::review) struct Verdict {
    pub row: (i64, i64),
    /// The link column of the record it would get.
    pub back: i64,
    /// Why it waits for a person.
    pub doubt: Option<String>,
    /// The record this doubt is about.
    pub same: Option<Same>,
    /// What a person should know before it is created.
    pub notice: Option<String>,
    /// Known values of a new record.
    pub values: Vec<Filled>,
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

/// Every value the rows of this group are made with.
pub(in crate::modules::connect_tables) fn values(group: &api::Group) -> Vec<&api::Value> {
    let mut values = Vec::new();
    for target in &group.targets {
        let remembered = target.remember.iter().flat_map(|remember| &remember.keys);
        let found = target.find.iter().flat_map(|test| &test.pairs);
        let pairs = target.pairs.iter().chain(found).chain(remembered);
        values.extend(pairs.filter_map(|pair| pair.value.as_ref()));
    }
    nested(values)
}

/// These values and all those inside of them.
fn nested(mut pending: Vec<&api::Value>) -> Vec<&api::Value> {
    let mut found = Vec::new();
    while let Some(value) = pending.pop() {
        found.push(value);
        let tests = match &value.kind {
            Some(Kind::Multiply(op) | Kind::Divide(op)) => {
                pending.extend(op.left.as_deref());
                pending.extend(op.right.as_deref());
                continue;
            }
            Some(Kind::First(list)) => {
                pending.extend(&list.values);
                continue;
            }
            Some(Kind::Ask(ask)) => {
                pending.extend(ask.initial.as_deref());
                continue;
            }
            Some(Kind::Lookup(lookup)) => &lookup.find,
            Some(Kind::Child(child)) => &child.find,
            Some(Kind::Reduced(reduced)) => &reduced.find,
            _ => continue,
        };
        let pairs = tests.iter().flat_map(|test| &test.pairs);
        pending.extend(pairs.filter_map(|pair| pair.value.as_ref()));
    }
    found
}

/// The rows of other groups that the rows of this one are made with.
fn needs(group: &api::Group) -> BTreeSet<&str> {
    let rows = values(group)
        .into_iter()
        .filter_map(|value| match &value.kind {
            Some(Kind::Row(key)) => Some(key.as_str()),
            _ => None,
        });
    rows.filter(|key| !group.targets.iter().any(|target| target.key == *key))
        .collect()
}

/// The questions about a number something is counted with, such as the pieces
/// in a package, for which the connection only suggests a fixed one.
fn factors(group: &api::Group) -> Vec<&api::Ask> {
    let operands = values(group)
        .into_iter()
        .filter_map(|value| match &value.kind {
            Some(Kind::Multiply(op) | Kind::Divide(op)) => {
                Some([op.left.as_deref(), op.right.as_deref()])
            }
            _ => None,
        });
    let asked = operands
        .flatten()
        .flatten()
        .filter_map(|value| match &value.kind {
            Some(Kind::Ask(ask)) => Some(&**ask),
            _ => None,
        });
    let fixed = |ask: &&api::Ask| {
        nested(ask.initial.as_deref().into_iter().collect())
            .iter()
            .any(|value| matches!(value.kind, Some(Kind::Fixed(_))))
    };
    asked.filter(fixed).collect()
}

pub(in crate::modules::connect_tables::review) fn suggested(
    group: &api::Group,
) -> BTreeSet<String> {
    let asked = factors(group).into_iter();
    asked.map(|ask| ask.key.clone()).collect()
}

/// The answers for goods that are counted as on the document. None: the
/// connection suggests another number than one, and only a person knows why.
fn as_counted(group: &api::Group) -> Option<HashMap<String, CellValue>> {
    let one = |ask: &api::Ask| {
        let initial = ask.initial.as_deref()?;
        let Some(Kind::Fixed(value)) = &initial.kind else {
            return None;
        };
        let known = Cell::from_request(value.clone(), &ask.key).ok()?;
        let (known, money) = number(Some(&known))?;
        (initial.only_when.is_empty() && money.is_none() && known == Decimal::ONE)
            .then(|| (ask.key.clone(), value.clone()))
    };
    factors(group).into_iter().map(one).collect()
}

/// The document itself says it. A fixed value and the next number say nothing
/// about whether two rows are the same.
fn told(pair: &api::Pair) -> bool {
    let told = |value: &&api::Value| {
        matches!(
            value.kind,
            Some(Kind::Source(_) | Kind::Child(_) | Kind::Reduced(_) | Kind::Share(_))
        )
    };
    nested(pair.value.iter().collect()).iter().any(told)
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

/// Both have a value, and not the same one. A credit note turns the sign round.
fn differs(known: Option<&Cell>, told: Option<&Cell>) -> bool {
    let (Some(known), Some(told)) = (known, told) else {
        return false;
    };
    if known.is_empty() || told.is_empty() {
        return false;
    }
    let size = |cell: &Cell| {
        let (value, money) = number(Some(cell))?;
        Some((
            value.abs(),
            money.map(|money| money.currency().iso_alpha_code),
        ))
    };
    match (size(known), size(told)) {
        (Some(known), Some(told)) => known != told,
        _ => !known.same_value(told),
    }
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

/// The values a new record would get.
fn written(target: &api::ReviewTarget) -> Result<Values> {
    let mut values = Values::new();
    for cell in &target.cells {
        if let (Some(column), Some(value)) = (&cell.column, &cell.after) {
            let value = Cell::from_request(value.clone(), &column.name)?;
            values.insert(column.id, value);
        }
    }
    Ok(values)
}

/// What a look at one row gave.
#[derive(Default)]
struct Tried {
    rows: HashMap<String, Cell>,
    doubt: Option<String>,
    same: Option<Same>,
    notice: Option<String>,
    values: Vec<Filled>,
}

struct Look<'a> {
    scope: &'a Scope,
    group: &'a api::Group,
    path: &'a SourcePath<'a>,
    source: &'a Record,
    /// What the earlier groups supply.
    earlier: &'a HashMap<String, Cell>,
    /// Of these, the records that are linked to the document already.
    parents: &'a BTreeSet<&'a str>,
    /// Its count is not one of single pieces.
    packed: bool,
    /// It is counted in a measure such as a kilogram.
    measured: bool,
    measures: &'a BTreeMap<i64, Measure>,
    units: &'a BTreeSet<i64>,
    number: Option<i64>,
    unconfirmed: &'a BTreeSet<String>,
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
            person_only: match self.packed {
                true => suggested(self.group),
                false => BTreeSet::new(),
            },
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
        let mut inputs = HashMap::new();
        let mut choice = api::Choice::Unspecified;
        loop {
            let answer = api::Answer {
                inputs: inputs.clone(),
                ..self.answer(choice, &create)
            };
            let mut out = api::ReviewRow::default();
            let mut eval = self.eval(&mut *store, &answer, &mut *numbers);
            plan.line(&mut eval, self.scope, self.group, &mut out, false)
                .await?;
            if out.choice() == api::Choice::LeaveOut {
                // Perhaps the person has just taken this back.
                return Ok(Tried {
                    doubt: Some(crate::i18n::text("server-checklist-left-out")),
                    ..Default::default()
                });
            }
            let fresh = self.new_goods(&mut eval, &out).await?;
            if !fresh.is_empty() {
                drop(eval);
                // Nothing is packed in a kilogram, so new goods are counted as on the
                // document from now on, and that is remembered for this unit.
                if self.measured && fresh.iter().all(|key| self.by_unit(key)) {
                    inputs = as_counted(self.group).unwrap_or_default();
                }
                create.extend(fresh);
                mark.undo(plan, numbers);
                continue;
            }
            // The review asks a person about every record without a link that fits.
            // Here its values decide whether it could be the same one at all.
            if choice == api::Choice::Unspecified && self.only_open(&mut eval, &out).await? {
                drop(eval);
                choice = api::Choice::Create;
                mark.undo(plan, numbers);
                continue;
            }
            let mut tried = Tried {
                doubt: self.problem(&out, &eval),
                values: self.known(&out),
                ..Default::default()
            };
            if tried.doubt.is_none() {
                (tried.doubt, tried.notice) = self.recognise(&mut eval, &out).await?;
            }
            if tried.doubt.is_none() && !inputs.is_empty() {
                tried.doubt = self.another_unit(&mut eval, &create).await?;
            }
            if tried.doubt.is_none()
                && let Some((doubt, same)) = self.already_there(plan, &mut eval, &out, &create).await?
            {
                (tried.doubt, tried.same) = (Some(doubt), same);
            }
            if tried.doubt.is_none() {
                let (doubt, notice) = self.withhold(plan, &mark, eval.store).await?;
                tried.doubt = doubt;
                tried.notice = join(tried.notice, notice);
            }
            if let Some(key) = create.first() {
                let mut targets = self.group.targets.iter();
                let target = targets.find(|target| target.key == *key).ok_or_else(invalid)?;
                let new = named("server-checklist-new", &need(&target.table)?.name);
                tried.notice = join(tried.notice, Some(new));
            }
            tried.rows = eval.rows;
            return Ok(tried);
        }
    }

    /// This value reads the unit of the document.
    fn reads_unit(&self, value: Option<&api::Value>) -> bool {
        nested(value.into_iter().collect()).iter().any(
            |value| matches!(&value.kind, Some(Kind::Source(column)) if self.units.contains(&column.id)),
        )
    }

    /// The choice of these goods is remembered for each unit of its own. Without
    /// that, what counts for a kilogram would also count for a box of them.
    fn by_unit(&self, key: &str) -> bool {
        let target = self.group.targets.iter().find(|target| target.key == key);
        target
            .and_then(|target| target.remember.as_ref())
            .is_some_and(|remember| remember.keys.iter().any(|pair| self.reads_unit(pair.value.as_ref())))
    }

    /// The same goods of the supplier are remembered in another unit, so they are
    /// not new. How the two units belong together only a person knows.
    async fn another_unit(
        &self,
        eval: &mut Eval<'_, '_>,
        create: &[String],
    ) -> Result<Option<String>> {
        for target in &self.group.targets {
            let Some(remember) = &target.remember else {
                continue;
            };
            if !create.contains(&target.key) {
                continue;
            }
            let mut keys = remember.keys.clone();
            keys.retain(|pair| !self.reads_unit(pair.value.as_ref()));
            let same = eval.pairs(&keys).await?;
            if !usable(&same) {
                continue;
            }
            let goods = need(&remember.row)?;
            let known = eval.store.rows(need(&remember.table)?.id, Filter::equal(&same)).await?;
            for row in known {
                if let Some(id) = row.read(goods)?.link_id() {
                    let name = eval.store.label(need(&target.table)?.id, id).await?;
                    return Ok(Some(named("server-checklist-known", &name)));
                }
            }
        }
        Ok(None)
    }

    /// This value is a bank account nobody confirmed.
    fn account<'c>(&self, value: &'c Cell) -> Option<&'c str> {
        match value {
            Cell::Text(text) if self.unconfirmed.contains(&plain_iban(text)) => Some(text.trim()),
            _ => None,
        }
    }

    /// An account nobody confirmed stays out of the new records of this row, and
    /// the person reads it before. A record that can not be without it waits.
    async fn withhold(
        &self,
        plan: &mut Plan,
        mark: &Mark,
        store: &mut Store<'_>,
    ) -> Result<(Option<String>, Option<String>)> {
        let told = |key: &str, account: &str, table: &api::Table| {
            let args = [("account", account.to_owned()), ("table", table.name.clone())];
            Some(crate::i18n::text_args(key, &args))
        };
        let mut notice = None;
        for edit in &mut plan.edits[mark.edits..] {
            for (column, value) in &mut edit.values {
                let Some(account) = self.account(value).map(str::to_owned) else {
                    continue;
                };
                if store.required(edit.table.id).await?.contains(column) {
                    let needed = told("server-checklist-account-needed", &account, &edit.table);
                    return Ok((needed, None));
                }
                let left = told("server-checklist-account-left", &account, &edit.table);
                notice = join(notice, left);
                *value = Cell::Empty;
            }
        }
        // What is remembered for the next time is nothing without its values.
        for (_, edit) in &plan.memories[mark.memories..] {
            if let Some(account) = edit.values.values().find_map(|value| self.account(value)) {
                let needed = told("server-checklist-account-needed", account, &edit.table);
                return Ok((needed, None));
            }
        }
        Ok((None, notice))
    }

    /// What a new record would get when a person creates it, however uncertain
    /// the rest of the row is.
    async fn values(
        &self,
        plan: &mut Plan,
        store: &mut Store<'_>,
        numbers: &mut Numbers,
    ) -> Result<Vec<Filled>> {
        let answer = self.answer(api::Choice::Create, &[]);
        let mut out = api::ReviewRow::default();
        let mut eval = self.eval(store, &answer, numbers);
        match plan
            .line(&mut eval, self.scope, self.group, &mut out, false)
            .await
        {
            Ok(()) => Ok(self.known(&out)),
            Err(error) => doubtful(error).map(|_| Vec::new()),
        }
    }

    /// Nothing is open but records that somebody entered without a link.
    async fn only_open(&self, eval: &mut Eval<'_, '_>, out: &api::ReviewRow) -> Result<bool> {
        let main = &self.group.main;
        let shown = out.targets.iter().find(|target| target.key == *main);
        let Some(shown) = shown.filter(|shown| shown.needs_choice && !shown.candidates.is_empty())
        else {
            return Ok(false);
        };
        let can_create = |target: &api::Target| target.key == *main && target.can_create;
        if self.group.link_back.is_none() || !self.group.targets.iter().any(can_create) {
            return Ok(false);
        }
        let open = eval.fitting(self.group, false).await?;
        Ok(shown
            .candidates
            .iter()
            .all(|candidate| open.contains(&candidate.row)))
    }

    /// Whether a record without a link could be the one this row would create.
    /// The number of the document decides. Without one nothing the document says
    /// about amounts and dates may contradict. Goods have no number of their own,
    /// so the count decides. A record that hangs on one of this document already
    /// is about the same document, however somebody rounded or counted there. Only
    /// what names it, such as another rate or another link, tells it apart.
    fn could_be(&self, main: &api::Target, new: &Values, record: &Record) -> bool {
        let differ = |column: i64| differs(record.cells.get(&column), new.get(&column));
        let pairs = || {
            let filled = main.pairs.iter();
            filled.filter_map(|pair| Some((pair.column.as_ref()?.id, pair.value.as_ref()?, pair)))
        };
        // Of the same document for certain, so its size says nothing any more.
        let mut together = pairs().any(|(column, value, _)| self.is_parent(value, record.cells.get(&column)));
        let numbered = pairs().find(|(_, value, _)| {
            nested(vec![*value]).iter().any(|value| {
                matches!(&value.kind, Some(Kind::Source(column)) if Some(column.id) == self.number)
            })
        });
        if let Some((column, ..)) = numbered
            && let Some(known) = record.cells.get(&column).filter(|known| !known.is_empty())
        {
            let other = contradicts(Some(known), new.get(&column).unwrap_or(&Cell::Empty));
            if other || self.group.each.is_none() {
                return !other;
            }
            together = true;
        }
        let counted = pairs().filter(|(_, value, _)| {
            origin(value, self.measures)
                .is_some_and(|(source, _)| self.measures.get(&source) == Some(&Measure::Quantity))
        });
        let counted = counted.map(|(column, ..)| column).collect::<Vec<_>>();
        if self.group.each.is_some() && !counted.is_empty() && !together {
            return !counted.into_iter().any(differ);
        }
        let mut told = pairs().filter(|(column, value, pair)| {
            let compared = match new.get(column) {
                Some(Cell::Temporal(_)) => self.group.each.is_none() && !together,
                Some(Cell::Link { .. }) => together,
                cell => number(cell).is_some() && !(together && self.is_size(value, cell)),
            };
            compared && told(pair)
        });
        !told.any(|(column, ..)| differ(column))
    }

    /// This link of the record leads to one that is linked to the document.
    fn is_parent(&self, value: &api::Value, known: Option<&Cell>) -> bool {
        let Some(known) = known.and_then(Cell::link_id) else {
            return false;
        };
        nested(vec![value]).iter().any(|value| {
            matches!(&value.kind, Some(Kind::Row(key)) if self.parents.contains(key.as_str())
                && self.earlier.get(key).and_then(Cell::link_id) == Some(known))
        })
    }

    /// An amount or a count, or something calculated from one. A rate is none.
    fn is_size(&self, value: &api::Value, cell: Option<&Cell>) -> bool {
        matches!(cell, Some(Cell::Money(_)))
            || nested(vec![value]).iter().any(|value| {
                matches!(&value.kind, Some(Kind::Source(column)) if self.measures.contains_key(&column.id))
            })
    }

    /// This value repeats a size of the document, or is calculated from one. An
    /// amount divided by the count is the price of one piece.
    fn repeats_size(&self, value: &api::Value, cell: &Cell) -> bool {
        let counts = |value: &api::Value| {
            origin(value, self.measures)
                .is_some_and(|(source, _)| self.measures.get(&source) == Some(&Measure::Quantity))
        };
        if let Some(Kind::Divide(op)) = &value.kind
            && op.right.as_deref().is_some_and(counts)
        {
            return false;
        }
        let summed = |value: &&api::Value| match &value.kind {
            Some(Kind::Reduced(_) | Kind::Share(_)) => true,
            Some(Kind::Child(child)) => {
                let column = child.column.as_ref();
                column.is_some_and(|column| self.measures.contains_key(&column.id))
            }
            _ => false,
        };
        self.is_size(value, Some(cell)) || nested(vec![value]).iter().any(summed)
    }

    /// The goods are new, but only for this supplier: the catalogue has a row
    /// with the same name. Or a record without a link could be the same one, also
    /// a delivery on a card that names no supplier.
    async fn already_there(
        &self,
        plan: &Plan,
        eval: &mut Eval<'_, '_>,
        out: &api::ReviewRow,
        create: &[String],
    ) -> Result<Option<(String, Option<Same>)>> {
        let new = self
            .group
            .targets
            .iter()
            .filter(|target| create.contains(&target.key));
        for target in new {
            let id = eval.rows.get(&target.key).and_then(Cell::link_id);
            let Some(edit) = id
                .filter(|id| *id < 0)
                .and_then(|id| plan.edits.get((-1 - id) as usize))
            else {
                continue;
            };
            let columns = target
                .pairs
                .iter()
                .filter(|pair| told(pair))
                .filter_map(|pair| Some(pair.column.as_ref()?.id))
                .collect::<BTreeSet<_>>();
            let same = edit
                .values
                .iter()
                .filter(|(column, value)| columns.contains(*column) && !value.is_empty())
                .map(|(column, value)| (*column, value.clone()))
                .collect();
            if !usable(&same) {
                continue;
            }
            let table = need(&target.table)?.id;
            if let Some(row) = eval.store.rows(table, Filter::equal(&same)).await?.first() {
                let name = eval.store.label(table, row.id).await?;
                return Ok(Some((named("server-checklist-known", &name), None)));
            }
        }
        if self.group.link_back.is_none() || out.choice() != api::Choice::Create {
            return Ok(None);
        }
        let main = self
            .group
            .targets
            .iter()
            .find(|target| target.key == self.group.main);
        let shown = out
            .targets
            .iter()
            .find(|target| target.key == self.group.main);
        let (Some(main), Some(shown)) = (main, shown) else {
            return Ok(None);
        };
        let ids = eval.fitting(self.group, true).await?;
        if ids.is_empty() {
            return Ok(None);
        }
        let table = need(&main.table)?.id;
        let filter = Filter {
            ids,
            ..Filter::default()
        };
        let new = written(shown)?;
        let rows = eval.store.rows(table, filter).await?;
        let Some(row) = rows.iter().find(|row| self.could_be(main, &new, row)) else {
            return Ok(None);
        };
        let ids = BTreeSet::from([row.id]);
        let mut names = eval.store.names(table, &ids, MAX_DEPTH).await?;
        let table = need(&main.table)?.name.clone();
        let same = Same {
            record: row.id,
            name: names.remove(&row.id).unwrap_or_default(),
        };
        let doubt = match same.name.is_empty() {
            false => crate::i18n::text_args(
                "server-checklist-same",
                &[("name", same.name.clone()), ("table", table)],
            ),
            true => crate::i18n::text_args("server-checklist-same-nameless", &[("table", table)]),
        };
        Ok(Some((doubt, Some(same))))
    }

    /// Only what the connection reads for certain. A suggested number is not,
    /// and neither is a row that does not exist yet or an account nobody confirmed.
    fn known(&self, out: &api::ReviewRow) -> Vec<Filled> {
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
            return Vec::new();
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
            if value.is_empty() || numbered(column.id) || self.account(&value).is_some() {
                return None;
            }
            let mut pairs = main.pairs.iter();
            let pair = pairs.find(|pair| pair.column.as_ref().is_some_and(|own| own.id == column.id));
            let told = pair.and_then(|pair| pair.value.as_ref());
            Some(Filled {
                column: column.id,
                display: cell.after_display.clone(),
                name: column.name.clone(),
                size: told.is_some_and(|told| self.repeats_size(told, &value)),
                value,
            })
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
    fn problem(&self, out: &api::ReviewRow, eval: &Eval<'_, '_>) -> Option<String> {
        if let Some(open) = out.targets.iter().find(|target| target.needs_choice) {
            let target = self
                .group
                .targets
                .iter()
                .find(|target| target.key == open.key);
            return Some(named("server-checklist-choose", target.map_or("", label)));
        }
        let missing = |question: &&api::Question| question.missing;
        let name = |question: &api::Question| match question.label.as_str() {
            "" => question.key.clone(),
            label => label.to_owned(),
        };
        let mut open = eval.questions.iter().filter(missing);
        if let Some(question) = open.find(|question| eval.person_only.contains(&question.key)) {
            return Some(named("server-checklist-pieces", &name(question)));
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
        let question = eval.questions.iter().find(missing);
        let name = cell
            .map(|column| column.name.clone())
            .or(question.map(name))?;
        Some(named("server-checklist-missing", &name))
    }

    /// A found row has to fit everything the document says about it, not only
    /// one of its numbers. A name never links anything by itself. But somebody of
    /// that name who is there already is only new for certain when they have
    /// another number of the same kind. Without any number even an unknown name
    /// is new only as far as anybody knows, and a person has to read that.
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
            let mut numbers = Values::new();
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
                    let told = test.pairs.iter().filter(|pair| told(pair));
                    for column in told.filter_map(|pair| pair.column.as_ref()) {
                        let number = values.get(&column.id).cloned().unwrap_or(Cell::Empty);
                        numbers.insert(column.id, number);
                    }
                    let any = Filter {
                        include_retired: true,
                        ..Filter::equal(&values)
                    };
                    if !eval.store.rows(table, any).await?.is_empty() {
                        return Ok((Some(named("server-checklist-retired", label(target))), None));
                    }
                }
            }
            // A record of the document itself, such as the bill, is no company.
            let own = self.group.link_back.is_some() && target.key == self.group.main;
            if found.is_none() && !own {
                let new = written(shown)?;
                for (name, row) in eval.store.namesakes(table, &new, MAX_DEPTH).await? {
                    let other = numbers
                        .iter()
                        .any(|(id, number)| contradicts(row.cells.get(id), number));
                    if !other {
                        let key = match self.group.each {
                            None => "server-checklist-namesake",
                            Some(_) => "server-checklist-known",
                        };
                        return Ok((Some(named(key, &name)), None));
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

/// Two sentences, each on a line of its own.
fn join(first: Option<String>, second: Option<String>) -> Option<String> {
    match (first, second) {
        (Some(first), Some(second)) => Some(format!("{first}\n{second}")),
        (first, second) => first.or(second),
    }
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
    let mut parents = BTreeSet::<&str>::new();
    // Why a helping group supplies nothing. No item of its own can say it.
    let mut failed = BTreeMap::<&str, String>::new();
    let mut helpers = Vec::new();
    let mut used = BTreeSet::<&str>::new();
    let mut notice = None;
    for group in &scope.definition.groups {
        if group.each_of.is_some() {
            continue;
        }
        let back = group.link_back.as_ref();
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
                parents: &parents,
                packed: wanted.packed.contains(&row),
                measured: wanted.measured.contains(&row),
                measures: wanted.measures,
                units: wanted.units,
                number: wanted.number,
                unconfirmed: wanted.unconfirmed,
            };
            if wanted.forms && back.is_none() {
                let answer = api::Answer::default();
                let mut eval = look.eval(store, &answer, &mut numbers);
                match eval.select(scope, group, api::Choice::Unspecified, None, &[], &[]).await {
                    Ok(_) => earlier = eval.rows,
                    Err(error) => { doubtful(error)?; }
                }
                continue;
            }
            if state == api::RowState::Linked && group.each.is_none() {
                let linked = match doc.linked_main(store, group).await? {
                    Some(main) => look.linked(store, &mut numbers, main).await?,
                    None => None,
                };
                if let Some(rows) = linked {
                    earlier = rows;
                    parents.insert(&group.main);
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
                    if !needed.is_empty() {
                        tried.notice = join(notice.take(), tried.notice);
                    }
                    used.extend(&needed);
                }
                if group.each.is_none() {
                    earlier = tried.rows;
                }
            }
            if let Some(back) = back {
                verdicts.push(Verdict {
                    row,
                    back: back.id,
                    doubt: tried.doubt,
                    same: tried.same,
                    notice: tried.notice,
                    values: tried.values,
                });
            }
        }
    }
    let remembered = plan.changed_memories();
    for edit in remembered.into_iter().filter(|_| !wanted.forget) {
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

//! What the records linked to a source row hold of its count and amounts. Only
//! a connection says which column of a table repeats a number of the source.
//! Without one nothing is claimed.

use super::super::row_path;
use super::checklist::Person;
use super::data::{Record, Store};
use super::evaluate::Eval;
use super::plan::certain::{doubtful, suggested};
use super::sources::Document;
use super::*;
use crate::column_types::money::{self, IsoMoney};
use crate::error::database;
use api::value::Kind;
use common::money::MoneyRounding;
use rust_decimal::Decimal;
use sqlx::{PgConnection, types::Json};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// A number of a source row that a column of another table can repeat.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Measure {
    Quantity,
    Amount,
    Tax,
}

/// A source row and the records that link it.
pub(crate) struct LinkedRow {
    pub row: (i64, i64),
    /// The link column, its table and the record.
    pub links: Vec<(i64, i64, i64)>,
}

/// A count in the unit of the source, or an amount. Neither has a sign.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Number {
    Count(Decimal),
    Money(IsoMoney),
}

/// One number of a source row beside what its records hold together.
#[derive(Debug)]
pub(crate) struct Held {
    pub measure: Measure,
    pub on_source: Number,
    /// What the records hold instead, one for each currency. Empty when it is
    /// the same.
    pub different: Vec<Number>,
    /// By table and record.
    pub records: BTreeMap<(i64, i64), Number>,
}

/// The source column a value repeats, and what it is multiplied with, such as
/// the pieces in a package. A price or a part of a discount repeats nothing.
pub(super) fn origin<'a>(
    value: &'a api::Value,
    measures: &BTreeMap<i64, Measure>,
) -> Option<(i64, Vec<&'a api::Value>)> {
    if !value.only_when.is_empty() {
        return None;
    }
    match value.kind.as_ref()? {
        Kind::Source(column) => measures
            .contains_key(&column.id)
            .then(|| (column.id, vec![])),
        Kind::Ask(ask) => origin(ask.initial.as_deref()?, measures),
        Kind::Multiply(op) => {
            let (left, right) = (op.left.as_deref()?, op.right.as_deref()?);
            let ((source, mut factors), factor) =
                match (origin(left, measures), origin(right, measures)) {
                    (Some(found), None) => (found, right),
                    (None, Some(found)) => (found, left),
                    _ => return None,
                };
            if !matches!(factor.kind, Some(Kind::Fixed(_) | Kind::Ask(_))) {
                return None;
            }
            factors.push(factor);
            Some((source, factors))
        }
        _ => None,
    }
}

/// Where a connection writes one number of the source row.
struct Repeat<'a> {
    column: i64,
    measure: Measure,
    source: i64,
    factors: Vec<&'a api::Value>,
}

fn repeats<'a>(group: &'a api::Group, measures: &BTreeMap<i64, Measure>) -> Vec<Repeat<'a>> {
    let main = group
        .targets
        .iter()
        .filter(|target| target.key == group.main);
    main.flat_map(|target| &target.pairs)
        .filter_map(|pair| {
            let (source, factors) = origin(pair.value.as_ref()?, measures)?;
            Some(Repeat {
                column: pair.column.as_ref()?.id,
                measure: *measures.get(&source)?,
                source,
                factors,
            })
        })
        .collect()
}

/// A count, or an amount that also names its currency. An empty column holds
/// nothing.
pub(super) fn number(cell: Option<&Cell>) -> Option<(Decimal, Option<IsoMoney>)> {
    match cell? {
        Cell::Empty => Some((Decimal::ZERO, None)),
        Cell::Integer(value) => Some((Decimal::from(*value), None)),
        Cell::Decimal(value) => Some((*value, None)),
        Cell::Money(value) => Some((*value.amount(), Some(*value))),
        _ => None,
    }
}

fn size(value: Decimal, like: Option<IsoMoney>) -> Number {
    match like {
        Some(like) => Number::Money(rounded(value.abs(), like)),
        None => Number::Count(value.abs().round_dp(4).normalize()),
    }
}

fn currency(money: Option<IsoMoney>) -> Option<&'static str> {
    money.map(|money| money.currency().iso_alpha_code)
}

fn rounded(value: Decimal, like: IsoMoney) -> IsoMoney {
    money::round_money(
        IsoMoney::from_decimal(value, like.currency()),
        MoneyRounding::HalfUp,
    )
}

/// A credit note turns the sign round, so only the size counts.
fn same(left: Decimal, right: Decimal, like: Option<IsoMoney>) -> bool {
    let (left, right) = (left.abs(), right.abs());
    match like {
        Some(like) => rounded(left, like).amount() == rounded(right, like).amount(),
        None => left.round_dp(9) == right.round_dp(9),
    }
}

/// The rows of the source as one connection reads them, and what its first
/// groups find for certain, such as the supplier.
struct Read {
    doc: Document,
    rows: HashMap<String, Cell>,
}

struct Reader<'a> {
    store: Store<'a>,
    root: Record,
    /// By connection. None: this person can not read what it needs.
    read: HashMap<usize, Option<Read>>,
}

impl Reader<'_> {
    async fn open(&mut self, definition: &api::Connection) -> Result<Read> {
        let groups = || {
            definition
                .groups
                .iter()
                .filter(|group| group.each_of.is_none())
        };
        let mut doc = Document::default();
        for group in groups() {
            doc.load_path(&mut self.store, &self.root, row_path(group), false, None)
                .await?;
        }
        let mut rows = HashMap::new();
        let (answer, mut numbers) = (api::Answer::default(), HashMap::new());
        for group in groups().filter(|group| group.each.is_none()) {
            let path = doc.source_path(&self.root, group);
            let mut eval = Eval {
                store: &mut self.store,
                path: &path,
                source: &self.root,
                parts: vec![],
                answer: &answer,
                rows: std::mem::take(&mut rows),
                defaults: HashMap::new(),
                questions: vec![],
                missing_result: false,
                allow_fixed: true,
                person_only: BTreeSet::new(),
                numbers: &mut numbers,
            };
            for target in group
                .targets
                .iter()
                .filter(|target| !target.find.is_empty())
            {
                let found = eval
                    .find(need(&target.table)?.id, &target.find, None, &[])
                    .await?;
                if let Some(row) = found.agreed() {
                    let row = link(row.id);
                    eval.rows.insert(target.key.clone(), row);
                }
            }
            rows = eval.rows;
        }
        Ok(Read { doc, rows })
    }

    /// What one of the source is in the table, such as 12 pieces for a box. A
    /// remembered number of pieces comes before the one the connection suggests.
    /// None: nobody can know it, because the supplier it is remembered for is
    /// not found, or because no person told what is in the package.
    async fn factor(
        &mut self,
        (index, definition): (usize, &api::Connection),
        group: &api::Group,
        repeat: &Repeat<'_>,
        row: (i64, i64),
        packed: bool,
    ) -> Result<Option<Decimal>> {
        if repeat.factors.is_empty() {
            return Ok(Some(Decimal::ONE));
        }
        if !self.read.contains_key(&index) {
            let read = match self.open(definition).await {
                Ok(read) => Some(read),
                Err(error) => doubtful(error).map(|_| None)?,
            };
            self.read.insert(index, read);
        }
        let Some(Some(read)) = self.read.get(&index) else {
            return Ok(None);
        };
        let path = read.doc.source_path(&self.root, group);
        let Some(source) = path
            .rows
            .iter()
            .find(|source| (source.table, source.id) == row)
        else {
            return Ok(None);
        };
        let (answer, mut numbers) = (api::Answer::default(), HashMap::new());
        let mut eval = Eval {
            store: &mut self.store,
            path: &path,
            source,
            parts: vec![],
            answer: &answer,
            rows: read.rows.clone(),
            defaults: HashMap::new(),
            questions: vec![],
            missing_result: false,
            allow_fixed: true,
            person_only: match packed {
                true => suggested(group),
                false => BTreeSet::new(),
            },
            numbers: &mut numbers,
        };
        for remember in group
            .targets
            .iter()
            .filter_map(|target| target.remember.as_ref())
        {
            let memory = eval.remember(remember).await?;
            if !remember.inputs.is_empty() && memory.keys.values().any(Cell::is_empty) {
                return Ok(None);
            }
        }
        let mut factor = Decimal::ONE;
        for value in &repeat.factors {
            let value = eval.value(value, None).await?;
            let Some((value, None)) = number(Some(&value)).filter(|(value, _)| !value.is_zero())
            else {
                return Ok(None);
            };
            let Some(next) = factor.checked_mul(value) else {
                return Ok(None);
            };
            factor = next;
        }
        Ok(Some(factor))
    }

    /// None: not all records of this row can be compared, so nothing is said.
    async fn compare(
        &mut self,
        measure: Measure,
        row: &LinkedRow,
        packed: bool,
        fillings: &[(usize, &api::Connection, &api::Group, Vec<Repeat<'_>>)],
    ) -> Result<Option<Held>> {
        let Some(source) = self.store.get_by_id(row.row.0, row.row.1, true).await? else {
            return Ok(None);
        };
        let mut told: Option<(Decimal, Option<IsoMoney>)> = None;
        let mut totals = Vec::<(Decimal, Option<IsoMoney>)>::new();
        let mut records = BTreeMap::new();
        for ((_, table, id), (index, definition, group, repeats)) in row.links.iter().zip(fillings)
        {
            let Some(repeat) = repeats.iter().find(|repeat| repeat.measure == measure) else {
                return Ok(None);
            };
            let Some(value) = source
                .cells
                .get(&repeat.source)
                .filter(|cell| !cell.is_empty())
            else {
                return Ok(None);
            };
            let Some((expected, like)) = number(Some(value)) else {
                return Ok(None);
            };
            if like.is_some() != (measure != Measure::Quantity) {
                return Ok(None);
            }
            // Two columns of the document can be meant, such as the total and what is left to pay.
            if told.is_some_and(|(known, other)| {
                known != expected || currency(other) != currency(like)
            }) {
                return Ok(None);
            }
            told = Some((expected, like));
            let Some(record) = self.store.get_by_id(*table, *id, true).await? else {
                return Ok(None);
            };
            let Some((value, money)) = number(record.cells.get(&repeat.column)) else {
                return Ok(None);
            };
            let unit = match (like, money) {
                (Some(_), Some(money)) => Some(money),
                // An empty column holds nothing, in any currency.
                (like, None) if like.is_none() || value.is_zero() => like,
                _ => return Ok(None),
            };
            let Some(factor) = self
                .factor((*index, *definition), group, repeat, row.row, packed)
                .await?
            else {
                return Ok(None);
            };
            let place = totals
                .iter()
                .position(|(_, known)| currency(*known) == currency(unit));
            let total = place.map_or(Decimal::ZERO, |place| totals[place].0);
            let value = value.checked_div(factor);
            let Some((value, next)) =
                value.and_then(|value| Some((value, total.checked_add(value)?)))
            else {
                return Ok(None);
            };
            match place {
                Some(place) => totals[place].0 = next,
                None => totals.push((next, unit)),
            }
            records.insert((*table, *id), size(value, unit));
        }
        let Some((expected, like)) = told else {
            return Ok(None);
        };
        // An empty column says nothing beside an amount in another currency.
        if totals.iter().any(|(total, _)| !total.is_zero()) {
            totals.retain(|(total, _)| !total.is_zero());
        }
        let different = totals.into_iter().filter(|(total, unit)| {
            // Two currencies are never the same amount, whatever the numbers say.
            currency(*unit) != currency(like) || !same(expected, *total, like)
        });
        Ok(Some(Held {
            measure,
            on_source: size(expected, like),
            different: different.map(|(total, unit)| size(total, unit)).collect(),
            records,
        }))
    }
}

/// For each row whose records can all be compared, what they hold together.
/// `measures` says which columns of the source hold which number, and `packed`
/// which rows are not counted in single pieces.
pub(crate) async fn held(
    db: &mut PgConnection,
    person: &Person<'_>,
    source: (i64, i64),
    measures: &BTreeMap<i64, Measure>,
    packed: &BTreeSet<(i64, i64)>,
    rows: &[LinkedRow],
) -> Result<BTreeMap<(i64, i64), Vec<Held>>> {
    let mut found = BTreeMap::new();
    if rows.is_empty() {
        return Ok(found);
    }
    // Every year, because a record of another year is compared by its own one.
    let definitions: Vec<Json<api::Connection>> = sqlx::query_scalar(
        r#"SELECT definition FROM table_connections
           WHERE source_id = $1 AND NOT definition @> '{"follow":true}' ORDER BY id"#,
    )
    .bind(source.0)
    .fetch_all(&mut *db)
    .await
    .map_err(database)?;
    let mut groups = BTreeMap::new();
    for (index, Json(definition)) in definitions.iter().enumerate() {
        for group in &definition.groups {
            if let Some(back) = &group.link_back {
                groups.entry(back.id).or_insert((index, definition, group));
            }
        }
    }
    let mut store = person.store(db)?;
    store.set_cache_reads(true);
    let root = match store.get_by_id(source.0, source.1, true).await {
        Ok(root) => root,
        Err(error) => doubtful(error).map(|_| None)?,
    };
    let Some(root) = root else {
        return Ok(found);
    };
    let mut reader = Reader {
        store,
        root,
        read: HashMap::new(),
    };
    for row in rows {
        if row.links.is_empty() || row.links.iter().any(|link| !groups.contains_key(&link.0)) {
            continue;
        }
        // A delivery and a withdrawal do not add up.
        let mut ordinary = Vec::new();
        for &link in &row.links {
            if !groups[&link.0].1.form_only {
                ordinary.push(link);
            }
        }
        let selected = LinkedRow { row: row.row, links: ordinary };
        let row = if !selected.links.is_empty() {
            &selected
        } else if row.links.iter().all(|link| link.0 == row.links[0].0) {
            row
        } else {
            continue;
        };
        let mut fillings = Vec::new();
        for (column, _, _) in &row.links {
            let (index, definition, group) = groups[column];
            fillings.push((index, definition, group, repeats(group, measures)));
        }
        for measure in [Measure::Quantity, Measure::Amount, Measure::Tax] {
            let packed = packed.contains(&row.row);
            match reader.compare(measure, row, packed, &fillings).await {
                Ok(Some(held)) => found.entry(row.row).or_insert_with(Vec::new).push(held),
                Ok(None) => {}
                Err(error) => {
                    doubtful(error)?;
                }
            }
        }
    }
    Ok(found)
}

#[test]
fn only_a_count_and_its_pieces_repeat_a_count() {
    let read = |id| api::Value {
        kind: Some(Kind::Source(api::Column {
            id,
            ..Default::default()
        })),
        ..Default::default()
    };
    let times = |left: api::Value, right: api::Value| api::Value {
        kind: Some(Kind::Multiply(Box::new(api::Operands {
            left: Some(Box::new(left)),
            right: Some(Box::new(right)),
        }))),
        ..Default::default()
    };
    let pieces = api::Value {
        kind: Some(Kind::Ask(Box::new(api::Ask {
            key: "pieces".into(),
            ..Default::default()
        }))),
        ..Default::default()
    };
    let measures = BTreeMap::from([(5, Measure::Quantity)]);
    let found =
        |value: &api::Value| origin(value, &measures).map(|(id, factors)| (id, factors.len()));
    assert_eq!(found(&read(5)), Some((5, 0)));
    assert_eq!(found(&times(read(5), pieces.clone())), Some((5, 1)));
    assert_eq!(found(&times(pieces.clone(), read(5))), Some((5, 1)));
    // The price of the line is no count, and neither is another column.
    assert_eq!(found(&times(read(5), read(6))), None);
    assert_eq!(found(&read(6)), None);
    assert_eq!(found(&pieces), None);
}

#[test]
fn numbers_are_compared_without_the_sign_and_by_the_currency() {
    use rust_decimal_macros::dec;
    let euro = money::zero("EUR").ok();
    assert!(same(dec!(-10), dec!(10.0), None) && !same(dec!(10), dec!(9), None));
    assert!(same(dec!(24.601), dec!(-24.60), euro) && !same(dec!(24.61), dec!(24.60), euro));
    assert!(matches!(size(dec!(-10.00), None), Number::Count(count) if count == dec!(10)));
    let Number::Money(amount) = size(dec!(-24.6), euro) else {
        panic!()
    };
    assert_eq!(common::iso_money::money_text(&amount), "24.60");
}

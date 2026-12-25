use super::*;
use common::iso_money::IsoMoney;
use jiff::ToSpan;
use std::collections::{BTreeMap, HashMap};

#[derive(Default, Clone, PartialEq)]
pub(crate) struct Planned {
    pub table: Option<Table>,
    pub cells: BTreeMap<i64, Cell>,
    pub inputs: BTreeMap<String, Cell>,
}
#[derive(Default)]
pub(crate) struct Plan {
    pub rows: Vec<Planned>,
    pub match_columns: BTreeMap<i64, Vec<i64>>,
    pub questions: Vec<Question>,
}
impl Plan {
    // Negative links are local to the plan and never reach storage or a CellValue.
    pub fn push(&mut self, row: Planned, distinct: bool) -> Cell {
        if distinct && let Some(i) = self.rows.iter().position(|x| *x == row) {
            return link(-1 - i as i64);
        }
        self.rows.push(row);
        link(-(self.rows.len() as i64))
    }
}
fn number(x: Cell) -> Cell {
    match x {
        Cell::Integer(n) => Cell::Decimal(n.into()),
        v => v,
    }
}
fn add(a: Cell, b: Cell) -> Result<Cell> {
    Ok(match (number(a), number(b)) {
        (Cell::Empty, x) | (x, Cell::Empty) => x,
        (Cell::Decimal(x), Cell::Decimal(y)) => {
            Cell::Decimal(x.checked_add(y).ok_or_else(invalid)?)
        }
        (Cell::Money(x), Cell::Money(y)) if x.currency() == y.currency() => {
            Cell::Money(IsoMoney::from_decimal(
                x.amount().checked_add(*y.amount()).ok_or_else(invalid)?,
                x.currency(),
            ))
        }
        _ => return Err(invalid()),
    })
}
struct Eval<'a> {
    catalog: &'a Catalog,
    data: &'a Data,
    root: &'a Record,
    row: &'a Record,
    counter: i64,
    answers: &'a Answers,
    prior: Vec<HashMap<(i64, i64), Cell>>,
    questions: Vec<Question>,
}
impl<'a> Eval<'a> {
    fn follow(&self, start: &'a Record, path: &Option<Path>) -> Result<Vec<&'a Record>> {
        let mut rows = vec![start];
        for col in path.iter().flat_map(|p| &p.links) {
            let source = need(&col.table)?.id;
            let target = *self.catalog.links.get(&col.id).ok_or_else(invalid)?;
            let mut next = Vec::new();
            for r in rows {
                if r.table == source {
                    if let Some(id) = r.read(col)?.link_id() {
                        next.push(self.data.row(target, id)?);
                    }
                } else if r.table == target {
                    for child in self.data.rows(source)? {
                        if child.read(col)?.link_id() == Some(r.id) {
                            next.push(child)
                        }
                    }
                } else {
                    return Err(invalid());
                }
            }
            rows = next;
        }
        Ok(rows)
    }
    fn matches<'b>(
        &mut self,
        rows: &[&'b Record],
        tests: &[Test],
    ) -> Result<(
        Vec<&'b Record>,
        HashMap<String, common::proto::kompress::common::CellValue>,
    )> {
        let mut out = rows.to_vec();
        let mut conditions = HashMap::new();
        for t in tests {
            let col = need(&t.column)?;
            let v = self.eval(need(&t.equals)?)?;
            conditions.insert(col.name.clone(), v.to_proto());
            let mut keep = vec![];
            for r in out {
                if !v.is_empty() && number(v.clone()).same_value(&number(r.read(col)?)) {
                    keep.push(r)
                }
            }
            out = keep;
        }
        Ok((out, conditions))
    }
    fn ask(&mut self, q: Question) -> Cell {
        if !self.questions.iter().any(|x| x.key == q.key) {
            self.questions.push(q)
        }
        Cell::Empty
    }
    fn eval(&mut self, v: &Value) -> Result<Cell> {
        use value::Kind::*;
        Ok(match need(&v.kind)? {
            Fixed(x) => Cell::from_request(x.clone(), "")?,
            Read(r) => {
                let rows = self.follow(if r.record { self.root } else { self.row }, &r.path)?;
                match rows.as_slice() {
                    [] => Cell::Empty,
                    [one] => match &r.column {
                        Some(c) => one.read(c)?,
                        None => link(one.id),
                    },
                    _ => return Err(invalid()),
                }
            }
            Counter(_) => Cell::Integer(self.counter),
            Ask(k) => match self.answers.values.get(k) {
                Some(v) => Cell::from_request(v.clone(), k)?,
                None => self.ask(Question {
                    input: k.clone(),
                    key: k.clone(),
                    ..Default::default()
                }),
            },
            Join(j) => {
                let mut text = String::new();
                for part in &j.parts {
                    text.push_str(&self.eval(part)?.to_string())
                }
                Cell::Text(text)
            }
            Offset(o) => match self.eval(need(&o.date)?)? {
                Cell::Temporal(s) => Cell::Temporal(
                    s.parse::<jiff::civil::Date>()
                        .and_then(|d| d.checked_add(i64::from(o.days).days()))
                        .map_err(|_| invalid())?
                        .to_string(),
                ),
                Cell::Empty => Cell::Empty,
                _ => return Err(invalid()),
            },
            Negative(v) => match self.eval(v)? {
                Cell::Integer(i) => Cell::Integer(i.checked_neg().ok_or_else(invalid)?),
                Cell::Decimal(x) => Cell::Decimal(-x),
                Cell::Money(x) => Cell::Money(IsoMoney::from_decimal(-*x.amount(), x.currency())),
                Cell::Empty => Cell::Empty,
                _ => return Err(invalid()),
            },
            EarlierStep(i) => {
                let prior = self.prior.get(*i as usize).ok_or_else(invalid)?;
                prior
                    .get(&(self.row.table, self.row.id))
                    .or_else(|| prior.get(&(self.root.table, self.root.id)))
                    .cloned()
                    .ok_or_else(invalid)?
            }
            Find(f) => {
                let table = need(&f.table)?;
                let rows = self.data.rows(table.id)?.iter().collect::<Vec<_>>();
                let (found, conditions) = self.matches(&rows, &f.conditions)?;
                let key = format!(
                    "{}:{}",
                    table.id,
                    serde_json::to_string(&conditions.iter().collect::<BTreeMap<_, _>>())
                        .map_err(crate::error::internal)?
                );
                let selected = match found.as_slice() {
                    [one] => Some(*one),
                    _ => found
                        .iter()
                        .copied()
                        .find(|r| Some(&r.id) == self.answers.choices.get(&key)),
                };
                match selected {
                    Some(r) => match &f.result {
                        Some(c) => r.read(c)?,
                        None => link(r.id),
                    },
                    None => self.ask(Question {
                        key,
                        table: Some(table.clone()),
                        conditions,
                        candidates: found.iter().map(|r| r.id).collect(),
                        ..Default::default()
                    }),
                }
            }
            Sum(s) => {
                let rows = self.follow(self.row, &s.path)?;
                let (found, _) = self.matches(&rows, &s.conditions)?;
                let mut total = Cell::Empty;
                for row in found {
                    total = add(total, row.read(need(&s.column)?)?)?;
                }
                total
            }
        })
    }
}
impl Catalog {
    pub fn evaluate(&self, data: &Data, m: &Mapping, id: i64, answers: &Answers) -> Result<Plan> {
        let root = data.row(need(&m.source)?.id, id)?;
        let mut ctx = Eval {
            catalog: self,
            data,
            root,
            row: root,
            counter: 0,
            answers,
            prior: vec![],
            questions: vec![],
        };
        let mut plan = Plan::default();
        for step in &m.steps {
            let mut links = HashMap::new();
            for (i, row) in ctx.follow(root, &step.each)?.into_iter().enumerate() {
                ctx.row = row;
                ctx.counter = i as i64 + 1;
                let mut out = Planned {
                    table: step.target.clone(),
                    ..Default::default()
                };
                for a in &step.assignments {
                    let mut value = ctx.eval(need(&a.value)?)?;
                    let old = if let Some(c) = &a.column {
                        use crate::column_types::storage::Storage;
                        match Storage::of(&self.field(c)?.field_type) {
                            Some(Storage::Text)
                                if !value.is_empty() && !matches!(value, Cell::Text(_)) =>
                            {
                                value = Cell::Text(value.to_string())
                            }
                            Some(Storage::Decimal) => value = number(value),
                            _ => {}
                        }
                        out.cells.insert(c.id, value)
                    } else {
                        out.inputs.insert(a.input.clone(), value)
                    };
                    if old.is_some() {
                        return Err(invalid());
                    }
                }
                links.insert((row.table, row.id), plan.push(out, step.distinct));
            }
            ctx.prior.push(links);
        }
        plan.questions = ctx.questions;
        Ok(plan)
    }
}

#[test]
fn shared_rows_and_currency_safe_totals() {
    let mut plan = Plan::default();
    let row = Planned {
        table: Some(table("parts", false)),
        ..Default::default()
    };
    assert_eq!(plan.push(row.clone(), true), plan.push(row.clone(), true));
    assert_ne!(plan.push(row.clone(), false), plan.push(row, false));
    let amount =
        |currency| Cell::Money(common::iso_money::money_from_strings(currency, "1.25").unwrap());
    assert!(add(amount("EUR"), amount("USD")).is_err());
    assert_eq!(
        add(amount("EUR"), amount("EUR")).unwrap().to_string(),
        "2.50"
    );
}

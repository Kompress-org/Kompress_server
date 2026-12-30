use super::data::{Filter, Record, Store};
use super::sources::SourcePath;
use super::*;
use crate::{
    catalog::shared::{column_mapping::TableColumnMapping, table_source::quote},
    column_types::{
        money::{column_money, read_money_proto_in},
        storage::Storage,
    },
};
use common::{
    field_type::FieldType,
    iso_money::IsoMoney,
    proto::kompress::common::{CellValue, cell_value},
};
use futures::future::BoxFuture;
use rust_decimal::Decimal;
use sqlx::AssertSqlSafe;
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub(super) type Values = BTreeMap<i64, Cell>;

pub(super) struct Eval<'a, 'db> {
    pub store: &'a mut Store<'db>,
    pub path: &'a SourcePath<'a>,
    pub source: &'a Record,
    pub parts: Vec<api::Field>,
    pub answer: &'a api::Answer,
    pub rows: HashMap<String, Cell>,
    pub defaults: HashMap<String, Cell>,
    pub questions: Vec<api::Question>,
    pub missing_result: bool,
    pub allow_fixed: bool,
    /// Questions for which nothing is suggested, because only a person knows it.
    pub person_only: BTreeSet<String>,
    pub numbers: &'a mut HashMap<i64, (u128, usize)>,
}

pub(super) fn usable(values: &Values) -> bool {
    !values.is_empty() && !values.values().any(Cell::is_empty) && resolved_links(values)
}

pub(super) fn resolved_links(values: &Values) -> bool {
    !values.values().any(|v| v.link_id().is_some_and(|id| id < 0))
}

pub(super) fn fit(mut value: Cell, c: &TableColumnMapping) -> Result<Cell> {
    crate::catalog::shared::option_aliases::resolve_program_cell(&c.field_type, &mut value);
    if value.is_empty() {
        return Ok(Cell::Empty);
    }
    Ok(match (Storage::of(&c.field_type), value) {
        (Some(Storage::Money), value) => Cell::Money(column_money(&value, c)?.ok_or_else(invalid)?),
        (Some(Storage::Decimal), Cell::Integer(n)) => Cell::Decimal(n.into()),
        (Some(Storage::BigInt | Storage::Integer), Cell::Decimal(n)) if n.fract().is_zero() => {
            Cell::Integer(i64::try_from(n).map_err(|_| invalid())?)
        }
        (Some(Storage::Text), v @ (Cell::Integer(_) | Cell::Decimal(_))) => {
            Cell::Text(v.to_string())
        }
        (Some(Storage::Text), v @ Cell::Text(_))
        | (Some(Storage::Boolean), v @ Cell::Boolean(_))
        | (Some(Storage::Temporal(_)), v @ Cell::Temporal(_))
        | (Some(Storage::BigInt | Storage::Integer), v @ Cell::Integer(_))
        | (Some(Storage::Decimal), v @ Cell::Decimal(_))
        | (Some(Storage::Link), v @ Cell::Link { .. }) => v,
        _ => return Err(invalid()),
    })
}

pub(super) fn input(value: &CellValue, column: Option<&TableColumnMapping>) -> Result<Cell> {
    if let Some(column) = column
        && let Some(cell_value::Kind::Money(money)) = &value.kind
        && let Some(currency) = &column.currency
    {
        return Ok(Cell::Money(read_money_proto_in(Some(money), currency)?));
    }
    Cell::from_request(
        value.clone(),
        column.map_or("", |c| c.display_name.as_str()),
    )
}

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Multiply,
    Divide,
}

pub(super) fn calculate(operation: Operation, left: Cell, right: Cell) -> Result<Cell> {
    let number = |value| match value {
        Cell::Integer(i) => Cell::Decimal(Decimal::from(i)),
        v => v,
    };
    if left.is_empty() || right.is_empty() {
        return Ok(Cell::Empty);
    }
    let apply = |x: Decimal, y: Decimal| {
        match operation {
            Operation::Multiply => x.checked_mul(y),
            Operation::Divide => x.checked_div(y),
        }
        .ok_or_else(|| {
            crate::i18n::status(Code::InvalidArgument, "server-connect-review-calculation")
        })
    };
    Ok(match (number(left), number(right)) {
        (Cell::Decimal(x), Cell::Decimal(y)) => Cell::Decimal(apply(x, y)?),
        (Cell::Money(x), Cell::Decimal(y)) => {
            Cell::Money(IsoMoney::from_decimal(apply(*x.amount(), y)?, x.currency()))
        }
        (Cell::Decimal(x), Cell::Money(y)) if matches!(operation, Operation::Multiply) => {
            Cell::Money(IsoMoney::from_decimal(apply(x, *y.amount())?, y.currency()))
        }
        _ => return Err(invalid()),
    })
}

#[derive(Default)]
pub(super) struct Matches {
    pub rows: BTreeMap<i64, Record>,
}

impl Matches {
    pub fn agreed(&self) -> Option<&Record> {
        // A second identifier matters only if it finds a different row.
        if self.rows.len() == 1 {
            self.rows.values().next()
        } else {
            None
        }
    }
}

impl Eval<'_, '_> {
    async fn number(
        &mut self,
        table: i64,
        c: &TableColumnMapping,
        supplied: Option<Cell>,
        ask: &api::Ask,
    ) -> Result<Cell> {
        if !self.numbers.contains_key(&c.id) {
            let r = self.store.relation(table).await?;
            let name = quote(&c.physical_name);
            let mut filter = String::new();
            if let Some(via) = &ask.suggest_column {
                let column = r.column(via.id)?;
                filter = format!(" AND {} = $1", quote(&column.physical_name));
            }
            let sql = format!(
                "SELECT {name}::TEXT FROM {} WHERE NOT deleted AND {name}::TEXT ~ '^[0-9]+$'{filter}
                 ORDER BY length(ltrim({name}::TEXT, '0')) DESC, ltrim({name}::TEXT, '0') DESC,
                          length({name}::TEXT) DESC LIMIT 1",
                r.source.read_sql()
            );
            let mut query = sqlx::query_scalar(AssertSqlSafe(sql));
            if ask.suggest_column.is_some() {
                let id = self.rows.get(&ask.suggest_from).and_then(Cell::link_id).filter(|id| *id > 0);
                query = query.bind(id);
            }
            let text: String = query.fetch_optional(&mut *self.store.db)
                .await
                .map_err(crate::error::database)?
                .unwrap_or_else(|| "0".into());
            self.numbers
                .insert(c.id, (text.parse().map_err(|_| invalid())?, text.len()));
        }
        let (last, width) = self.numbers.get_mut(&c.id).ok_or_else(invalid)?;
        if let Some(value) = supplied {
            if let Ok(number) = value.to_string().parse::<u128>()
                && number >= *last
            {
                *last = number;
                *width = value.to_string().len();
            }
            return Ok(value);
        }
        *last = last.checked_add(1).ok_or_else(invalid)?;
        Cell::parse(
            &format!("{:0width$}", *last, width = *width),
            &c.field_type,
            None,
            &c.display_name,
        )
    }

    // Resolve the inputs of overridden calculations before any other column
    // uses the same question. A typed or remembered answer still wins.
    pub async fn confirm_inputs(&mut self, group: &api::Group, choice: api::Choice) -> Result<()> {
        use api::value::Kind;
        self.allow_fixed = false;
        let answer = self.answer;
        for typed in &answer.typed {
            let Some(value) = &typed.value else { continue };
            if input(value, None)?.is_empty() {
                continue;
            }
            let expr = group.targets.iter()
                .find(|t| t.key == typed.target)
                .and_then(|t| t.pairs.iter().find(|p| {
                    p.column.as_ref().is_some_and(|c| c.id == typed.column)
                }))
                .and_then(|p| p.value.as_ref())
                .ok_or_else(invalid)?;
            if matches!(expr.kind, Some(Kind::Ask(_))) {
                continue;
            }
            let mut pending = vec![expr];
            while let Some(value) = pending.pop() {
                if !self.meets(&value.only_when).await? {
                    continue;
                }
                match need(&value.kind)? {
                    Kind::Multiply(op) | Kind::Divide(op) => {
                        pending.extend(op.left.as_deref());
                        pending.extend(op.right.as_deref());
                    }
                    Kind::First(list) => pending.extend(&list.values),
                    Kind::Ask(ask) if ask.initial.as_deref()
                        .is_some_and(|v| matches!(v.kind, Some(Kind::Fixed(_)))) =>
                    {
                        self.ask(ask, None).await?;
                    }
                    _ => {}
                }
            }
        }
        self.allow_fixed = choice == api::Choice::Create;
        Ok(())
    }

    async fn ask(&mut self, ask: &api::Ask, column: Option<&api::Column>) -> Result<Cell> {
        let mapping = if let Some(c) = column {
            Some(
                self.store
                    .relation(need(&c.table)?.id)
                    .await?
                    .column(c.id)?
                    .clone(),
            )
        } else {
            None
        };
        if let Some(q) = self.questions.iter().find(|q| q.key == ask.key) {
            let mut value = input(need(&q.value)?, None)?;
            if let Some(column) = &mapping {
                crate::catalog::shared::option_aliases::resolve_program_cell(&column.field_type, &mut value);
            }
            return Ok(value);
        }
        let mut value = self
            .answer
            .inputs
            .get(&ask.key)
            .map(|v| input(v, mapping.as_ref()))
            .transpose()?
            .or_else(|| {
                self.defaults
                    .get(&ask.key)
                    .cloned()
                    .filter(|v| !v.is_empty())
            });
        if ask.suggest_next {
            let table = need(&column.ok_or_else(invalid)?.table)?.id;
            value = Some(self.number(table, need(&mapping)?, value, ask).await?);
        } else if value.is_none() && let Some(column) = &ask.suggest_column
            && let Some(id) = self.rows.get(&ask.suggest_from).and_then(Cell::link_id).filter(|id| *id > 0)
        {
            value = Some(self.store.get(need(&column.table)?.id, id).await?.read(column)?);
        } else if value.is_none() && let Some(initial) = &ask.initial
            && (self.allow_fixed || !matches!(initial.kind, Some(api::value::Kind::Fixed(_))))
            && !self.person_only.contains(&ask.key)
        {
            value = Some(self.value(initial, column).await?);
        }
        let value = value.unwrap_or(Cell::Empty);
        // Preserve the suggestion until the destination cell applies its rounding.
        let value = match &mapping {
            Some(c) if !c.field_type.is_money() => fit(value, c)?,
            _ => value,
        };
        self.questions.push(api::Question {
            key: ask.key.clone(),
            label: ask.label.clone(),
            field_type: mapping
                .as_ref()
                .map_or(FieldType::Numeric, |c| c.field_type.clone())
                .to_string(),
            value: Some(match &mapping {
                Some(c) => c.preview_value(&value),
                None => value.to_proto(),
            }),
            missing: value.is_empty(),
        });
        Ok(value)
    }

    pub async fn pairs(&mut self, pairs: &[api::Pair]) -> Result<Values> {
        let mut values = Values::new();
        for pair in pairs {
            let c = need(&pair.column)?;
            let r = self.store.relation(need(&c.table)?.id).await?;
            let value = self.value(need(&pair.value)?, Some(c)).await?;
            values.insert(c.id, fit(value, r.column(c.id)?)?);
        }
        Ok(values)
    }

    pub(super) async fn meets(&mut self, conditions: &[api::Condition]) -> Result<bool> {
        let tests = super::sources::conditions(self.store, conditions).await?;
        for (condition, (_, allowed)) in conditions.iter().zip(tests) {
            let actual = self.path.read(self.source, need(&condition.column)?)?;
            if condition.filled {
                if actual.is_empty() { return Ok(false); }
            } else if !allowed.iter().any(|value| value.same_value(&actual)) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub async fn find(
        &mut self,
        table: i64,
        find: &[api::Match],
        via: Option<&api::Column>,
        planned: &[super::plan::Edit],
    ) -> Result<Matches> {
        let mut result = Matches::default();
        for test in find {
            if !self.meets(&test.only_when).await? {
                continue;
            }
            let values = self.pairs(&test.pairs).await?;
            if !values.is_empty() && !values.values().any(Cell::is_empty) {
                for (i, edit) in planned.iter().enumerate() {
                    if edit.table.id == table && edit.row.is_none() && values.iter().all(|(column, v)| {
                        edit.values.get(column).is_some_and(|other| other.same_value(v))
                    }) {
                        let id = -(i as i64) - 1;
                        result.rows.insert(id, Record { table, id, cells: edit.values.clone() });
                    }
                }
            }
            if !usable(&values) {
                continue;
            }
            let mut filter = Filter::equal(&values);
            if let Some(via) = via {
                filter.tests.push((via.id, vec![link(self.path.root.id)]));
            }
            for row in self.store.rows(table, filter).await? {
                result.rows.insert(row.id, row);
            }
        }
        if let Some(via) = via
            && find.is_empty()
        {
            for row in self
                .store
                .rows(table, Filter::linked(via, self.path.root.id))
                .await?
            {
                result.rows.insert(row.id, row);
            }
        }
        if via.is_some() && let Some((owner, id)) = self.path.deleting && owner == table {
            result.rows.remove(&id);
        }
        Ok(result)
    }

    pub async fn value(&mut self, value: &api::Value, column: Option<&api::Column>) -> Result<Cell> {
        Ok(self.value_with_kind(value, column).await?.0)
    }

    pub fn value_with_kind<'v, 'expr: 'v>(
        &'v mut self,
        value: &'expr api::Value,
        column: Option<&'v api::Column>,
    ) -> BoxFuture<'v, Result<(Cell, &'expr api::value::Kind)>> {
        Box::pin(async move {
            use api::value::Kind::*;
            let kind = need(&value.kind)?;
            if !self.meets(&value.only_when).await? {
                return Ok((Cell::Empty, kind));
            }
            let cell = match kind {
                Today(_) => Cell::Temporal(self.store.today.to_string()),
                ThisRecord(_) => link(self.source.id),
                SourceRecord(_) => link(self.path.root.id),
                Source(c) => self.path.read(self.source, c)?,
                Fixed(v) => {
                    let mapping = if let Some(c) = column {
                        Some(
                            self.store
                                .relation(need(&c.table)?.id)
                                .await?
                                .column(c.id)?
                                .clone(),
                        )
                    } else {
                        None
                    };
                    input(v, mapping.as_ref())?
                }
                Row(key) => self.rows.get(key).cloned().unwrap_or(Cell::Empty),
                Ask(ask) => self.ask(ask, column).await?,
                Multiply(pair) | Divide(pair) => {
                    let operation = if matches!(&value.kind, Some(Multiply(_))) {
                        Operation::Multiply
                    } else {
                        Operation::Divide
                    };
                    let left = self.value(need(&pair.left)?, None).await?;
                    let right = self.value(need(&pair.right)?, None).await?;
                    if matches!(operation, Operation::Divide)
                        && (right == Cell::Integer(0) || right == Cell::Decimal(Decimal::ZERO))
                    {
                        self.missing_result = true;
                        return Ok((Cell::Empty, kind));
                    }
                    calculate(operation, left, right)?
                }
                First(list) => {
                    for item in &list.values {
                        let selected = self.value_with_kind(item, column).await?;
                        if !selected.0.is_empty() {
                            return Ok(selected);
                        }
                    }
                    Cell::Empty
                }
                Lookup(lookup) => self
                    .find(need(&lookup.table)?.id, &lookup.find, None, &[])
                    .await?
                    .agreed()
                    .map_or(Cell::Empty, |row| link(row.id)),
                Share(spec) => super::reduced::share(spec, self.path.root, self.path.rows, self.source)?,
                Reduced(spec) => self.reduced(spec).await?,
                // Computed for all matching source rows together by the follow writer.
                Remaining(_) => return Err(invalid()),
                Child(child) => {
                    let via = need(&child.via)?;
                    let rows = self
                        .find(need(&via.table)?.id, &child.find, Some(via), &[])
                        .await?;
                    let mut unique = Cell::Empty;
                    for row in rows.rows.values() {
                        let next = row.read(need(&child.column)?)?;
                        if !next.is_empty() {
                            if !unique.is_empty() && !next.same_value(&unique) {
                                return Ok((Cell::Empty, kind));
                            }
                            unique = next;
                        }
                    }
                    unique
                }
            };
            Ok((cell, kind))
        })
    }

    // The source columns a person has to fill in after this expression gave a blank value.
    pub fn blank_sources<'v, 'expr: 'v>(
        &'v mut self,
        value: &'expr api::Value,
        target: &'v api::Column,
    ) -> BoxFuture<'v, Result<Vec<InputSource>>> {
        Box::pin(async move {
            use api::value::Kind::*;
            let mut found = Vec::new();
            let mut pending = vec![value];
            while let Some(expr) = pending.pop() {
                if !self.meets(&expr.only_when).await? {
                    continue;
                }
                let column = match need(&expr.kind)? {
                    Source(column) => column,
                    Reduced(spec) => need(&spec.amount)?,
                    Remaining(spec) => need(&spec.amount)?,
                    Share(spec) => need(&spec.amount)?,
                    Child(child) => need(&child.column)?,
                    First(list) => {
                        pending.extend(&list.values);
                        continue;
                    }
                    Multiply(pair) | Divide(pair) => {
                        pending.extend(pair.left.as_deref());
                        pending.extend(pair.right.as_deref());
                        continue;
                    }
                    Ask(ask) => {
                        pending.extend(ask.initial.as_deref());
                        continue;
                    }
                    Today(_) | ThisRecord(_) | SourceRecord(_) | Fixed(_) | Row(_) | Lookup(_) => continue,
                };
                let empty = if let Some(Child(child)) = &expr.kind {
                    let via = need(&child.via)?;
                    let rows = self.find(need(&via.table)?.id, &child.find, Some(via), &[]).await?.rows;
                    let mut empty = !rows.is_empty();
                    for row in rows.values() {
                        empty &= blank(&row.read(column)?);
                    }
                    empty
                } else {
                    blank(&self.path.read(self.source, column)?)
                };
                if empty {
                    found.push(InputSource {
                        target_column: target.id,
                        source_table: need(&column.table)?.id,
                        source_column: column.id,
                        saved: false,
                    });
                }
            }
            Ok(found)
        })
    }
}

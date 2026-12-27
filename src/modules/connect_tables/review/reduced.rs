use super::{
    data::{Filter, Record},
    evaluate::{Eval, Values},
    *,
};
use crate::column_types::money::{self, IsoMoney};
use common::money::MoneyRounding;
use std::collections::BTreeMap;

// A missing optional grouping value on the child (e.g. no rate for an
// untaxed category) leaves that dimension open. Fixed tests still have to
// match, in particular a charge never counts as a discount.
fn fits(child: &Record, test: &api::Match, expected: &Values) -> Result<bool> {
    for pair in &test.pairs {
        let column = need(&pair.column)?;
        let value = child.read(column)?;
        if value.is_empty() && matches!(need(&pair.value)?.kind, Some(api::value::Kind::Source(_)))
        {
            continue;
        }
        if !value.same_value(&expected[&column.id]) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn cumulative(discount: IsoMoney, weight: IsoMoney, total: IsoMoney) -> Result<IsoMoney> {
    let amount = discount
        .amount()
        .checked_mul(*weight.amount())
        .and_then(|v| v.checked_div(*total.amount()))
        .ok_or_else(|| {
            crate::i18n::status(Code::InvalidArgument, "server-connect-review-calculation")
        })?;
    Ok(money::round_money(
        IsoMoney::from_decimal(amount, discount.currency()),
        MoneyRounding::HalfUp,
    ))
}

pub(super) fn nothing_to_divide(table: &api::Table) -> Status {
    crate::i18n::status_args(
        Code::FailedPrecondition, "server-connect-nothing-to-divide", &[("table", table.name.clone())],
    )
}

pub(super) fn share(spec: &api::Share, root: &Record, rows: &[Record], source: &Record) -> Result<Cell> {
    let Cell::Money(amount) = root.read(need(&spec.amount)?)? else {
        return Ok(Cell::Empty);
    };
    if amount.amount().is_zero() {
        return Ok(Cell::Money(amount));
    }
    let by = need(&spec.by)?;
    let zero = money::zero(amount.currency().iso_alpha_code)?;
    let (mut previous, mut current, mut total) = (zero, zero, zero);
    for row in rows {
        if let Cell::Money(weight) = row.read(by)? {
            total = money::add(total, weight)?;
        }
        if row.id < source.id {
            previous = total;
        }
        if row.id == source.id {
            current = total;
        }
    }
    if total.amount().is_zero() {
        return Err(nothing_to_divide(need(&by.table)?));
    }
    Ok(Cell::Money(money::subtract(
        cumulative(amount, current, total)?, cumulative(amount, previous, total)?,
    )?))
}

impl Eval<'_, '_> {
    // A skipped or overridden price still has a share on the source side.
    // Read just the reductions, without asking questions or doing the division.
    pub(super) async fn show_parts(&mut self, value: &api::Value) -> Result<()> {
        use api::value::Kind;
        let mut pending = vec![value];
        while let Some(expr) = pending.pop() {
            if !self.meets(&expr.only_when).await? {
                continue;
            }
            match need(&expr.kind)? {
                Kind::Reduced(spec) => {
                    self.reduced(spec).await?;
                }
                Kind::Multiply(op) | Kind::Divide(op) => {
                    pending.push(need(&op.right)?);
                    pending.push(need(&op.left)?);
                }
                Kind::First(list) => pending.extend(list.values.iter().rev()),
                Kind::Ask(ask) => pending.extend(ask.initial.as_deref()),
                _ => {}
            }
        }
        Ok(())
    }

    pub(super) async fn reduced(&mut self, spec: &api::Reduced) -> Result<Cell> {
        let amount = need(&spec.amount)?;
        let Cell::Money(base) = self.source.read(amount)? else {
            return Ok(Cell::Empty);
        };
        let via = need(&spec.via)?;
        let children = self
            .store
            .rows(need(&via.table)?.id, Filter::linked(via, self.path.root.id))
            .await?;
        if children.is_empty() {
            return Ok(Cell::Money(base));
        }

        // Match against the whole group, including lines that were left out
        // or already linked. Multiple alternatives can name the same child.
        let mut groups = vec![vec![]; children.len()];
        for (index, source) in self.path.rows.iter().enumerate() {
            let mut line = Eval {
                store: self.store,
                path: self.path,
                source,
                parts: vec![],
                answer: self.answer,
                rows: self.rows.clone(),
                defaults: self.defaults.clone(),
                questions: vec![],
                missing_result: false,
                allow_fixed: true,
                numbers: self.numbers,
            };
            let mut tests = vec![];
            for test in &spec.find {
                if line.meets(&test.only_when).await? {
                    tests.push((test, line.pairs(&test.pairs).await?));
                }
            }
            for (child, rows) in children.iter().zip(&mut groups) {
                if spec.find.is_empty() {
                    rows.push(index);
                } else {
                    for (test, values) in &tests {
                        if fits(child, test, values)? {
                            rows.push(index);
                            break;
                        }
                    }
                }
            }
        }

        let zero = money::zero(base.currency().iso_alpha_code)?;
        let mut discounts = BTreeMap::new();
        for (child, rows) in children.iter().zip(groups) {
            if rows.iter().any(|&i| self.path.rows[i].id == self.source.id)
                && let Cell::Money(value) = child.read(need(&spec.column)?)?
            {
                let total = discounts.entry(rows).or_insert(zero);
                *total = money::add(*total, value)?;
            }
        }
        let mut part = zero;
        for (rows, discount) in discounts {
            let mut previous = zero;
            let mut total = zero;
            for index in rows {
                let row = &self.path.rows[index];
                if let Cell::Money(value) = row.read(amount)? {
                    total = money::add(total, value)?;
                    if row.id < self.source.id {
                        previous = money::add(previous, value)?;
                    }
                }
            }
            if !total.amount().is_zero() {
                let current = cumulative(discount, money::add(previous, base)?, total)?;
                let prior = cumulative(discount, previous, total)?;
                part = money::add(part, money::subtract(current, prior)?)?;
            }
        }
        if !part.amount().is_zero() {
            let field = api::Field {
                name: spec.label.clone(),
                value: Some(Cell::Money(money::subtract(zero, part)?).to_proto()),
            };
            if !self.parts.contains(&field) {
                self.parts.push(field);
            }
        }
        Ok(Cell::Money(money::subtract(base, part)?))
    }
}

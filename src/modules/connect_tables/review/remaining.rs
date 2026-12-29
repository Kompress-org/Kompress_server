//! Allocate usage once per owner and item, in stable source row order. The
//! ordinary following writer owns the output rows and their ledger postings.
use super::{
    data::{Filter, Record, Relation, Store},
    sources::Scope,
    *,
};
use crate::{
    capabilities::contracts::SaveOrigin, catalog::shared::row_data::PhysicalRow, error::database,
    ledgers::numeric::ledger::exact_quantity_add,
};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    owner: i64,
    item: i64,
}

struct Inputs<'a> {
    owner: &'a api::Column,
    item: &'a api::Column,
    amount: &'a api::Column,
}

fn unmatched() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-connect-remaining-match")
}

fn positive(value: Cell) -> Result<Decimal> {
    match value {
        Cell::Decimal(amount) if amount > Decimal::ZERO => Ok(amount),
        _ => Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-connect-remaining-positive",
        )),
    }
}

impl Inputs<'_> {
    fn table(&self) -> Result<i64> {
        Ok(need(&self.owner.table)?.id)
    }

    fn key(&self, row: &Record) -> Result<Option<Key>> {
        let owner = row.read(self.owner)?.link_id();
        let item = row.read(self.item)?.link_id();
        Ok(owner.zip(item).map(|(owner, item)| Key { owner, item }))
    }

    // An indirect change includes only the previous values of changed inputs.
    fn before(
        &self,
        current: &Record,
        relation: &Relation,
        previous: &PhysicalRow<Cell>,
        origin: SaveOrigin<'_>,
    ) -> Result<Record> {
        let mut old = current.clone();
        for column in [self.owner, self.item, self.amount] {
            if let Some(value) = previous.get(&relation.column(column.id)?.physical_name) {
                old.cells.insert(column.id, value.clone());
            } else if matches!(origin, SaveOrigin::Direct) {
                old.cells.insert(column.id, Cell::Empty);
            }
        }
        Ok(old)
    }

    async fn rows(
        &self,
        store: &mut Store<'_>,
        key: Key,
        deleting: Option<(i64, i64)>,
    ) -> Result<Vec<Record>> {
        let table = self.table()?;
        let filter = Filter {
            tests: vec![
                (self.owner.id, vec![link(key.owner)]),
                (self.item.id, vec![link(key.item)]),
            ],
            // Retirement leaves ledger entries in place. Only deletion reverses them.
            include_retired: true,
            ..Default::default()
        };
        let mut rows = store.rows(table, filter).await?;
        // A delete starts its connections before the writer checks incoming links.
        rows.retain(|row| deleting != Some((table, row.id)));
        Ok(rows)
    }
}

// An eligible line alone is insufficient. It may predate the connection,
// or its quantity may already have been used up in a previous transaction.
async fn require_outstanding(
    store: &mut Store<'_>,
    scope: &Scope,
    connection: i64,
    sources: &[i64],
) -> Result<()> {
    if sources.is_empty() {
        return Err(unmatched());
    }
    let target = &scope.definition.groups[0].targets[0];
    let table = need(&target.table)?.id;
    let pair = target
        .pairs
        .iter()
        .find(|pair| {
            matches!(
                pair.value.as_ref().and_then(|v| v.kind.as_ref()),
                Some(api::value::Kind::Remaining(_))
            )
        })
        .ok_or_else(invalid)?;
    let amount = need(&pair.column)?;
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT target_id FROM table_connection_reviews
         WHERE connection_id = $1 AND source_id = ANY($2) AND target_table = $3",
    )
    .bind(connection)
    .bind(sources)
    .bind(table)
    .fetch_all(&mut *store.db)
    .await
    .map_err(database)?;
    if ids.len() != sources.len() {
        return Err(unmatched());
    }
    let rows = store
        .rows(
            table,
            Filter {
                ids,
                ..Default::default()
            },
        )
        .await?;
    if rows.len() != sources.len()
        || !rows.iter().any(
            |row| matches!(row.cells.get(&amount.id), Some(Cell::Decimal(n)) if *n > Decimal::ZERO),
        )
    {
        return Err(unmatched());
    }
    Ok(())
}

fn add(left: Decimal, right: Decimal) -> Result<Decimal> {
    exact_quantity_add(left, right)
        .ok_or_else(|| crate::i18n::status(Code::OutOfRange, "server-75167732b564"))
}

fn allocate(
    lines: impl IntoIterator<Item = (i64, Decimal)>,
    mut used: Decimal,
    remaining: &mut BTreeMap<i64, Decimal>,
) -> Result<()> {
    for (id, amount) in lines {
        let take = amount.min(used);
        remaining.insert(id, add(amount, -take)?);
        used = add(used, -take)?;
    }
    Ok(())
}

// Reconcile both keys on a move. All reads and writes share the record's
// serializable transaction, including retries against a competing use.
pub(super) async fn refresh(
    store: &mut Store<'_>,
    scope: &mut Scope,
    connection: i64,
    table: i64,
    row: i64,
    previous: Option<&PhysicalRow<Cell>>,
    deleting: Option<(i64, i64)>,
    origin: SaveOrigin<'_>,
) -> Result<()> {
    let Some(rule) = super::super::remaining(&scope.definition) else {
        return Ok(());
    };
    let requested = Inputs {
        owner: need(&rule.owner)?,
        item: need(&rule.item)?,
        amount: need(&rule.amount)?,
    };
    let usage = Inputs {
        owner: need(&rule.via)?,
        item: need(&rule.used_item)?,
        amount: need(&rule.used_amount)?,
    };
    let consuming = table == usage.table()?;
    let inputs = if consuming { &usage } else { &requested };
    let current = store
        .get_by_id(table, row, true)
        .await?
        .ok_or_else(missing)?;
    let relation = store.relation(table).await?;
    let old = previous
        .map(|p| inputs.before(&current, &relation, p, origin))
        .transpose()?;
    let before = old.as_ref().map(|r| inputs.key(r)).transpose()?.flatten();
    let current_key = inputs.key(&current)?;
    let after = current_key.filter(|_| deleting.is_none());
    // An incomplete previous row has no allocation to undo. Only validate
    // the links that will remain after this write.
    if deleting.is_none()
        && after.is_none()
        && (current.read(inputs.owner)?.link_id().is_some() || !consuming && scope.matches(&current))
    {
        return Err(unmatched());
    }
    let mut keys = BTreeSet::new();
    keys.extend(current_key);
    keys.extend(before);
    for key in keys {
        let mut lines = requested.rows(store, key, deleting).await?;
        let mut uses = usage.rows(store, key, deleting).await?;
        // Staging inserts the whole table before delivering the events.
        // Later rows have not yet reserved or consumed their part.
        if let SaveOrigin::Import { pending } = origin {
            let staged = if consuming { &mut uses } else { &mut lines };
            staged.retain(|r| !pending.contains(&r.id));
        }
        if !consuming && lines.is_empty() && !uses.is_empty() {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-connect-remaining-used",
            ));
        }
        let mut active = Vec::new();
        for line in &lines {
            if scope.matches(line) {
                match line.read(requested.amount)? {
                    Cell::Decimal(n) if n > Decimal::ZERO => active.push((line.id, n)),
                    // Credits and blank lines neither reserve stock nor absorb usage.
                    Cell::Decimal(_) | Cell::Empty => {
                        scope.remaining.insert(line.id, Decimal::ZERO);
                    }
                    _ => return Err(invalid()),
                }
            }
        }
        if consuming && after == Some(key) {
            let amount = positive(current.read(usage.amount)?)?;
            if before != after || old.as_ref().is_none_or(|old| {
                !matches!(old.cells.get(&usage.amount.id), Some(Cell::Decimal(q)) if *q >= amount)
            }) {
                let ids = active.iter().map(|(id, _)| *id).collect::<Vec<_>>();
                require_outstanding(store, scope, connection, &ids).await?;
            }
        }
        let mut total = Decimal::ZERO;
        for used in uses {
            total = add(total, positive(used.read(usage.amount)?)?)?;
        }
        allocate(active, total, &mut scope.remaining)?;
    }
    Ok(())
}

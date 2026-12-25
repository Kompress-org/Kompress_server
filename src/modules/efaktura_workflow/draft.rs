use super::*;
use std::collections::BTreeSet;

// Only owner links establish membership. Other links, such as a line's VAT
// breakdown, determine deletion order but never extend the draft.
pub(super) struct Child {
    pub table: i64,
    owner: i64,
    column: i64,
}

pub(super) async fn children(c: &Catalog, conn: &mut sqlx::PgConnection) -> Result<Vec<Child>> {
    let schema =
        crate::catalog::shared::table_resolution::require_data_scope(&mut *conn, "global").await?;
    let root = c.get(&role(SENT))?.id;
    let mut pending = vec![root];
    let mut seen = BTreeSet::from([root]);
    let mut children = vec![];
    while let Some(owner) = pending.pop() {
        for (table, column, _) in
            crate::tables_data::row_locks::owned_child_links(conn, owner, schema).await?
        {
            if !seen.insert(table) {
                return Err(invalid());
            }
            children.push(Child {
                table,
                owner,
                column,
            });
            pending.push(table);
        }
    }
    Ok(children)
}

pub(super) fn family(x: &Run<'_>, children: &[Child]) -> Result<Vec<Record>> {
    let root = x.row(SENT, x.r.sent)?;
    let mut members = BTreeSet::from([(root.table, root.id)]);
    let mut pending = vec![root];
    for child in children {
        for row in x.data.rows(child.table)? {
            if let Some(owner) = row.cells.get(&child.column).and_then(Cell::link_id)
                && members.contains(&(child.owner, owner))
            {
                members.insert((row.table, row.id));
                pending.push(row);
            }
        }
    }
    let mut ordered = vec![];
    while !pending.is_empty() {
        let index = pending
            .iter()
            .position(|row| {
                !row.cells.iter().any(|(column, value)| {
                    let Some(table) = x.c.links.get(column) else {
                        return false;
                    };
                    value
                        .link_id()
                        .is_some_and(|id| members.contains(&(*table, id)))
                })
            })
            .ok_or_else(invalid)?;
        let row = pending.remove(index);
        members.remove(&(row.table, row.id));
        ordered.push(row.clone());
    }
    Ok(ordered)
}

pub(super) fn mapped(x: &Run<'_>) -> Result<Vec<Record>> {
    let mut rows = vec![x.row(SENT, x.r.sent)?.clone()];
    for child in [VAT, LINES] {
        let mut linked = x.linked(child, "Invoice", x.r.sent)?;
        linked.sort_by_key(|r| r.id);
        rows.extend(linked.into_iter().cloned());
    }
    if let Some(first) = x
        .linked(ACCOUNTS, "Invoice", x.r.sent)?
        .into_iter()
        .min_by_key(|r| r.id)
    {
        rows.push(first.clone());
    }
    for reference in x.linked(REFS, "Invoice", x.r.sent)? {
        if x.value(reference, "Purpose")? == text("advance") {
            rows.push(reference.clone());
        }
    }
    Ok(rows)
}

pub(super) fn preserve(x: &mut Run<'_>, old: &[Record]) -> Result<()> {
    let lines = x.id(LINES)?;
    let keys =
        ["Seller item ID", "Item"].map(|k| x.c.field(&column(&role(LINES), k)).map(|f| f.id));
    x.plan
        .match_columns
        .insert(lines, keys.into_iter().collect::<Result<_>>()?);
    let account = x.id(ACCOUNTS)?;
    let has_account = old.iter().any(|r| r.table == account);
    let r = x.r;
    for row in &mut x.plan.rows {
        let table = need(&row.table)?;
        if table.name == SENT {
            for (key, keep) in [
                ("Issue date", r.date.is_empty()),
                ("Delivery date", r.delivery.is_empty()),
                ("Tax point date", r.tax_date.is_none()),
                ("Due date", r.due.is_empty()),
                ("Number", r.number.is_empty()),
            ] {
                if keep {
                    row.cells.remove(&x.c.field(&column(table, key))?.id);
                }
            }
        } else if table.id == account && has_account {
            if r.iban.is_none() {
                row.cells.remove(&x.c.field(&column(table, "IBAN"))?.id);
            }
            if r.number.is_empty() {
                row.cells
                    .remove(&x.c.field(&column(table, "Payment ID"))?.id);
            }
        }
    }
    Ok(())
}

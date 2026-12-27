use std::collections::{HashMap, HashSet};

use common::alias::canonical_alias;
use common::field_type::FieldType;
use common::proto::kompress::connect_tables::{self as api, value::Kind};
use tonic::Status;

use super::{
    catalog::Catalog,
    invalid, key_error, problem,
    provision::Changes,
    require,
    values::{Scope, Type},
};

pub(super) async fn check(
    db: &mut sqlx::PgConnection,
    def: &api::Connection,
    catalog: &Catalog,
) -> Result<Changes, Status> {
    let source = require(&def.source)?;
    if let Some(o) = &def.opening {
        if def.name.trim().is_empty() || def.follow || !def.groups.is_empty()
            || !def.conditions.is_empty() || !def.year_dates.is_empty() {
            return Err(invalid());
        }
        opening(db, catalog, source, o).await?;
        return Ok(Changes::default());
    }
    if def.name.trim().is_empty() || def.groups.is_empty() {
        return Err(invalid());
    }
    if def.follow && def.groups[0].each.is_some() {
        return Err(invalid());
    }
    let mut changes = Changes::default();
    let mut scope = Scope {
        catalog,
        source: source.id,
        current: source,
        through: &[],
        target: 0,
        rows: HashMap::new(),
        asks: HashMap::new(),
        in_initial: false,
        each: false,
    };
    scope.conditions(&def.conditions)?;
    for date in &def.year_dates {
        if catalog.column(date, source.id)?.field_type != FieldType::Date {
            return Err(problem("server-connect-type", &date.name));
        }
    }
    let mut sources = HashSet::from([source.id]);
    for group in &def.groups {
        if group.each.is_none() && !group.through.is_empty() {
            return Err(invalid());
        }
        let mut parent = source.id;
        let mut path = HashSet::from([source.id]);
        for link in super::super::row_path(group).rev() {
            let table = require(&link.table)?.id;
            let column = catalog.column(link, table)?;
            // A source column identifies its row by table, so it must occur only once on this path.
            if !path.insert(table) {
                return Err(problem("server-connect-reference", &link.name));
            }
            if column.field_type.link_target().is_none() || column.linked_table_id != Some(parent) {
                return Err(problem("server-connect-type", &link.name));
            }
            parent = table;
        }
        sources.extend(path);
    }
    let mut groups = HashSet::new();
    let mut keys = HashSet::new();
    let mut document = HashSet::from([def.groups[0].main.as_str()]);
    for group in &def.groups {
        if group.key.trim().is_empty() || !groups.insert(&group.key) {
            return Err(key_error(&group.key));
        }
        let current = match &group.each {
            Some(each) => require(&each.table)?,
            None => source,
        };
        scope.current = current;
        scope.through = &group.through;
        scope.each = group.each.is_some();
        scope.asks.clear();
        let main = group
            .targets
            .iter()
            .find(|t| t.key == group.main)
            .ok_or_else(|| key_error(&group.main))?;
        let owner = require(&main.table)?;
        if def.follow && (!main.can_create || group.can_leave_out || !main.find.is_empty()) {
            return Err(invalid());
        }
        if let Some(back) = &group.link_back {
            if owner.global || require(&back.table)?.id != owner.id {
                return Err(problem("server-connect-reference", &back.name));
            }
            if back.id == 0 {
                changes.link(&def.profile, owner, back, current);
            } else {
                writable(catalog, back.id)?;
                Type::link(current)
                    .fits(&Type::from(catalog.column(back, owner.id)?), &back.name)?;
            }
        }
        let mut memories = Vec::new();
        for (i, target) in group.targets.iter().enumerate() {
            if target.key.trim().is_empty() || !keys.insert(&target.key) {
                return Err(key_error(&target.key));
            }
            let table = require(&target.table)?;
            if target.suggest_last && (target.can_create || !target.find.is_empty()) {
                return Err(invalid());
            }
            if sources.contains(&table.id) {
                return Err(problem("server-connect-reference", &table.name));
            }
            if let Some(via) = &target.reached_by {
                let later = require(&via.table)?;
                if target.key == group.main
                    || !group.targets[i + 1..]
                        .iter()
                        .any(|t| t.table.as_ref() == Some(later))
                {
                    return Err(key_error(&target.key));
                }
                Type::link(table).fits(&Type::from(catalog.column(via, later.id)?), &via.name)?;
            }
            scope.target = table.id;
            scope.matches(&target.find, table.id)?;
            if let Some(memory) = &target.remember {
                let owner = require(&memory.table)?;
                if memory.keys.is_empty() || owner.global || sources.contains(&owner.id) {
                    return Err(invalid());
                }
                let mut fields = Vec::new();
                for pair in &memory.keys {
                    let c = require(&pair.column)?;
                    let expected = if owner.id == 0 {
                        None
                    } else {
                        Some(Type::from(catalog.column(c, owner.id)?))
                    };
                    let ty = scope.value(require(&pair.value)?, expected.as_ref(), &c.name)?;
                    fields.push((c, ty));
                }
                fields.push((require(&memory.row)?, Type::link(table)));
                memories.push((memory, fields));
            }
            let mut written = HashSet::new();
            if target.key == group.main
                && let Some(back) = &group.link_back
            {
                written.insert(back.id);
            }
            for pair in &target.pairs {
                let c = catalog.column(require(&pair.column)?, table.id)?;
                writable(catalog, c.id)?;
                if !written.insert(c.id) {
                    return Err(problem("server-connect-reference", &c.display_name));
                }
                let value = require(&pair.value)?;
                scope.value(value, Some(&Type::from(c)), &c.display_name)?;
                if target.can_create && catalog.owner_links.contains(&c.id)
                    && points_into(value, &document)
                {
                    document.insert(target.key.as_str());
                }
                if target.can_create
                    && catalog.required.contains(&c.id)
                    && let Some(Kind::Fixed(v)) = &value.kind
                    && crate::catalog::shared::cell::Cell::from_request(v.clone(), &c.display_name)?
                        .is_empty()
                {
                    return Err(problem("server-connect-required", &c.display_name));
                }
            }
            if !target.on_seal.is_empty() || target.seal_date.is_some() {
                if def.follow && target.can_create && document.contains(target.key.as_str()) {
                    return Err(problem("server-connect-seal-target", &table.name));
                }
                if !def.follow || target.can_create != target.find.is_empty() {
                    return Err(invalid());
                }
                let mut sealed = HashSet::new();
                if let Some(date) = &target.seal_date {
                    if catalog.column(date, table.id)?.field_type != FieldType::Date { return Err(invalid()); }
                    writable(catalog, date.id)?;
                    sealed.insert(date.id);
                }
                for pair in &target.on_seal {
                    let c = catalog.column(require(&pair.column)?, table.id)?;
                    let value = require(&pair.value)?;
                    if !sealed.insert(c.id) || !matches!(value.kind, Some(Kind::Fixed(_))) || !value.only_when.is_empty() {
                        return Err(invalid());
                    }
                    writable(catalog, c.id)?;
                    scope.value(value, Some(&Type::from(c)), &c.display_name)?;
                }
            }
            if target.can_create {
                required(catalog, table.id, &written)?;
            }
            scope.rows.insert(target.key.clone(), table.clone());
        }
        // Inputs are saved after the group. A remembered item may keep an
        // answer from a later target, while its keys see only earlier rows.
        for (memory, mut fields) in memories {
            let owner = require(&memory.table)?;
            let mut inputs = HashSet::new();
            for input in &memory.inputs {
                let (_, ty) = scope
                    .asks
                    .get(&input.ask)
                    .ok_or_else(|| key_error(&input.ask))?;
                if !inputs.insert(&input.ask) {
                    return Err(key_error(&input.ask));
                }
                fields.push((require(&input.column)?, ty.clone()));
            }
            let mut names = HashSet::new();
            let mut written = HashSet::new();
            for (column, ty) in &fields {
                if require(&column.table)? != owner || !names.insert(canonical_alias(&column.name))
                {
                    return Err(problem("server-connect-reference", &column.name));
                }
                if owner.id != 0 {
                    writable(catalog, column.id)?;
                    ty.fits(&Type::from(catalog.column(column, owner.id)?), &column.name)?;
                    written.insert(column.id);
                }
            }
            if owner.id == 0 {
                changes.memory(&def.profile, owner, fields, memory.keys.len())?;
            } else {
                let keys = fields[..memory.keys.len()]
                    .iter()
                    .map(|(c, _)| c.id)
                    .collect::<HashSet<_>>();
                if !catalog
                    .unique
                    .get(&owner.id)
                    .is_some_and(|unique| unique.contains(&keys))
                    || (group.can_leave_out && catalog.required.contains(&require(&memory.row)?.id))
                {
                    return Err(problem("server-connect-key", &owner.name));
                }
                required(catalog, owner.id, &written)?;
            }
        }
        if group.each.is_some() {
            for target in &group.targets {
                scope.rows.remove(&target.key);
            }
        }
    }
    Ok(changes)
}

fn points_into(value: &api::Value, document: &HashSet<&str>) -> bool {
    match &value.kind {
        Some(Kind::Row(key)) => document.contains(key.as_str()),
        Some(Kind::First(list)) => list.values.iter().any(|item| points_into(item, document)),
        _ => false,
    }
}

fn writable(catalog: &Catalog, column: i64) -> Result<(), Status> {
    if catalog.read_only.contains(&column) {
        return Err(problem(
            "server-connect-reference",
            &catalog.columns[&column].display_name,
        ));
    }
    Ok(())
}

fn required(catalog: &Catalog, table: i64, written: &HashSet<i64>) -> Result<(), Status> {
    for id in catalog.required.difference(written) {
        let c = &catalog.columns[id];
        if c.table_definition_id == table {
            return Err(problem("server-connect-required", &c.display_name));
        }
    }
    Ok(())
}

async fn opening(
    db: &mut sqlx::PgConnection,
    catalog: &Catalog,
    card: &api::Table,
    o: &api::OpeningMapping,
) -> Result<(), Status> {
    let receipt = require(&o.receipt)?;
    if card.global || receipt.global || card.id == receipt.id || o.year_prefix.trim().is_empty() {
        return Err(invalid());
    }
    let mut fields = HashSet::new();
    for (table, field, ty) in [
        (card, &o.number, FieldType::Text),
        (card, &o.goods, FieldType::Text),
        (card, &o.batch, FieldType::Text),
        (card, &o.quantity, FieldType::Numeric),
        (card, &o.reserved, FieldType::Numeric),
        (card, &o.cost, FieldType::Money),
        (card, &o.card_start_date, FieldType::Date),
        (receipt, &o.receipt_quantity, FieldType::Numeric),
        (receipt, &o.receipt_cost, FieldType::Money),
        (receipt, &o.receipt_start_date, FieldType::Date),
        (receipt, &o.year_label, FieldType::Text),
    ] {
        let c = catalog.column(require(field)?, table.id)?;
        if c.field_type != ty || !fields.insert(c.id) {
            return Err(problem("server-connect-type", &c.display_name));
        }
    }
    let cost = catalog.column(require(&o.cost)?, card.id)?;
    if cost.currency.is_none() || cost.currency != catalog.column(require(&o.receipt_cost)?, receipt.id)?.currency {
        return Err(problem("server-connect-type", &cost.display_name));
    }
    let link = catalog.column(require(&o.receipt_card)?, receipt.id)?;
    Type::link(card).fits(&Type::from(link), &link.display_name)?;
    let number = require(&o.number)?;
    if !catalog.unique[&card.id].contains(&HashSet::from([number.id])) {
        return Err(problem("server-connect-opening-unique", &number.name));
    }
    for (source, target) in [(&o.receipt_quantity, &o.quantity), (&o.receipt_cost, &o.cost)] {
        let source = require(source)?;
        let posts: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_definition_ledger_postings
                            WHERE source_column_id = $1 AND link_column_id = $2
                              AND target_column_id = $3 AND direction = 'add')",
        )
        .bind(source.id).bind(link.id).bind(require(target)?.id)
        .fetch_one(&mut *db).await.map_err(crate::error::database)?;
        if !posts {
            return Err(problem("server-connect-opening-post", &source.name));
        }
    }
    let mut written = HashSet::new();
    for c in [require(&o.number)?, require(&o.batch)?, require(&o.card_start_date)?]
        .into_iter().chain(&o.copy) {
        let column = catalog.column(c, card.id)?;
        if let Some(target) = column.linked_table_id {
            let (name, shared): (String, bool) = sqlx::query_as(
                "SELECT table_name, is_global FROM active_table_definitions WHERE id = $1",
            )
            .bind(target).fetch_one(&mut *db).await.map_err(crate::error::database)?;
            if !shared {
                return Err(problem("server-connect-opening-local", &name));
            }
        }
        writable(catalog, c.id)?;
        if !written.insert(c.id) || [&o.quantity, &o.cost, &o.reserved].iter().any(|v| v.as_ref() == Some(c)) {
            return Err(invalid());
        }
    }
    required(catalog, card.id, &written)?;
    written.clear();
    for field in [&o.receipt_card, &o.receipt_quantity, &o.receipt_cost, &o.receipt_start_date, &o.year_label] {
        let id = require(field)?.id;
        writable(catalog, id)?;
        written.insert(id);
    }
    required(catalog, receipt.id, &written)
}

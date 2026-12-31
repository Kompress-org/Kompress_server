use std::collections::{HashMap, HashSet};

use common::alias::canonical_alias;
use common::field_type::FieldType;
use common::proto::kompress::connect_tables::{self as api, value::Kind};
use tonic::Status;

use super::{
    button,
    catalog::Catalog,
    invalid, key_error, problem,
    provision::Changes,
    require,
    values::{Scope, Type},
};

pub(super) fn check(def: &api::Connection, catalog: &Catalog) -> Result<Changes, Status> {
    let source = require(&def.source)?;
    if def.name.trim().is_empty() || def.groups.is_empty() {
        return Err(invalid());
    }
    if def.follow && def.groups[0].each.is_some() && def.groups[0].each_of.is_none() {
        return Err(invalid());
    }
    if def.seal_source && !def.follow {
        return Err(invalid());
    }
    let mut changes = Changes::default();
    let mut scope = Scope {
        catalog,
        source,
        current: source,
        through: &[],
        target: 0,
        rows: HashMap::new(),
        asks: HashMap::new(),
        in_initial: false,
        each: false,
        each_of: false,
    };
    scope.conditions(&def.conditions)?;
    if let Some(rule) = &def.button {
        button::check(def, rule, &mut scope)?;
    }
    for date in &def.year_dates {
        if catalog.column(date, source.id)?.field_type != FieldType::Date {
            return Err(problem("server-connect-type", &date.name));
        }
    }
    let mut source_links = HashSet::new();
    let mut sources = HashSet::from([source.id]);
    for group in &def.groups {
        if group.each.is_none() && !group.through.is_empty() {
            return Err(invalid());
        }
        let mut parent = source.id;
        if let Some(link) = &group.each_of {
            if !def.follow || group.each.is_none() || !group.through.is_empty()
                || group.link_back.is_some() || group.can_leave_out
            {
                return Err(invalid());
            }
            let column = catalog.column(link, source.id)?;
            if column.field_type.link_target().is_none() {
                return Err(problem("server-connect-type", &link.name));
            }
            parent = column.linked_table_id.ok_or_else(|| problem("server-connect-type", &link.name))?;
        }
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
    let mut has_remaining = false;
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
        scope.each_of = group.each_of.is_some();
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
            if let Some(link) = &target.source_link {
                let column = require(&link.column)?;
                let stored = catalog.column(column, source.id)?;
                writable(catalog, column.id)?;
                Type::link(table).fits(&Type::from(stored), &column.name)?;
                if !def.follow || source.global || group.each.is_some() || !target.can_create
                    || !target.find.is_empty() || target.reached_by.is_some()
                    || (link.live_after_seal && !def.seal_source)
                    || !catalog.lookup_links.contains(&column.id) || catalog.required.contains(&column.id)
                    || catalog.owner_links.contains(&column.id) || !source_links.insert(column.id)
                {
                    return Err(problem("server-connect-source-link", &column.name));
                }
            }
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
                    if pair.lock_empty {
                        return Err(invalid());
                    }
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
                if pair.lock_empty && !(def.follow && target.can_create && matches!(value.kind, Some(Kind::Source(_)))) {
                    return Err(invalid());
                }
                if let Some(Kind::Remaining(rule)) = &value.kind {
                    if has_remaining || !def.follow || def.groups.len() != 1 || group.targets.len() != 1
                        || group.each.is_some() || !value.only_when.is_empty() || source.global || table.global
                    {
                        return Err(invalid());
                    }
                    has_remaining = true;
                    let via = require(&rule.via)?;
                    let usage = require(&via.table)?;
                    if usage.global || usage.id == source.id || usage.id == table.id {
                        return Err(problem("server-connect-reference", &usage.name));
                    }
                    let owner = catalog.column(require(&rule.owner)?, source.id)?;
                    let item = catalog.column(require(&rule.item)?, source.id)?;
                    let used_item = catalog.column(require(&rule.used_item)?, usage.id)?;
                    if owner.id == item.id || via.id == used_item.id
                        || owner.linked_table_id.is_none() || item.linked_table_id.is_none()
                        || owner.linked_table_id != catalog.column(via, usage.id)?.linked_table_id
                        || item.linked_table_id != used_item.linked_table_id
                        || catalog.column(require(&rule.amount)?, source.id)?.field_type != FieldType::Numeric
                        || catalog.column(require(&rule.used_amount)?, usage.id)?.field_type != FieldType::Numeric
                        || c.field_type != FieldType::Numeric
                    {
                        return Err(problem("server-connect-type", &c.display_name));
                    }
                } else {
                    scope.value(value, Some(&Type::from(c)), &c.display_name)?;
                }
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
            if !target.on_seal.is_empty() || !target.on_issue.is_empty() || target.seal_date.is_some() {
                if def.follow && target.can_create && document.contains(target.key.as_str()) {
                    return Err(problem("server-connect-seal-target", &table.name));
                }
                if !def.follow || target.can_create != target.find.is_empty() {
                    return Err(invalid());
                }
                if let Some(date) = &target.seal_date {
                    if catalog.column(date, table.id)?.field_type != FieldType::Date { return Err(invalid()); }
                    writable(catalog, date.id)?;
                }
                for pairs in [&target.on_seal, &target.on_issue] {
                    let mut sealed = target.seal_date.iter().map(|date| date.id).collect::<HashSet<_>>();
                    for pair in pairs {
                        if pair.lock_empty {
                            return Err(invalid());
                        }
                        let c = catalog.column(require(&pair.column)?, table.id)?;
                        let value = require(&pair.value)?;
                        if !sealed.insert(c.id) || !matches!(value.kind, Some(Kind::Fixed(_))) || !value.only_when.is_empty() {
                            return Err(invalid());
                        }
                        writable(catalog, c.id)?;
                        scope.value(value, Some(&Type::from(c)), &c.display_name)?;
                    }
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
    if !source_links.is_empty() {
        // The link is an output. Reading it in the same rule would feed a draft into its own creation.
        super::references::visit(&mut def.clone(), &mut |reference, role| {
            if role == super::references::Role::Input
                && let super::references::Reference::Column(column) = reference
                && source_links.contains(&column.id)
            {
                return Err(problem("server-connect-source-link", &column.name));
            }
            Ok(())
        })?;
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

pub(super) fn writable(catalog: &Catalog, column: i64) -> Result<(), Status> {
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

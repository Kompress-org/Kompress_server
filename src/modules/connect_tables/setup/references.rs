//! Keep identity resolution, deletion guards and portable export on the same
//! walk through the contract, including nested lookups and expressions.
use common::proto::kompress::connect_tables::{self as api, value::Kind};
use tonic::Status;

use super::invalid;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Role {
    Existing,
    Input,
    LinkBack,
    Remember,
}

pub(super) enum Reference<'a> {
    Table(&'a mut api::Table),
    Column(&'a mut api::Column),
}

impl Reference<'_> {
    pub fn table(&mut self) -> Result<&mut api::Table, Status> {
        match self {
            Self::Table(table) => Ok(table),
            Self::Column(column) => column.table.as_mut().ok_or_else(invalid),
        }
    }
}

type Visitor<'a> = dyn FnMut(Reference<'_>, Role) -> Result<(), Status> + 'a;

pub(super) fn visit(def: &mut api::Connection, f: &mut Visitor<'_>) -> Result<(), Status> {
    let source = def.source.as_mut().ok_or_else(invalid)?;
    f(Reference::Table(source), Role::Existing)?;
    conditions(&mut def.conditions, source, f)?;
    for date in &mut def.year_dates {
        date.table.get_or_insert_with(|| source.clone());
        f(Reference::Column(date), Role::Existing)?;
    }
    for group in &mut def.groups {
        if group.each_of.is_some() {
            column(&mut group.each_of, source, Role::Input, f)?;
        }
        for link in group.each.iter_mut().chain(&mut group.through) {
            f(Reference::Column(link), Role::Existing)?;
        }
        for target in &mut group.targets {
            let table = target.table.as_mut().ok_or_else(invalid)?;
            f(Reference::Table(table), Role::Existing)?;
            if let Some(link) = &mut target.source_link {
                column(&mut link.column, source, Role::Existing, f)?;
            }
            matches(&mut target.find, table, source, f)?;
            pairs(&mut target.pairs, table, source, Role::Existing, f)?;
            pairs(&mut target.on_seal, table, source, Role::Existing, f)?;
            pairs(&mut target.on_issue, table, source, Role::Existing, f)?;
            if target.seal_date.is_some() {
                column(&mut target.seal_date, table, Role::Existing, f)?;
            }
            if let Some(column) = &mut target.reached_by {
                f(Reference::Column(column), Role::Existing)?;
            }
            if let Some(memory) = &mut target.remember {
                let owner = memory.table.as_mut().ok_or_else(invalid)?;
                f(Reference::Table(owner), Role::Remember)?;
                pairs(&mut memory.keys, owner, source, Role::Remember, f)?;
                column(&mut memory.row, owner, Role::Remember, f)?;
                for input in &mut memory.inputs {
                    column(&mut input.column, owner, Role::Remember, f)?;
                }
            }
        }
        if group.link_back.is_some() {
            let main = group
                .targets
                .iter()
                .find(|t| t.key == group.main)
                .and_then(|t| t.table.as_ref())
                .ok_or_else(invalid)?;
            column(&mut group.link_back, main, Role::LinkBack, f)?;
        }
    }
    if let Some(button) = &mut def.button {
        if let Some(stock) = &mut button.stock {
            for slot in [&mut stock.quantity, &mut stock.owner] {
                f(Reference::Column(slot.as_mut().ok_or_else(invalid)?), Role::Existing)?;
            }
        }
        pairs(button.on_success.as_mut_slice(), source, source, Role::Existing, f)?;
    }
    Ok(())
}

fn column(
    slot: &mut Option<api::Column>,
    owner: &api::Table,
    role: Role,
    f: &mut Visitor<'_>,
) -> Result<(), Status> {
    let column = slot.as_mut().ok_or_else(invalid)?;
    column.table.get_or_insert_with(|| owner.clone());
    f(Reference::Column(column), role)
}

fn conditions(
    items: &mut [api::Condition],
    source: &api::Table,
    f: &mut Visitor<'_>,
) -> Result<(), Status> {
    for item in items {
        column(&mut item.column, source, Role::Input, f)?;
    }
    Ok(())
}

fn matches(
    items: &mut [api::Match],
    table: &api::Table,
    source: &api::Table,
    f: &mut Visitor<'_>,
) -> Result<(), Status> {
    for item in items {
        conditions(&mut item.only_when, source, f)?;
        pairs(&mut item.pairs, table, source, Role::Existing, f)?;
    }
    Ok(())
}

fn pairs(
    items: &mut [api::Pair],
    table: &api::Table,
    source: &api::Table,
    role: Role,
    f: &mut Visitor<'_>,
) -> Result<(), Status> {
    for pair in items {
        column(&mut pair.column, table, role, f)?;
        value(pair.value.as_mut().ok_or_else(invalid)?, source, f)?;
    }
    Ok(())
}

fn value(expr: &mut api::Value, source: &api::Table, f: &mut Visitor<'_>) -> Result<(), Status> {
    conditions(&mut expr.only_when, source, f)?;
    match expr.kind.as_mut().ok_or_else(invalid)? {
        Kind::Source(column) => f(Reference::Column(column), Role::Input)?,
        Kind::Remaining(rule) => {
            column(&mut rule.amount, source, Role::Input, f)?;
            column(&mut rule.owner, source, Role::Input, f)?;
            column(&mut rule.item, source, Role::Input, f)?;
            let via = rule.via.as_mut().ok_or_else(invalid)?;
            f(Reference::Column(via), Role::Input)?;
            let usage = via.table.as_ref().ok_or_else(invalid)?;
            column(&mut rule.used_item, usage, Role::Input, f)?;
            column(&mut rule.used_amount, usage, Role::Input, f)?;
        }
        Kind::Share(share) => {
            column(&mut share.amount, source, Role::Input, f)?;
            f(Reference::Column(share.by.as_mut().ok_or_else(invalid)?), Role::Existing)?;
        }
        Kind::Multiply(op) | Kind::Divide(op) => {
            value(op.left.as_deref_mut().ok_or_else(invalid)?, source, f)?;
            value(op.right.as_deref_mut().ok_or_else(invalid)?, source, f)?;
        }
        Kind::First(list) => {
            for entry in &mut list.values {
                value(entry, source, f)?;
            }
        }
        Kind::Lookup(lookup) => {
            let table = lookup.table.as_mut().ok_or_else(invalid)?;
            f(Reference::Table(table), Role::Existing)?;
            matches(&mut lookup.find, table, source, f)?;
        }
        Kind::Child(child) => {
            let via = child.via.as_mut().ok_or_else(invalid)?;
            f(Reference::Column(via), Role::Existing)?;
            let table = via.table.as_ref().ok_or_else(invalid)?;
            column(&mut child.column, table, Role::Existing, f)?;
            matches(&mut child.find, table, source, f)?;
        }
        Kind::Reduced(reduced) => {
            let amount = reduced.amount.as_mut().ok_or_else(invalid)?;
            f(Reference::Column(amount), Role::Existing)?;
            let via = reduced.via.as_mut().ok_or_else(invalid)?;
            f(Reference::Column(via), Role::Existing)?;
            let table = via.table.as_ref().ok_or_else(invalid)?;
            column(&mut reduced.column, table, Role::Existing, f)?;
            matches(&mut reduced.find, table, source, f)?;
        }
        Kind::Ask(ask) => {
            if let Some(column) = &mut ask.suggest_column {
                f(Reference::Column(column), Role::Existing)?;
            }
            if let Some(initial) = &mut ask.initial {
                value(initial, source, f)?;
            }
        }
        Kind::Row(_) | Kind::Fixed(_) | Kind::Today(_) | Kind::ThisRecord(_) | Kind::SourceRecord(_) => {}
    }
    Ok(())
}

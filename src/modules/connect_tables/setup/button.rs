//! What a connection that runs from a button can be made of. Nobody looks at its
//! rows before they are written, so whatever would need a person is refused here.
use std::collections::HashSet;

use common::blueprint::LedgerPostingDirection;
use common::field_type::FieldType;
use common::proto::kompress::connect_tables::{self as api, value::Kind};
use sqlx::PgConnection;
use tonic::Status;

use super::{
    invalid, problem, require,
    validate::writable,
    values::{Scope, Type},
};
use crate::catalog::shared::cell::Cell;
use crate::error::internal;

pub(super) struct Posting {
    source: i64,
    link: i64,
    target: i64,
    target_table: i64,
    direction: LedgerPostingDirection,
    dated: bool,
}

/// The column that gets the value on success, and the source column that shows it.
pub(in crate::modules::connect_tables) struct Success {
    pub table: i64,
    pub column: i64,
    /// Leads from the row with the column to the source record. Unset when it is that record.
    pub link: Option<i64>,
    pub shown: i64,
}

/// The columns of the new rows with the quantity, its item and the source record,
/// and the balance the quantity is taken from.
pub(in crate::modules::connect_tables) struct Stock {
    pub table: i64,
    pub quantity: i64,
    pub item: i64,
    pub owner: i64,
    pub items: i64,
    pub balance: i64,
}

/// Follows the ledger postings, so that a connection cannot name a balance its rows do not change.
pub(in crate::modules::connect_tables) struct Wiring {
    pub success: Success,
    pub stock: Option<Stock>,
}

fn posting<'a>(postings: &'a [Posting], column: &api::Column) -> Result<&'a Posting, Status> {
    let mut found = postings.iter().filter(|posting| posting.source == column.id);
    match (found.next(), found.next()) {
        (Some(posting), None) => Ok(posting),
        _ => Err(problem("server-connect-button-posting", &column.name)),
    }
}

impl Wiring {
    pub async fn load(db: &mut PgConnection, def: &api::Connection) -> Result<Self, Status> {
        let button = require(&def.button)?;
        Self::new(def, button, &postings(db, button).await?)
    }

    fn new(def: &api::Connection, button: &api::Button, postings: &[Posting]) -> Result<Self, Status> {
        let source = require(&def.source)?.id;
        let column = require(&require(&button.on_success)?.column)?;
        let table = require(&column.table)?.id;
        let success = if table == source {
            Success { table, column: column.id, link: None, shown: column.id }
        } else {
            let state = posting(postings, column)?;
            if !state.dated || state.target_table != source {
                return Err(problem("server-connect-button-posting", &column.name));
            }
            Success { table, column: column.id, link: Some(state.link), shown: state.target }
        };
        let stock = match &button.stock {
            Some(rule) => {
                let quantity = require(&rule.quantity)?;
                let taken = posting(postings, quantity)?;
                if taken.dated || taken.direction != LedgerPostingDirection::Subtract {
                    return Err(problem("server-connect-button-posting", &quantity.name));
                }
                Some(Stock {
                    table: require(&quantity.table)?.id,
                    quantity: quantity.id,
                    item: taken.link,
                    owner: require(&rule.owner)?.id,
                    items: taken.target_table,
                    balance: taken.target,
                })
            }
            None => None,
        };
        Ok(Self { success, stock })
    }
}

pub(super) async fn postings(db: &mut PgConnection, button: &api::Button) -> Result<Vec<Posting>, Status> {
    let quantity = button.stock.as_ref().and_then(|stock| stock.quantity.as_ref());
    let success = button.on_success.as_ref().and_then(|pair| pair.column.as_ref());
    let columns: Vec<i64> = quantity.into_iter().chain(success).map(|column| column.id).collect();
    let rows: Vec<(i64, i64, i64, i64, String, bool)> = sqlx::query_as(
        "SELECT p.source_column_id, p.link_column_id, p.target_column_id, target.table_definition_id,
                p.direction, p.date_column_id IS NOT NULL
         FROM table_definition_ledger_postings p
         JOIN table_definition_columns target ON target.id = p.target_column_id
         WHERE p.source_column_id = ANY($1) AND p.link_column_id IS NOT NULL",
    )
    .bind(columns)
    .fetch_all(db)
    .await
    .map_err(internal)?;
    rows.into_iter()
        .map(|(source, link, target, target_table, direction, dated)| {
            let direction = LedgerPostingDirection::parse_str(&direction).map_err(internal)?;
            Ok(Posting { source, link, target, target_table, direction, dated })
        })
        .collect()
}

/// A person finds, picks, leaves out or answers in a review. A button cannot.
fn needs_person(group: &api::Group) -> bool {
    group.each_of.is_some()
        || group.link_back.is_some()
        || group.can_leave_out
        || group.targets.iter().any(|target| {
            !target.can_create
                || !target.find.is_empty()
                || target.remember.is_some()
                || target.reached_by.is_some()
                || target.suggest_last
                || !target.on_seal.is_empty()
                || !target.on_issue.is_empty()
                || target.seal_date.is_some()
        })
        || super::super::review::values(group).iter().any(|value| {
            !matches!(
                value.kind,
                Some(
                    Kind::Source(_) | Kind::Fixed(_) | Kind::Row(_) | Kind::Today(_)
                        | Kind::ThisRecord(_) | Kind::SourceRecord(_)
                        | Kind::Multiply(_) | Kind::Divide(_) | Kind::First(_)
                )
            )
        })
}

pub(super) fn check(def: &api::Connection, button: &api::Button, scope: &mut Scope<'_>) -> Result<(), Status> {
    if button.label.trim().is_empty() || button.done_label.trim().is_empty() || scope.source.global
        || def.follow || def.seal_source || def.conditions.is_empty() || !def.year_dates.is_empty()
    {
        return Err(invalid());
    }
    if let Some(group) = def.groups.iter().find(|group| needs_person(group)) {
        let name = if group.label.is_empty() { &group.key } else { &group.label };
        return Err(problem("server-connect-button-review", name));
    }
    let wiring = Wiring::new(def, button, &scope.catalog.postings)?;
    success(def, button, &wiring.success, scope)?;
    match &wiring.stock {
        Some(rule) => stock(def, button, rule, scope),
        None => Ok(()),
    }
}

fn success(def: &api::Connection, button: &api::Button, rule: &Success, scope: &mut Scope<'_>) -> Result<(), Status> {
    let catalog = scope.catalog;
    let pair = require(&button.on_success)?;
    let target = require(&pair.column)?;
    let column = catalog.column(target, rule.table)?;
    let value = require(&pair.value)?;
    let Some(Kind::Fixed(fixed)) = &value.kind else {
        return Err(invalid());
    };
    if pair.lock_empty || !value.only_when.is_empty() || require(&target.table)?.global {
        return Err(invalid());
    }
    writable(catalog, column.id)?;
    scope.value(value, Some(&Type::from(column)), &column.display_name)?;
    // Several rows could post a state. Only one of them can be the record's own.
    if let Some(link) = rule.link
        && !catalog.unique.get(&rule.table).is_some_and(|keys| keys.contains(&HashSet::from([link])))
    {
        return Err(problem("server-connect-button-posting", &column.display_name));
    }

    let done = Cell::from_request(fixed.clone(), &column.display_name)?;
    let shown = catalog.columns.get(&rule.shown).ok_or_else(invalid)?;
    let mut ends = false;
    for condition in &def.conditions {
        if require(&condition.column)?.id != shown.id || condition.filled {
            continue;
        }
        let mut allowed = false;
        for text in &condition.values {
            let value = Cell::parse(text, &shown.field_type, shown.currency.as_deref(), &shown.display_name)?;
            allowed |= value.same_value(&done);
        }
        ends |= !allowed;
    }
    // A final option closes the record, which only sending or issuing a document may do.
    let open = shown.field_type.enum_ledger_options().is_none_or(|options| {
        matches!(&done, Cell::Text(state) if options.position(state).is_some()
            && !options.is_final(state) && options.default_option() != Some(state.as_str()))
    });
    if done.is_empty() || !ends || !open {
        return Err(problem("server-connect-button-state", &shown.display_name));
    }
    Ok(())
}

fn stock(def: &api::Connection, button: &api::Button, rule: &Stock, scope: &Scope<'_>) -> Result<(), Status> {
    let config = require(&button.stock)?;
    let quantity = scope.catalog.column(require(&config.quantity)?, rule.table)?;
    let owner = scope.catalog.column(require(&config.owner)?, rule.table)?;
    let mut makers = def.groups.iter().flat_map(|group| &group.targets)
        .filter(|target| target.table.as_ref().is_some_and(|table| table.id == rule.table));
    let (Some(maker), None) = (makers.next(), makers.next()) else {
        return Err(problem("server-connect-button-stock", &quantity.display_name));
    };
    let mapped = |id: i64| {
        maker.pairs.iter()
            .find(|pair| pair.column.as_ref().is_some_and(|column| column.id == id))
            .and_then(|pair| pair.value.as_ref())
    };
    let owned = mapped(owner.id).is_some_and(|value| {
        value.only_when.is_empty() && matches!(value.kind, Some(Kind::SourceRecord(_)))
    });
    if quantity.field_type != FieldType::Numeric || mapped(quantity.id).is_none() || mapped(rule.item).is_none()
        || owner.linked_table_id != Some(scope.source.id) || !owned
    {
        return Err(problem("server-connect-button-stock", &quantity.display_name));
    }
    Ok(())
}

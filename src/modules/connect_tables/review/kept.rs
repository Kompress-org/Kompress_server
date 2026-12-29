//! Which rows stay when the last record that used them moves on. A connection
//! makes a missing row of a shared list, such as an address, only with what it
//! knows. From then on people fill it in, and that is written nowhere else.

use super::data::Store;
use super::plan::Plan;
use super::*;
use crate::error::database;
use crate::table_definition::lifecycle_policy::{
    declared_ledger_projection_columns_in_tx, load_table_lifecycle_policy,
};
use crate::tables_data::row_locks::{lock_owned_children, owner_link};
use common::row_currency::{FillRule, RowCurrency};
use std::collections::{BTreeMap, BTreeSet};

/// Retiring an address takes it out of circulation. Leave its retirement lock in
/// place and never transfer responsibility for deleting it to another draft.
pub(super) async fn detach_retired(db: &mut sqlx::PgConnection, plan: &mut Plan) -> Result<()> {
    let mut candidates = BTreeMap::<i64, Vec<i64>>::new();
    for &(table, row) in plan.shared.keys() {
        candidates.entry(table).or_default().push(row);
    }
    let mut retired = BTreeSet::new();
    for (table, rows) in candidates {
        if owner_link(db, table).await?.is_some() {
            continue;
        }
        let source = crate::catalog::shared::table_source::load(&mut *db, table).await?;
        if !source.has_retirement_columns() {
            continue;
        }
        let sql = format!(
            "SELECT id FROM {} WHERE {} AND id = ANY($1) AND retired_at IS NOT NULL AND NOT deleted ORDER BY id FOR UPDATE",
            source.physical_relation(), source.scope_predicate(),
        );
        let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(rows).fetch_all(&mut *db).await.map_err(database)?;
        for id in ids {
            retired.insert((table, id));
            plan.shared.remove(&(table, id));
        }
    }
    plan.removals.retain(|(table, row)| !retired.contains(&(table.id, *row)));
    Ok(())
}

/// The rows the plan would remove although a person entered something in them. A row
/// that belongs to another one, such as a rate of an invoice, always goes with its use.
pub(super) async fn filled_by_hand(
    store: &mut Store<'_>,
    definition: &api::Connection,
    plan: &Plan,
) -> Result<BTreeSet<(i64, i64)>> {
    let mut kept = BTreeSet::new();
    for (table, row) in &plan.removals {
        let Some((key, locked)) = plan.shared.get(&(table.id, *row)) else {
            continue;
        };
        let policy = load_table_lifecycle_policy(&mut *store.db, table.id).await?;
        if policy.owner_link_column.is_some() {
            continue;
        }
        let targets = definition.groups.iter().flat_map(|group| &group.targets);
        let mapped = targets
            .filter(|target| target.key == *key)
            .flat_map(|target| &target.pairs)
            .filter_map(|pair| pair.column.as_ref().map(|column| column.id))
            .collect::<BTreeSet<_>>();
        if entered(store, table.id, *row, &mapped, locked).await?
            || has_entered_children(store, plan, table.id, *row).await?
        {
            kept.insert((table.id, *row));
        }
    }
    Ok(kept)
}

async fn entered(
    store: &mut Store<'_>,
    table: i64,
    row: i64,
    mapped: &BTreeSet<i64>,
    locked: &BTreeSet<i64>,
) -> Result<bool> {
    let Some(record) = store.get_by_id(table, row, true).await? else {
        return Ok(false);
    };
    let relation = store.relation(table).await?;
    let posted = declared_ledger_projection_columns_in_tx(&mut *store.db, table).await?;
    let columns: Vec<(i64, bool, bool, bool)> = sqlx::query_as(
        "SELECT col.id,
                EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = col.id)
                OR EXISTS (SELECT 1 FROM table_scripts s WHERE s.table_definitions_id = $1 AND s.target_column = col.physical_name),
                EXISTS (SELECT 1 FROM table_row_value_overrides o
                        WHERE o.table_definition_id = $1 AND o.row_id = $2 AND o.target_column = col.physical_name),
                EXISTS (SELECT 1 FROM table_row_data_changes c WHERE c.table_definition_id = $1 AND c.row_id = $2)
         FROM table_definition_columns col WHERE col.table_definition_id = $1 AND col.child_link_column_id IS NULL",
    )
    .bind(table)
    .bind(row)
    .fetch_all(&mut *store.db)
    .await
    .map_err(database)?;
    for (id, calculated, typed_over, edited) in columns {
        // The connection alone decides a column it locks.
        if locked.contains(&id) {
            continue;
        }
        let filled = record.cells.get(&id).is_some_and(|value| !value.is_empty() && *value != Cell::Boolean(false));
        if mapped.contains(&id) {
            // It only suggested this value, so it counts once somebody changed the row.
            if edited && (filled || typed_over) {
                return Ok(true);
            }
            continue;
        }
        let automatic = calculated
            || relation.columns.iter().find(|column| column.id == id).is_none_or(|column| {
                column.generated_role.is_some()
                    || posted.contains(&column.physical_name)
                    || matches!(column.row_currency, RowCurrency::Currency { fill: FillRule::DefaultFromSource { .. } })
            });
        if typed_over || filled && !automatic {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Rows somebody added below this one, for example its opening hours.
async fn has_entered_children(store: &mut Store<'_>, plan: &Plan, table: i64, row: i64) -> Result<bool> {
    let schema = store.relation(table).await?.source.schema_id;
    let children = lock_owned_children(&mut *store.db, schema, table, &[row]).await?;
    Ok(children.iter().any(|(child, ids)| {
        ids.iter().any(|id| !plan.shared.contains_key(&(*child, *id))
            && !plan.removals.iter().any(|(table, removed)| (table.id, *removed) == (*child, *id)))
    }))
}

use super::*;
use crate::{
    capabilities::contracts::RowContext,
    catalog::shared::{cell::Cell, row_data::PhysicalRow, table_source},
    error::database,
};
use sqlx::{AssertSqlSafe, PgConnection};

/// Only the dispatch transaction may enter this nonterminal state. A mapped
/// posting also stores a script override so subsequent date edits keep it.
pub(super) struct Posting {
    pub order: (i64, i64),
    pub writer: (i64, i64),
}

tokio::task_local! {
    pub(super) static POSTING: Posting;
}

struct Rule {
    column: String,
    issued: String,
    writer: Option<(i64, String)>,
}

impl Rule {
    async fn guard(
        self,
        db: &mut PgConnection,
        relation: &str,
        row: i64,
        previous: Option<&PhysicalRow<Cell>>,
        authorized: bool,
    ) -> Result<()> {
        let sql = format!(
            "SELECT {} FROM {relation} WHERE id = $1",
            table_source::quote(&self.column)
        );
        let current: Option<String> = sqlx::query_scalar(AssertSqlSafe(sql))
            .bind(row)
            .fetch_one(&mut *db)
            .await
            .map_err(database)?;
        let was_issued = matches!(previous.and_then(|data| data.get(&self.column)), Some(Cell::Text(s)) if s == &self.issued);
        if !was_issued && current.as_ref() == Some(&self.issued) && !authorized {
            return Err(refused("server-dispatch-posting"));
        }
        // A deliberate override can reopen an order. Clearing the override or
        // recalculating the dates must never silently undo a dispatch.
        if was_issued
            && let Some((table, ready)) = self.writer
            && current.as_ref() == Some(&ready)
            && !crate::tables_data::operations::value_overrides::overridden_columns(db, table, row)
                .await?
                .contains(&self.column)
        {
            return Err(refused("server-dispatch-posting"));
        }
        Ok(())
    }
}

// Includes normal saves, mapped writes, restores and imports.
pub(super) async fn guard_writer(db: &mut PgConnection, ctx: &RowContext<'_, ()>) -> Result<()> {
    let table = ctx.table.table_definition_id;
    let rule: Option<(String, String, String)> = sqlx::query_as(
        "SELECT c.physical_name, w.definition->>'issued_state', w.definition->>'ready_state'
         FROM warehouse_dispatch w JOIN table_definition_columns c ON c.id = (w.definition #>> '{posting,id}')::bigint
         WHERE w.posting_table = $1"
    ).bind(table).fetch_optional(&mut *db).await.map_err(database)?;
    let Some((column, issued, ready)) = rule else {
        return Ok(());
    };
    let row = ctx.record_id.ok_or_else(invalid)?;
    let allowed = POSTING
        .try_with(|p| p.writer == (table, row))
        .unwrap_or(false);
    Rule {
        column,
        issued,
        writer: Some((table, ready)),
    }
    .guard(db, ctx.table.qualified_table, row, ctx.previous, allowed)
    .await
}

// Also guard the ledger itself if another source attempts to post the state.
pub(super) async fn guard_ledger(
    db: &mut PgConnection,
    table: i64,
    row: i64,
    previous: &PhysicalRow<Cell>,
) -> Result<()> {
    let rule: Option<(String, String)> = sqlx::query_as(
        "SELECT c.physical_name, w.definition->>'issued_state'
         FROM warehouse_dispatch w JOIN table_definition_columns c ON c.id = (w.definition #>> '{state,id}')::bigint
         WHERE w.order_table = $1"
    ).bind(table).fetch_optional(&mut *db).await.map_err(database)?;
    let Some((column, issued)) = rule else {
        return Ok(());
    };
    if !previous.contains_key(&column) {
        return Ok(());
    }
    let allowed = POSTING
        .try_with(|p| p.order == (table, row))
        .unwrap_or(false);
    let relation = table_source::load(&mut *db, table).await?.read_sql();
    Rule {
        column,
        issued,
        writer: None,
    }
    .guard(db, &relation, row, Some(previous), allowed)
    .await
}

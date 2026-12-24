//! A posting can write several journal lines and update the same balance
//! after each one. Readers must see the result of the complete callback.
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{Change, Changed, Local};
use crate::capabilities::{self, ModuleWriteOutput, RowContext, RowMutation, RowPhase};
use crate::ledgers::TouchedTarget;

tokio::task_local! {
    static WRITES: RefCell<Vec<Change>>;
}

/// Only writes in the current row callback belong to this save.
pub(crate) fn changed(table: i64, row: i64, columns: BTreeSet<String>) {
    let _ = WRITES.try_with(|writes| {
        writes.borrow_mut().push(Change {
            table,
            rows: BTreeSet::from([row]),
            changed: Changed::Columns(columns),
            previous: BTreeMap::new(),
            local: Local::Inputs,
        })
    });
}

pub(crate) async fn journal_line(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    journal: i64,
    line: i64,
) -> Result<(), Status> {
    if WRITES.try_with(|_| ()).is_err() {
        return Ok(());
    }
    let (book_table, line_table): (i64, i64) = sqlx::query_as(
        "SELECT book.id, line.id FROM active_table_definitions book
         JOIN active_table_definitions line ON line.schema_id = book.schema_id
         WHERE book.schema_id = $1 AND book.table_name = $2 AND line.table_name = $3",
    )
    .bind(schema)
    .bind(common::search::JOURNAL_TABLE_NAME)
    .bind(crate::modules::accounting::relations::JOURNAL_LINES_TABLE_NAME)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    changed(
        book_table,
        journal,
        [
            "total_debit",
            "total_credit",
            "balance",
            "active_line_count",
        ]
        .map(str::to_owned)
        .into(),
    );
    WRITES.with(|writes| writes.borrow_mut().push(Change::whole(line_table, line)));
    Ok(())
}

pub(super) async fn run(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_>,
) -> Result<(Vec<ModuleWriteOutput>, Vec<Change>), Status> {
    WRITES
        .scope(RefCell::default(), async {
            let output = capabilities::registry()
                .row(tx, RowPhase::AfterWrite, context)
                .await?;
            if let (RowMutation::Update, Some(id), Some(previous), Some(changes)) = (
                context.mutation,
                context.record_id,
                context.previous,
                context.changes,
            ) {
                crate::modules::accounting::posting::sync_after_parent_update(
                    tx,
                    context.table.table_definition_id,
                    id,
                    previous,
                    changes,
                    context.actor_id,
                )
                .await?;
            }
            Ok((output, WRITES.with(RefCell::take)))
        })
        .await
}

pub(in crate::tables_data::operations) async fn after_write(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_>,
    touched: &mut BTreeSet<TouchedTarget>,
) -> Result<Vec<ModuleWriteOutput>, Status> {
    let (output, changes) = run(tx, context).await?;
    if !changes.is_empty() {
        let source = context
            .record_id
            .map(|id| (context.table.table_definition_id, id));
        touched.extend(
            super::follow_from(tx, changes, &BTreeSet::new(), context.actor_id, source).await?,
        );
    }
    Ok(output)
}

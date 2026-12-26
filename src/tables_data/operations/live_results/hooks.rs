//! A posting can write several journal lines and update the same balance
//! after each one. Readers must see the result of the complete callback.
use std::collections::{BTreeMap, HashMap};

use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::{self, ModuleWriteOutput, RowContext, RowMutation, RowPhase};
use crate::catalog::shared::{cell::Cell, row_data::PhysicalRow};
use crate::ledgers::{TouchedTarget, TouchedTargets};

pub(in crate::tables_data::operations) async fn run(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_>,
    review: &mut super::Review<'_>,
) -> Result<Vec<ModuleWriteOutput>, Status> {
    let mut output = capabilities::registry()
        .row(tx, RowPhase::AfterWrite, context)
        .await?;
    for item in &mut output {
        if let ModuleWriteOutput::Sales(_, released) = item {
            super::unlock(tx, std::mem::take(released), context.actor_id, review).await?;
        }
    }
    if let (RowMutation::Update, Some(id), Some(previous), Some(changes)) = (
        context.mutation,
        context.record_id,
        context.previous,
        context.changes,
    ) {
        let amounts = crate::modules::accounting::posting::sync_after_parent_update(
            tx,
            context.table.table_definition_id,
            id,
            previous,
            changes,
            &mut output,
        )
        .await?;
        if let Some(changes) = &mut review.rate_changes {
            changes.extend(amounts);
        }
    }
    Ok(output)
}

pub(in crate::tables_data::operations) async fn after_write(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_>,
    touched: &mut TouchedTargets,
    review: &mut super::Review<'_>,
) -> Result<Vec<ModuleWriteOutput>, Status> {
    let output = run(tx, context, review).await?;
    let source = context.record_id.map(|id| (context.table.table_definition_id, id));
    touched.extend(super::follow(tx, Vec::new(), TouchedTargets::default(), context.actor_id, source, review).await?);
    Ok(output)
}

pub(in crate::tables_data::operations) async fn ledger_events(
    tx: &mut Transaction<'_, Postgres>,
    touched: TouchedTargets,
    posted_by: TouchedTarget,
    pool: &sqlx::PgPool,
    actor: Option<uuid::Uuid>,
    indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
) -> Result<(), Status> {
    // A correction may undo and replace a posting. Compare the first value with the last.
    let mut rows = BTreeMap::<_, HashMap<String, Cell>>::new();
    for (target, column, before, after) in touched.changes {
        let previous = rows.entry(target).or_default();
        if previous.entry(column.clone()).or_insert(before).same_value(&after) {
            previous.remove(&column);
        }
    }
    for ((table, row), previous) in rows {
        if previous.is_empty() {
            continue;
        }
        let previous = PhysicalRow::from_storage(previous);
        let event = capabilities::contracts::RecordEvent::Saved {
            mutation: RowMutation::Update,
            posted_by: Some(posted_by),
            previous: Some(&previous),
            pool,
            actor,
            indexer,
        };
        Box::pin(capabilities::registry().record_event(tx, table, row, event)).await?;
    }
    Ok(())
}

//! A posting can write several journal lines and update the same balance
//! after each one. Readers must see the result of the complete callback.
use std::collections::BTreeSet;

use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::{self, ModuleWriteOutput, RowContext, RowMutation, RowPhase};
use crate::ledgers::TouchedTarget;

pub(in crate::tables_data::operations) async fn run(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_>,
    review: &mut super::Review<'_>,
) -> Result<Vec<ModuleWriteOutput>, Status> {
    run_with_selected(tx, None, context, review).await
}

async fn run_with_selected(
    tx: &mut Transaction<'_, Postgres>,
    selected: Option<&capabilities::CapabilityRegistry>,
    context: &RowContext<'_>,
    review: &mut super::Review<'_>,
) -> Result<Vec<ModuleWriteOutput>, Status> {
    let mut output = match selected {
        Some(selected) => {
            capabilities::registry()
                .row_selected(selected, tx, RowPhase::AfterWrite, context)
                .await?
        }
        None => {
            capabilities::registry()
                .row(tx, RowPhase::AfterWrite, context)
                .await?
        }
    };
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

pub(in crate::tables_data::operations) async fn after_write_selected(
    tx: &mut Transaction<'_, Postgres>,
    selected: Option<&capabilities::CapabilityRegistry>,
    context: &RowContext<'_>,
    touched: &mut BTreeSet<TouchedTarget>,
    review: &mut super::Review<'_>,
) -> Result<Vec<ModuleWriteOutput>, Status> {
    let output = run_with_selected(tx, selected, context, review).await?;
    let source = context.record_id.map(|id| (context.table.table_definition_id, id));
    touched.extend(super::follow(tx, Vec::new(), &BTreeSet::new(), context.actor_id, source, review).await?);
    Ok(output)
}

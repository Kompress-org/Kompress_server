//! A posting can write several journal lines and update the same balance
//! after each one. Readers must see the result of the complete callback.
use std::collections::{BTreeMap, BTreeSet, HashMap};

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

/// First and last values across all rounds of a save. A virtual LOOKUP has no
/// write of its own, so carry the values along the same edges as its readers.
#[derive(Default)]
pub(in crate::tables_data::operations) struct Results {
    cells: BTreeMap<TouchedTarget, HashMap<String, (Cell, Cell)>>,
}

impl Results {
    pub(in crate::tables_data::operations) fn record(
        &mut self, row: TouchedTarget, name: &str, before: &Cell, after: &Cell,
    ) {
        if !before.same_value(after) {
            self.cells.entry(row).or_default().entry(name.to_owned())
                .and_modify(|pair| pair.1 = after.clone())
                .or_insert_with(|| (before.clone(), after.clone()));
        }
    }

    pub(super) fn lookup(&mut self, from: TouchedTarget, input: &str, to: TouchedTarget, output: &str) {
        if let Some(pair) = self.cells.get(&from).and_then(|values| values.get(input)).cloned() {
            self.cells.entry(to).or_default().entry(output.to_owned())
                .and_modify(|current| current.1 = pair.1.clone()).or_insert(pair);
        }
    }

    pub(super) fn postings(&mut self, touched: &TouchedTargets) {
        for (row, column, before, after) in &touched.changes {
            self.record(*row, column, before, after);
        }
    }

    pub(in crate::tables_data::operations) async fn events(
        mut self,
        tx: &mut super::super::row_batch::TransactionScope<'_, '_>,
        touched: TouchedTargets,
        writer: TouchedTarget,
        pool: &sqlx::PgPool,
        actor: Option<uuid::Uuid>,
        indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    ) -> Result<(), Status> {
        // The writer already raised its own event with the full original row.
        self.cells.remove(&writer);
        let mut ledgers = BTreeMap::<_, BTreeSet<String>>::new();
        for (row, column, _, _) in touched.changes {
            ledgers.entry(row).or_default().insert(column);
        }
        let mut candidates = BTreeSet::new();
        for (&key, cells) in &mut self.cells {
            cells.retain(|_, (before, after)| !before.same_value(after));
            for name in cells.keys() {
                if !ledgers.get(&key).is_some_and(|columns| columns.contains(name)) {
                    candidates.insert((key.0, name.clone()));
                }
            }
        }
        let inputs = capabilities::registry().record_inputs(tx.as_mut(), &candidates).await?;
        let mut events = Vec::new();
        for (key @ (table, row), cells) in self.cells {
            let mut ledger_columns = ledgers.remove(&key).unwrap_or_default();
            ledger_columns.retain(|name| cells.contains_key(name));
            let previous: HashMap<_, _> = cells.into_iter()
                .filter(|(name, _)| ledger_columns.contains(name) || inputs.contains(&(table, name.clone())))
                .map(|(name, (before, _))| (name, before)).collect();
            if previous.is_empty() {
                continue;
            }
            events.push((table, row, ledger_columns, PhysicalRow::from_storage(previous)));
        }
        // Check postings before their readers can act on the new balances.
        events.sort_by_key(|(_, _, columns, _)| columns.is_empty());
        for (table, row, ledger_columns, previous) in events {
            let event = capabilities::contracts::RecordEvent::Saved {
                issued_sources: &touched.pass.as_deref().map_or_else(Vec::new, |p| p.issued_sources()),
                mutation: RowMutation::Update,
                origin: capabilities::contracts::SaveOrigin::Indirect { writer, ledger_columns: &ledger_columns },
                previous: Some(&previous),
                pool,
                actor,
                indexer,
            };
            capabilities::registry().record_event(tx, table, row, event).await?;
        }
        Ok(())
    }
}

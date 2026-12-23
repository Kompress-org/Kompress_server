//! Capture the balances that the ordinary update writer is about to change.
//! Read both existing contributions and incoming links so a reversal, a new
//! posting and a transfer all show the affected records before confirmation.
use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::tables_data::LedgerTargetChange;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::error::internal;
use crate::ledgers::TouchedTarget;
use crate::table_definition::lifecycle_policy::load_table_lifecycle_policy;
use crate::tables_data::row_locks::linked_row_id;
use super::ledger_correction::{Snapshot, Table, negative, unsupported};

pub(super) async fn posts_after(
    tx: &mut Transaction<'_, Postgres>, table_id: i64,
) -> Result<Option<i64>, Status> {
    sqlx::query_scalar(
        "SELECT CASE WHEN EXISTS (
             SELECT 1 FROM table_definition_ledger_postings posting
             JOIN table_definition_columns source ON source.id = posting.source_column_id
             WHERE source.table_definition_id = $1
         ) THEN 0 ELSE (
             SELECT MIN(script.applies_after_id) FROM table_scripts script
             JOIN script_dependencies dependency ON dependency.script_id = script.id
             WHERE script.table_definitions_id = $1 AND dependency.dependency_type = $2
         ) END",
    ).bind(table_id).bind(crate::table_script::dependencies::DependencyKind::LedgerEffect.as_str())
        .fetch_one(&mut **tx).await.map_err(internal)
}

pub(super) struct Effects {
    pub(super) role: String,
    // Source revisions are captured before any posting changes them.
    pub(super) references: Vec<(i64, i64, i64)>,
    profile: String,
    tables: BTreeMap<i64, Table>,
    before: BTreeMap<TouchedTarget, Snapshot>,
    pub(super) changes: Vec<LedgerTargetChange>,
}

impl Effects {
    pub(super) fn new(role: &str, profile: &str) -> Self {
        Self {
            role: role.to_owned(), profile: profile.to_owned(), references: Vec::new(),
            tables: BTreeMap::new(), before: BTreeMap::new(), changes: Vec::new(),
        }
    }

    pub(super) async fn capture(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
        row_id: i64,
        values: &PhysicalRow<Cell>,
    ) -> Result<(), Status> {
        let mut targets: BTreeSet<TouchedTarget> = sqlx::query_as(
            "SELECT target_table_definition_id, target_row_id FROM quantity_ledger_contributions
             WHERE source_table_definition_id = $1 AND source_row_id = $2
             UNION ALL
             SELECT target_table_definition_id, target_row_id FROM boolean_ledger_contributions
             WHERE source_table_definition_id = $1 AND source_row_id = $2
             UNION ALL
             SELECT target_table_definition_id, target_row_id FROM enum_ledger_contributions
             WHERE source_table_definition_id = $1 AND source_row_id = $2",
        ).bind(table_id).bind(row_id).fetch_all(&mut **tx).await.map_err(internal)?
            .into_iter().collect();
        let links: Vec<(i64, String)> = sqlx::query_as(
            "SELECT l.linked_table_id, c.physical_name
             FROM table_definition_links l
             JOIN table_definition_columns c ON c.id = l.column_id
             WHERE l.source_table_id = $1 AND (
                 EXISTS (SELECT 1 FROM table_definition_ledger_postings p WHERE p.link_column_id = c.id)
                 OR EXISTS (
                     SELECT 1 FROM script_dependencies d JOIN table_scripts s ON s.id = d.script_id
                     WHERE d.link_column_id = c.id AND d.dependency_type = 'quantity_effect' AND s.applies_after_id < $2
                 )
             )",
        ).bind(table_id).bind(row_id).fetch_all(&mut **tx).await.map_err(internal)?;
        for (target, link) in links {
            if let Some(id) = values.get(&link).and_then(linked_row_id) {
                targets.insert((target, id));
            }
        }
        for (target, id) in targets {
            if !self.tables.contains_key(&target) {
                let name: String = sqlx::query_scalar(
                    "SELECT table_name FROM table_definitions WHERE id = $1 AND NOT deleted",
                ).bind(target).fetch_one(&mut **tx).await.map_err(internal)?;
                let table = Table::for_review(tx, &self.role, &self.profile, &name).await?;
                if table.id != target { return Err(unsupported()) }
                self.tables.insert(target, table);
            }
            self.before.insert((target, id), self.tables[&target].read(tx, id).await?);
        }
        Ok(())
    }

    pub(super) async fn finish(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        touched: &BTreeSet<TouchedTarget>,
    ) -> Result<(), Status> {
        for &(target, id) in touched {
            let before = self.before.get(&(target, id)).ok_or_else(unsupported)?;
            let table = &self.tables[&target];
            let after = table.read(tx, id).await?;
            let policy = load_table_lifecycle_policy(&mut **tx, target).await?;
            let blocked_columns = table.columns.iter()
                .filter(|column| policy.nonnegative_ledger_columns.contains(&column.physical_name)
                    && negative(&after.values[&column.physical_name]))
                .map(|column| column.display_name.clone()).collect();
            self.changes.push(LedgerTargetChange {
                table_name: table.name.clone(), id, blocked_columns,
                changes: table.changes(id, before, &after, false).changes,
            });
        }
        Ok(())
    }
}

//! Capture the balances that the ordinary update writer is about to change.
//! Read both existing contributions and incoming links so a reversal, a new
//! posting and a transfer all show the affected records before confirmation.
use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::exchange_rates::ConversionEvidence;
use common::proto::kompress::tables_data::{ConversionChange, LedgerTargetChange};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::auth::rbac;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use crate::error::internal;
use crate::ledgers::TouchedTarget;
use crate::table_definition::lifecycle_policy::load_table_lifecycle_policy;
use crate::table_definition::models::companion_role;
use crate::tables_data::row_locks::linked_row_id;
use super::ledger_correction::{Snapshot, Table, negative, unsupported};

pub(super) async fn can_post(
    tx: &mut Transaction<'_, Postgres>, table_id: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (
             SELECT 1 FROM table_definition_ledger_postings posting
             JOIN table_definition_columns source ON source.id = posting.source_column_id
             WHERE source.table_definition_id = $1
         ) OR EXISTS (
             SELECT 1 FROM table_scripts script
             JOIN script_dependencies dependency ON dependency.script_id = script.id
             WHERE script.table_definitions_id = $1 AND dependency.dependency_type = $2
         )",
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
    pub(super) refresh: BTreeSet<(i64, String)>,
    pub(super) conversions: Vec<ConversionChange>,
    pub(super) conversion_proof: Vec<u8>,
}

impl Effects {
    pub(super) fn new(role: &str, profile: &str) -> Self {
        Self {
            role: role.to_owned(), profile: profile.to_owned(), references: Vec::new(),
            tables: BTreeMap::new(), before: BTreeMap::new(), changes: Vec::new(),
            refresh: BTreeSet::new(), conversions: Vec::new(), conversion_proof: Vec::new(),
        }
    }

    pub(super) fn authorize_rates(&self) -> Result<(), Status> {
        rbac::guard::authorize_exchange_rates_for_role(&self.role, &self.profile)
    }

    pub(super) async fn evidence(
        &mut self,
        tx: &mut sqlx::PgConnection,
        id: Option<i64>,
        provisional: bool,
    ) -> Result<Option<ConversionEvidence>, Status> {
        let Some(id) = id else { return Ok(None) };
        let (mut evidence, selection) = crate::modules::exchange_rates::application::review_evidence(
            tx, &self.profile, id,
        ).await?;
        if let Some(table) = evidence.custom_rate_table_definition_id {
            rbac::authorize_catalogue_read_on(tx, &self.role, table).await?;
        }
        if provisional {
            // Preview rolls back the insert. Confirmation allocates its own ID and creation time.
            evidence.evidence_id = 0;
            evidence.evidence_created_at.clear();
        }
        serde_json::to_writer(&mut self.conversion_proof, &selection).map_err(internal)?;
        Ok(Some(evidence))
    }

    pub(super) async fn capture_conversions(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table: &Table,
        id: i64,
        before: &Snapshot,
        after: &Snapshot,
    ) -> Result<(), Status> {
        let links = table.columns.iter()
            .filter(|column| column.generated_role.as_deref() == Some(companion_role::CONVERSION));
        if links.clone().next().is_none() { return Ok(()) }
        let conversions = crate::column_types::conversion::load(&mut **tx, table.id, &table.columns).await?;
        // Pricing and posting have their own proof links, outside the ordinary
        // conversion definitions. Keep binding those results to the review too.
        for column in links.filter(|link| !conversions.iter().any(|column| column.link == link.physical_name)) {
            let old = before.values[&column.physical_name].link_id();
            let new = after.values[&column.physical_name].link_id();
            if old == new { continue }
            let proof = self.evidence(tx, new, true).await?;
            serde_json::to_writer(&mut self.conversion_proof, &(column.id, old, proof)).map_err(internal)?;
        }
        let names = ColumnNames::from_mappings(&table.columns)?;
        for column in conversions {
            let old = before.values[&column.link].link_id();
            let new = after.values[&column.link].link_id();
            let waiting = |row: &Snapshot| {
                row.values[&column.link].is_empty()
                    && matches!(&row.values[&column.amount], Cell::Money(value) if value.currency() != column.target)
            };
            let inputs_changed = [&column.amount, &column.date, &column.rate_mode, &column.rate_date, &column.rate]
                .iter().any(|key| before.values.get(*key) != after.values.get(*key));
            let requested = self.refresh.contains(&(table.id, column.rate_mode.clone()));
            let pending = waiting(after);
            if old == new && !requested && !(inputs_changed && (pending || waiting(before))) {
                continue;
            }
            self.authorize_rates()?;
            if column.inherit_owner_rate {
                let (owner, _) = crate::tables_data::row_locks::owner_link(tx, table.id).await?.ok_or_else(unsupported)?;
                rbac::authorize_catalogue_read_on(tx, &self.role, owner).await?;
            }
            serde_json::to_writer(&mut self.conversion_proof, &(
                table.id, table.revision, id, before.revision, after.revision, &column.amount,
            )).map_err(internal)?;
            let original = self.evidence(tx, old, false).await?;
            let replacement = self.evidence(tx, new, old != new).await?;
            self.conversions.push(ConversionChange {
                table_name: table.name.clone(), id,
                amount_column: names.alias(&column.amount)?.to_owned(),
                rate_group: column.rate_group,
                before: original, after: replacement, waiting: pending,
            });
        }
        Ok(())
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
                 OR EXISTS (SELECT 1 FROM script_dependencies d WHERE d.link_column_id = c.id AND d.dependency_type = 'quantity_effect')
             )",
        ).bind(table_id).fetch_all(&mut **tx).await.map_err(internal)?;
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

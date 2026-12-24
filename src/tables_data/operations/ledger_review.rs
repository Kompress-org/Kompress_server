//! Keep the first snapshot of each record changed by a save or its formulas.
//! Read both existing contributions and incoming links so a reversal, a new
//! posting and a transfer all show the affected records before confirmation.
use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::tables_data::{DuplicateValueChange, RecordFieldKind, OwnerMove, owner_move_preview::RecordChange};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::catalog::shared::table_source;
use crate::error::internal;
use crate::ledgers::TouchedTarget;
use crate::table_definition::lifecycle_policy::load_table_lifecycle_policy;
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
    pub(super) unlocking: bool,
    edited: Option<TouchedTarget>,
    tables: BTreeMap<i64, Table>,
    before: BTreeMap<TouchedTarget, Snapshot>,
    /// Revisions of the records the user may not read.
    hidden: BTreeMap<TouchedTarget, i64>,
    pub(super) required: bool,
    pub(super) owner: Option<OwnerMove>,
    pub(super) touched: BTreeSet<TouchedTarget>,
    pub(super) hidden_records: u32,
    pub(super) changes: Vec<RecordChange>,
    pub(super) labels: BTreeMap<TouchedTarget, Vec<DuplicateValueChange>>,
    pub(super) conversion_proof: Vec<u8>,
}

impl Effects {
    pub(super) fn new(role: &str, edited: Option<TouchedTarget>) -> Self {
        Self {
            role: role.to_owned(), edited, unlocking: false, references: Vec::new(),
            tables: BTreeMap::new(), before: BTreeMap::new(), hidden: BTreeMap::new(), changes: Vec::new(), labels: BTreeMap::new(),
            conversion_proof: Vec::new(), required: false, owner: None, touched: BTreeSet::new(), hidden_records: 0,
        }
    }

    /// False when the user may not read the table. Its records are only counted.
    async fn readable(
        &mut self, tx: &mut Transaction<'_, Postgres>, profile: &str, name: &str, id: i64,
    ) -> Result<bool, Status> {
        if self.tables.contains_key(&id) { return Ok(true) }
        // A copied-field refresh has no place to report hidden records.
        let table = if self.edited.is_some() || self.unlocking {
            match Table::for_edit(tx, &self.role, profile, name).await {
                Err(error) if error.code() == tonic::Code::PermissionDenied => return Ok(false),
                table => table?,
            }
        } else {
            Table::for_review(tx, &self.role, profile, name).await?
        };
        if table.id != id { return Err(unsupported()) }
        self.tables.insert(id, table);
        Ok(true)
    }

    pub(super) async fn followed(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table: &ResolvedTable,
        id: i64,
        revision: i64,
        values: &PhysicalRow<Cell>,
    ) -> Result<(), Status> {
        let target = (table.table_definition_id, id);
        self.touched.insert(target);
        if self.before.contains_key(&target) || self.hidden.contains_key(&target) { return Ok(()) }
        if self.readable(tx, &table.schema_name, &table.table_name, target.0).await? {
            self.before.insert(target, Snapshot::capture(tx, target.0, id, revision, values.clone()).await?);
        } else {
            self.hidden.insert(target, revision);
        }
        Ok(())
    }

    async fn capture_target(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        target: i64,
        id: i64,
    ) -> Result<(), Status> {
        if self.before.contains_key(&(target, id)) || self.hidden.contains_key(&(target, id)) { return Ok(()) }
        let (profile, name): (String, String) = sqlx::query_as(
            "SELECT s.name, t.table_name FROM table_definitions t JOIN schemas s ON s.id = t.schema_id
             WHERE t.id = $1 AND NOT t.deleted",
        ).bind(target).fetch_one(&mut **tx).await.map_err(internal)?;
        if self.readable(tx, &profile, &name, target).await? {
            self.before.insert((target, id), self.tables[&target].read(tx, id).await?);
        } else {
            let source = table_source::load(&mut **tx, target).await?;
            let revision = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT row_revision FROM {} live WHERE id = $1", source.read_sql(),
            ))).bind(id).fetch_one(&mut **tx).await.map_err(internal)?;
            self.hidden.insert((target, id), revision);
        }
        Ok(())
    }

    // A LOOKUP already reads the new value. Use the first amount posted
    // before recalculation, even when the row settled in several steps.
    pub(super) async fn posted(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        amounts: Vec<crate::modules::accounting::posting::AmountChange>,
    ) -> Result<(), Status> {
        for amount in amounts.into_iter().rev() {
            let target = (amount.table, amount.record);
            if self.edited == Some(target) { continue }
            self.touched.insert(target);
            self.capture_target(tx, amount.table, amount.record).await?;
            if let Some(before) = self.before.get_mut(&target) {
                before.values.insert(amount.column, Cell::Money(amount.before));
            }
        }
        Ok(())
    }

    pub(super) async fn capture(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        source: &ResolvedTable,
        row_id: i64,
        values: &PhysicalRow<Cell>,
    ) -> Result<(), Status> {
        let table_id = source.table_definition_id;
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
            self.capture_target(tx, target, id).await?;
        }
        Ok(())
    }

    pub(super) async fn finish(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), Status> {
        for &(target, id) in &self.touched {
            if self.edited == Some((target, id)) { continue }
            if let Some(&revision) = self.hidden.get(&(target, id)) {
                self.references.push((target, id, revision));
                self.hidden_records += 1;
                continue;
            }
            let before = self.before.get(&(target, id)).ok_or_else(unsupported)?;
            self.references.push((target, id, before.revision));
            let table = &self.tables[&target];
            let after = table.read(tx, id).await?;
            let policy = load_table_lifecycle_policy(&mut **tx, target).await?;
            let blocked_columns = table.columns.iter()
                .filter(|column| policy.nonnegative_ledger_columns.contains(&column.physical_name)
                    && negative(after.balance(&column.physical_name)))
                .map(|column| column.display_name.clone()).collect();
            let mut changes = table.changes(tx, id, before, &after, false, &mut self.conversion_proof).await?.changes;
            changes.extend(self.labels.remove(&(target, id)).unwrap_or_default());
            self.changes.push(RecordChange { table_name: table.name.clone(), id, blocked_columns, changes });
        }
        Ok(())
    }
}

pub(super) async fn before_unlock(
    tx: &mut Transaction<'_, Postgres>,
    columns: &BTreeMap<TouchedTarget, BTreeSet<String>>,
    mut renamed: BTreeMap<TouchedTarget, Vec<(String, i64, String, String)>>,
    actor: Option<uuid::Uuid>,
    mut effects: Option<&mut Effects>,
) -> Result<(), Status> {
    use crate::auth::rbac::{self, action};
    use crate::search::{SearchIndexOperation, enqueue_search_index_job};
    use crate::tables_data::row_locks::{self, OwnerChain};
    let mut groups = BTreeMap::<_, BTreeSet<_>>::new();
    for &(table, id) in columns.keys() {
        groups.entry(table).or_default().insert(id);
    }
    let mut levels = Vec::new();
    let mut seen = BTreeSet::new();
    for (table, ids) in groups {
        let source = table_source::load(&mut **tx, table).await?;
        if let Some(effects) = effects.as_deref_mut() {
            rbac::authorize_catalogue_on(tx, &effects.role, table, action::UPDATE).await?;
            for &id in &ids {
                effects.capture_target(tx, table, id).await?;
                effects.touched.insert((table, id));
                let Some(meta) = effects.tables.get(&table) else { continue };
                for (name, target, before, after) in renamed.remove(&(table, id)).unwrap_or_default() {
                    let Some(column) = meta.columns.iter().find(|c| c.physical_name == name) else { continue };
                    if meta.hidden.contains(&column.id) { continue }
                    if let Err(error) = rbac::authorize_catalogue_on(tx, &effects.role, target, action::READ).await {
                        if error.code() == tonic::Code::PermissionDenied { continue }
                        return Err(error);
                    }
                    effects.labels.entry((table, id)).or_default().push(DuplicateValueChange {
                        column: column.display_name.clone(), field_type: RecordFieldKind::Text.into(),
                        before: Some(Cell::Text(before).to_proto()), after: Some(Cell::Text(after).to_proto()),
                        ..Default::default()
                    });
                }
            }
        }
        if source.storage.is_some() {
            let target = crate::catalog::shared::table_resolution::resolve_visible_table(
                &mut **tx, &source.schema, &source.relation,
            ).await?;
            for &id in &ids {
                super::put_table_data::before_server_edit(
                    tx, &target, &source, id, columns[&(table, id)].clone(), actor.unwrap_or_default(),
                ).await?;
            }
        } else {
            let chain = row_locks::guard_owner_chain(tx, table, ids.clone()).await?;
            for (depth, mut level) in chain.levels.into_iter().rev().enumerate() {
                level.rows.retain(|row| seen.insert((level.table_id, row.id)));
                if !level.rows.is_empty() {
                    levels.push((std::cmp::Reverse(depth), level));
                }
            }
        }
        for id in ids {
            enqueue_search_index_job(tx, &source.schema, &source.relation, id, SearchIndexOperation::Upsert)
                .await.map_err(internal)?;
        }
    }
    levels.sort_by_key(|(depth, level)| (*depth, level.table_id));
    let chain = OwnerChain { levels: levels.into_iter().map(|(_, level)| level).collect() };
    super::owned_history::before_changes(tx, &chain, actor.unwrap_or_default(), columns).await
}

//! One queue per save, shared by every row in an import. A contribution
//! belongs to its source row. A new calculation replaces the proposal until
//! its inputs are final, including any upstream balance movements.
//!
//! The order comes from the accepted definitions: rows settle first, then
//! each posting stage reaches its balances and the rows reading them settle
//! again. A setup that was accepted therefore always finishes.
mod live;

pub(super) use live::redact;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::tables_data::AffectedRecord;
use sqlx::{Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::ledger_review::Effects;
use super::write_pipeline::{self, Proposal};
use crate::catalog::shared::table_source::{self, quote};
use crate::error::internal;
use crate::ledgers::{ContributionOrigin, TouchedTarget};
use crate::table_script::flow::{OwnedReader, owned_readers, owner_consumers, posting_stages};
use crate::tables_data::row_locks::{FreezeState, OwnerChain};

type Record = (i64, i64);

pub(crate) async fn repost_pending(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    id: i64,
    effective: &crate::catalog::shared::row_data::PhysicalRow<crate::catalog::shared::cell::Cell>,
    postings: &[crate::ledgers::posting::LedgerPosting],
    waiting: &crate::table_script::waiting::States,
    touched: &mut BTreeSet<TouchedTarget>,
) -> Result<(), Status> {
    Proposal::reconcile_pending(tx, table, id, effective, postings, waiting, touched).await
}

/// Store the formulas of existing rows that were only read live until now.
/// A locked row must not change, so it rejects the whole definition change.
pub(crate) async fn fill(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    tables: &[i64],
) -> Result<(), Status> {
    let mut pending = Pending::default();
    for &table in tables {
        let source = table_source::load(&mut **tx, table).await?;
        let state = if source.storage.is_none() { "freeze_state" } else { "'open'" };
        let rows = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
            "SELECT id, {state} FROM {} WHERE NOT deleted AND ({}) ORDER BY id FOR UPDATE",
            source.physical_relation(), source.scope_predicate(),
        ))).fetch_all(&mut **tx).await.map_err(internal)?;
        for (id, state) in rows {
            if FreezeState::parse(&state)? != FreezeState::Open {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition, "server-calculation-fill-locked",
                    &[("table", source.relation.clone()), ("row", id.to_string())],
                ));
            }
            pending.dirty.insert((table, id));
        }
    }
    Box::pin(pending.finish(tx, profile, None, None)).await?;
    Ok(())
}

#[derive(Default)]
pub(crate) struct Pending {
    pub(super) live: live::Readers,
    owners: BTreeMap<i64, BTreeSet<i64>>,
    readers: BTreeMap<i64, Vec<OwnedReader>>,
    dirty: BTreeSet<Record>,
    proposals: BTreeMap<Record, Proposal>,
    deleted: BTreeSet<Record>,
    result: Changes,
}

#[derive(Default)]
pub(crate) struct Changes {
    pub(super) targets: BTreeSet<TouchedTarget>,
    pub(crate) records: Vec<AffectedRecord>,
}

impl Pending {
    pub(super) fn propose(&mut self, proposal: Option<Proposal>) {
        if let Some(mut proposal) = proposal {
            let key = (proposal.table, proposal.id);
            if let Some(old) = self.proposals.get(&key) {
                proposal.had_pending |= old.had_pending;
            }
            self.proposals.insert(key, proposal);
        }
    }

    pub(super) fn deleted(&mut self, table: i64, row: i64) {
        self.deleted.insert((table, row));
        self.proposals.remove(&(table, row));
        self.dirty.remove(&(table, row));
    }

    pub(crate) fn balances(&mut self, touched: BTreeSet<TouchedTarget>) {
        self.dirty.extend(&touched);
        self.result.targets.extend(touched);
    }

    /// The writer already locked both owner chains, including the old side
    /// of a move. Traverse only stored aggregate consumers. An ancestor may
    /// consume a grandchild directly or read its immediate child's total.
    pub(super) async fn owners(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table: i64,
        chain: Option<&OwnerChain>,
    ) -> Result<(), Status> {
        let Some(chain) = chain else { return Ok(()) };
        let mut sources = vec![table];
        for level in &chain.levels {
            let mut used = false;
            for &source in &sources {
                if !self.owners.contains_key(&source) {
                    self.owners.insert(source, owner_consumers(tx, source).await?);
                }
                if self.owners[&source].contains(&level.table_id) {
                    used = true;
                    break;
                }
            }
            if used {
                self.dirty.extend(level.rows.iter().map(|row| (level.table_id, row.id)));
                sources.push(level.table_id);
            }
        }
        Ok(())
    }

    /// Owned rows calculate with their owner's fields. Only fields that
    /// really changed reach them, and a row that ends up the same is not
    /// written. A row that was locked keeps its linked values until they are
    /// restored. It could not follow, so it refuses the change of its owner.
    pub(super) async fn changed(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        table: i64,
        id: i64,
        columns: &BTreeSet<String>,
    ) -> Result<(), Status> {
        let mut next = vec![(table, vec![id], columns.clone())];
        while let Some((owner, ids, columns)) = next.pop() {
            if !self.readers.contains_key(&owner) {
                self.readers.insert(owner, owned_readers(tx, owner).await?);
            }
            let mut children = BTreeMap::<(i64, String), (BTreeSet<String>, bool)>::new();
            for reader in self.readers[&owner].iter().filter(|reader| columns.contains(&reader.input)) {
                let (shown, calculates) = children.entry((reader.table, reader.owner_link.clone())).or_default();
                shown.extend(reader.output.clone());
                *calculates |= reader.calculates;
            }
            for ((child, link), (shown, calculates)) in children {
                let source = table_source::load(&mut **tx, child).await?;
                let rows = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                    "SELECT id FROM {} WHERE {} = ANY($1) AND NOT deleted AND ({}) ORDER BY id",
                    source.physical_relation(), quote(&link), source.scope_predicate(),
                ))).bind(&ids).fetch_all(&mut **tx).await.map_err(internal)?;
                if rows.is_empty() { continue }
                if calculates && let Some(row) = crate::tables_data::row_locks::first_held(
                    tx, source.schema_id, child, &rows,
                ).await? {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition, "server-calculation-owned-held",
                        &[("table", source.relation.clone()), ("row", row.to_string())],
                    ));
                }
                self.dirty.extend(rows.iter().map(|row| (child, *row)));
                if shown.is_empty() { continue }
                // A shown value changes without a write to its row. Its own
                // readers and a total over it still have to follow.
                if !self.owners.contains_key(&child) {
                    self.owners.insert(child, owner_consumers(tx, child).await?);
                }
                if self.owners[&child].contains(&owner) {
                    self.dirty.extend(ids.iter().map(|id| (owner, *id)));
                }
                next.push((child, rows, shown));
            }
        }
        Ok(())
    }

    pub(crate) async fn finish(
        self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
        actor: Option<Uuid>,
        review: Option<&mut Effects>,
    ) -> Result<Changes, Status> {
        self.settle(tx, profile, actor, review).await.map(|(changes, _)| changes)
    }

    /// A duplicate reviews the final movements of each inserted row. A
    /// parent's proposal can change after the last line joins the new tree.
    pub(super) async fn settle(
        mut self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
        actor: Option<Uuid>,
        mut review: Option<&mut Effects>,
    ) -> Result<(Changes, BTreeMap<Record, Proposal>), Status> {
        let mut order = Order::default();
        let mut posted = BTreeMap::<Record, Posted>::new();
        loop {
            while !self.dirty.is_empty() {
                let tables = self.dirty.iter().map(|key| key.0).collect::<BTreeSet<_>>();
                order.load(tx, &tables).await?;
                let table = order.next(&tables).expect("dirty table");
                for key @ (_, id) in rows_for(&self.dirty, table) {
                    self.dirty.remove(&key);
                    if self.deleted.contains(&key) { continue }
                    if review.is_some() {
                        self.live.before(tx, profile, key, None).await?;
                    }
                    let mut row = Box::pin(write_pipeline::recalculate(
                        tx, profile, table, id, actor, review.as_deref_mut(),
                    )).await?;
                    // The ledger wrote the balance before this calculation.
                    if self.result.targets.contains(&key) {
                        row.changed.extend(row.balances);
                    }
                    if !row.changed.is_empty() {
                        self.owners(tx, table, row.owners.as_ref()).await?;
                        self.changed(tx, table, id, &row.changed).await?;
                    }
                    self.result.records.extend(row.affected);
                    self.propose(row.proposal);
                }
            }
            for (key, proposal) in std::mem::take(&mut self.proposals) {
                order.load_stages(tx, key.0).await?;
                match posted.entry(key) {
                    Entry::Vacant(entry) => { entry.insert(Posted { proposal, next: 0 }); }
                    Entry::Occupied(mut entry) => entry.get_mut().replace(proposal, &order)?,
                }
            }
            let Some(stage) = posted.values().filter_map(|row| row.due(&order)).min() else { break };
            for (_, row) in posted.iter_mut().filter(|(_, row)| row.due(&order) == Some(stage)) {
                if let Some(review) = review.as_deref_mut() {
                    let proposal = &row.proposal;
                    for target in review.capture(tx, proposal.table, proposal.id, &proposal.effective).await? {
                        self.live.before(tx, profile, target, None).await?;
                    }
                }
                let table = row.proposal.table;
                let touched = row.proposal.reconcile(tx, profile, |origin| order.stage(table, origin) == stage).await?;
                row.next = stage + 1;
                self.balances(touched);
            }
        }
        if let Some(review) = review {
            review.unlisted_records = self.live.finish(tx, profile, actor, &mut self.result.records).await?;
        }
        Ok((self.result, posted.into_iter().map(|(key, row)| (key, row.proposal)).collect()))
    }
}

/// The newest calculation of a row and the first stage it has not posted.
struct Posted {
    proposal: Proposal,
    next: i32,
}

impl Posted {
    fn due(&self, order: &Order) -> Option<i32> {
        let table = self.proposal.table;
        self.proposal.origins().map(|origin| order.stage(table, origin)).filter(|stage| *stage >= self.next).min()
    }

    /// Balances only reach later stages of this row. Anything else means the
    /// compiled order does not match the definitions the save has used.
    fn replace(&mut self, mut proposal: Proposal, order: &Order) -> Result<(), Status> {
        let table = proposal.table;
        if !proposal.same_effects(&self.proposal, |origin| order.stage(table, origin) < self.next) {
            return Err(internal(format!("Posting order of table {table} is out of date (row {})", proposal.id)));
        }
        proposal.had_pending |= self.proposal.had_pending;
        self.proposal = proposal;
        Ok(())
    }
}

fn rows_for(rows: &BTreeSet<Record>, table: i64) -> Vec<Record> {
    rows.range((table, i64::MIN)..=(table, i64::MAX)).copied().collect()
}

/// Owned rows settle before the owner that adds them up. Posting stages
/// belong to columns, because two tables may post to each other.
#[derive(Default)]
struct Order {
    owned: BTreeMap<i64, BTreeSet<i64>>,
    stages: BTreeMap<i64, BTreeMap<ContributionOrigin, i32>>,
}

impl Order {
    async fn load(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        tables: &BTreeSet<i64>,
    ) -> Result<(), Status> {
        let missing = tables.iter().filter(|id| !self.owned.contains_key(*id)).copied().collect::<Vec<_>>();
        if tables.len() < 2 || missing.is_empty() { return Ok(()) }
        let edges = sqlx::query_as::<_, (i64, i64)>(
            "WITH RECURSIVE owned(owner, child) AS (
                 SELECT unnest($1::BIGINT[]), unnest($1::BIGINT[])
                 UNION
                 SELECT owned.owner, child.id
                 FROM owned
                 JOIN table_definition_links l ON l.linked_table_id = owned.child
                 JOIN active_table_definitions child ON child.id = l.source_table_id
                 JOIN table_definition_columns c ON c.id = l.column_id
                     AND c.physical_name = child.lifecycle_policy->>'owner_link_column'
             )
             SELECT owner, child FROM owned WHERE owner <> child",
        ).bind(&missing).fetch_all(&mut **tx).await.map_err(internal)?;
        for table in missing {
            self.owned.entry(table).or_default();
        }
        for (owner, child) in edges {
            self.owned.entry(owner).or_default().insert(child);
        }
        Ok(())
    }

    async fn load_stages(&mut self, tx: &mut Transaction<'_, Postgres>, table: i64) -> Result<(), Status> {
        if !self.stages.contains_key(&table) {
            self.stages.insert(table, posting_stages(tx, table).await?);
        }
        Ok(())
    }

    fn stage(&self, table: i64, origin: ContributionOrigin) -> i32 {
        self.stages.get(&table).and_then(|stages| stages.get(&origin)).copied().unwrap_or_default()
    }

    fn next(&self, dirty: &BTreeSet<i64>) -> Option<i64> {
        dirty.iter().find(|table| {
            self.owned.get(*table).is_none_or(|children| children.is_disjoint(dirty))
        }).or(dirty.first()).copied()
    }
}

/// A row may be inserted and then receive its totals in the same import.
pub(crate) fn merged(rows: impl IntoIterator<Item = AffectedRecord>) -> Vec<AffectedRecord> {
    let mut records = BTreeMap::new();
    for row in rows {
        let key = (row.table_name.clone(), row.id);
        let Some(old): Option<&mut AffectedRecord> = records.get_mut(&key) else {
            records.insert(key, row);
            continue;
        };
        old.row_revision = row.row_revision;
        old.field_states = row.field_states;
        // A record listed as a reader does not count its own amounts again.
        old.waiting_amounts = old.waiting_amounts.max(row.waiting_amounts);
        for value in row.changes {
            if let Some(first) = old.changes.iter_mut().find(|c| c.column == value.column) {
                first.after = value.after;
                first.mode_after = value.mode_after;
            } else {
                old.changes.push(value);
            }
        }
        old.changes.retain(|c| c.before != c.after || c.mode_before != c.mode_after);
    }
    records.into_values().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_rows_settle_before_the_owner_that_adds_them_up() {
        let order = Order {
            owned: BTreeMap::from([(1, BTreeSet::from([2, 3])), (2, BTreeSet::from([3]))]),
            ..Default::default()
        };
        assert_eq!(order.next(&BTreeSet::from([1, 2, 3])), Some(3));
        assert_eq!(order.next(&BTreeSet::from([1, 2])), Some(2));
        assert_eq!(order.next(&BTreeSet::from([1])), Some(1));
    }

    #[test]
    fn importing_several_lines_queues_each_owner_only_once() {
        let mut pending = Pending::default();
        for row in [2, 1, 1, 2, 1] {
            pending.dirty.insert((5, row));
        }
        pending.balances(BTreeSet::from([(5, 2), (7, 1)]));
        assert_eq!(rows_for(&pending.dirty, 5), [(5, 1), (5, 2)]);
        pending.deleted(5, 1);
        assert_eq!(rows_for(&pending.dirty, 5), [(5, 2)]);
    }
}

//! One queue per save, shared by every row in an import. A contribution
//! belongs to its source row. A new calculation replaces the proposal until
//! its inputs are final, including any upstream balance movements.
mod live;

pub(super) use live::redact;
use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::tables_data::AffectedRecord;
use sqlx::{Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::ledger_review::Effects;
use super::write_pipeline::{self, Proposal};
use crate::catalog::shared::table_source;
use crate::error::internal;
use crate::ledgers::TouchedTarget;
use crate::table_definition::lifecycle_policy::load_table_lifecycle_policy;
use crate::table_script::flow::owner_consumers;
use crate::tables_data::row_locks::{self, OwnerChain};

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

#[derive(Default)]
pub(crate) struct Pending {
    pub(super) live: live::Readers,
    owners: BTreeMap<i64, BTreeSet<i64>>,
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
        let mut posted = BTreeMap::<Record, Proposal>::new();
        while !self.dirty.is_empty() || !self.proposals.is_empty() {
            let dirty = self.dirty.iter().map(|key| key.0).collect::<BTreeSet<_>>();
            let pending = self.proposals.keys().map(|key| key.0).collect::<BTreeSet<_>>();
            let tables = &dirty | &pending;
            if tables.len() > 1 {
                order.load(tx, &tables).await?;
            }
            let table = match order.next(&dirty, &pending) {
                Some(table) => table,
                None => {
                    let depths = crate::table_script::flow::posting_depths(
                        tx, *tables.first().expect("pending table"),
                    ).await?;
                    *tables.iter().min_by_key(|id| (depths.get(*id).copied().unwrap_or_default(), !dirty.contains(*id)))
                        .expect("pending table")
                }
            };
            if dirty.contains(&table) {
                for key @ (_, id) in rows_for(&self.dirty, table) {
                    self.dirty.remove(&key);
                    if self.deleted.contains(&key) { continue }
                    // A ledger target can itself be an owned line.
                    if self.result.targets.contains(&key) {
                        let policy = load_table_lifecycle_policy(&mut **tx, table).await?;
                        if policy.owner_link_column.is_some() {
                            let source = table_source::load(&mut **tx, table).await?;
                            let owners = row_locks::guard_stored_owners(tx, &source, table, &policy, id).await?;
                            self.owners(tx, table, owners.as_ref()).await?;
                        }
                    }
                    self.live.before(tx, profile, key, None, review.is_some()).await?;
                    let mut cascade = super::rate_cascade::CascadeChanges::default();
                    let work = write_pipeline::Scheduled { review: review.as_deref_mut(), cascade: &mut cascade };
                    let (affected, proposal) = Box::pin(write_pipeline::recalculate(
                        tx, profile, table, id, actor, Some(work),
                    )).await?;
                    self.result.records.extend(affected);
                    self.result.records.extend(cascade.records);
                    for row in cascade.changed {
                        self.live.changed(row);
                    }
                    for child in cascade.proposals {
                        self.propose(Some(child));
                    }
                    self.propose(proposal);
                }
            } else {
                let keys = self.proposals.range((table, i64::MIN)..=(table, i64::MAX))
                    .map(|(key, _)| *key).collect::<Vec<_>>();
                for key in keys {
                    let proposal = self.proposals.remove(&key).expect("pending contribution");
                    // A field-independent reverse edge may change other
                    // formulas on this very row. Its contribution is final.
                    if let Some(previous) = posted.get(&key) {
                        if previous.same_effects(&proposal) { continue }
                        return Err(crate::i18n::status_args(
                            tonic::Code::FailedPrecondition, "server-calculation-cycle",
                            &[("v0", format!("{} #{}", table, proposal.id))],
                        ));
                    }
                    if let Some(review) = review.as_deref_mut() {
                        for target in review.capture(tx, table, proposal.id, &proposal.effective).await? {
                            self.live.before(tx, profile, target, None, true).await?;
                        }
                    }
                    self.balances(proposal.reconcile(tx, profile).await?);
                    posted.insert(key, proposal);
                }
            }
        }
        self.live.finish(tx, profile, actor, &mut self.result.records).await?;
        Ok((self.result, posted))
    }
}

fn rows_for(rows: &BTreeSet<Record>, table: i64) -> Vec<Record> {
    rows.range((table, i64::MIN)..=(table, i64::MAX)).copied().collect()
}

/// A contributing row must settle before a balance it feeds, even when
/// there are several paths to that balance. A direct ownership edge alone
/// needs the stored row but does not need its effects. Prefer evaluating
/// the owner first when only the effects of the child are pending.
#[derive(Default)]
struct Order {
    upstream: BTreeMap<i64, BTreeSet<(i64, bool)>>,
}

impl Order {
    async fn load(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        tables: &BTreeSet<i64>,
    ) -> Result<(), Status> {
        let missing = tables.iter().filter(|id| !self.upstream.contains_key(*id)).copied().collect::<Vec<_>>();
        if missing.is_empty() { return Ok(()) }
        let edges = sqlx::query_as::<_, (i64, i64, bool)>(
            "WITH RECURSIVE edges(input, output, posting) AS (
                 SELECT l.source_table_id, l.linked_table_id, true
                 FROM table_definition_ledger_postings p
                 JOIN table_definition_links l ON l.column_id = p.link_column_id
                 UNION
                 SELECT d.source_table_id, d.target_table_id, true
                 FROM script_dependencies d WHERE d.dependency_type = 'quantity_effect'
                 UNION
                 SELECT l.source_table_id, l.linked_table_id, false
                 FROM active_table_definitions child
                 JOIN table_definition_columns c ON c.table_definition_id = child.id
                     AND c.physical_name = child.lifecycle_policy->>'owner_link_column'
                 JOIN table_definition_links l ON l.column_id = c.id
             ), predecessors(input, output, posting) AS (
                 SELECT input, output, posting FROM edges WHERE output = ANY($1)
                 UNION
                 SELECT e.input, p.output, e.posting
                 FROM predecessors p JOIN edges e ON e.output = p.input
             )
             SELECT input, output, posting FROM predecessors WHERE input <> output",
        ).bind(&missing).fetch_all(&mut **tx).await.map_err(internal)?;
        for table in missing {
            self.upstream.entry(table).or_default();
        }
        for (input, output, posting) in edges {
            self.upstream.entry(output).or_default().insert((input, posting));
        }
        Ok(())
    }

    fn next(&self, dirty: &BTreeSet<i64>, proposals: &BTreeSet<i64>) -> Option<i64> {
        let ready = |table: &&i64| {
            self.upstream.get(*table).into_iter().flatten().all(|(input, posting)| {
                !dirty.contains(input) && (!posting || !proposals.contains(input))
            })
        };
        // Different fields can legitimately connect the same pair of
        // tables in opposite directions. A table cycle is not a field cycle.
        dirty.iter().find(ready).or_else(|| proposals.iter().find(ready)).copied()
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
    fn line_and_owner_contributions_reach_the_balance_before_it_runs() {
        let order = Order {
            upstream: BTreeMap::from([
                (3, BTreeSet::from([(1, false)])),
                (2, BTreeSet::from([(1, true), (3, true)])),
            ]),
        };
        let mut dirty = BTreeSet::from([3]);
        let mut proposals = BTreeSet::from([1]);
        assert_eq!(order.next(&dirty, &proposals), Some(3));
        dirty.remove(&3);
        proposals.insert(3);
        assert_eq!(order.next(&dirty, &proposals), Some(1));
        proposals.remove(&1);
        dirty.insert(2);
        assert_eq!(order.next(&dirty, &proposals), Some(3));
        proposals.remove(&3);
        dirty.insert(2);
        assert_eq!(order.next(&dirty, &proposals), Some(2));
        assert_eq!(dirty.len(), 1);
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

    #[test]
    fn opposite_postings_require_field_order_instead_of_id_order() {
        let order = Order {
            upstream: BTreeMap::from([
                (1, BTreeSet::from([(2, true)])),
                (2, BTreeSet::from([(1, true)])),
            ]),
        };
        assert_eq!(order.next(&BTreeSet::new(), &BTreeSet::from([1, 2])), None);
    }
}

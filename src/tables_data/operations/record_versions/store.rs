//! A row names another record. Only the snapshot selects table versions.
use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use tonic::Status;

use super::{capture::Snapshot, wire};
use crate::error::{data_loss, database, internal};

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
pub(super) struct Address {
    pub table: i64,
    pub row: i64,
    pub variant: Vec<u8>,
}

impl Address {
    pub fn active(table: i64, row: i64) -> Self {
        Self { table, row, variant: Vec::new() }
    }
}

#[derive(Default)]
struct Content {
    name: String,
    rows: BTreeMap<i64, [u8; 32]>,
}

impl Content {
    fn identity(&self, id: i64) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(id.to_be_bytes());
        hash.update(Sha256::digest(self.name.as_bytes()));
        for (&row, digest) in &self.rows {
            hash.update(row.to_be_bytes());
            hash.update(digest);
        }
        hash.finalize().into()
    }
}

// A row-local target list replaces traversal ordinals. Frozen links form
// finite trees of already accepted data. Active references stop at the
// destination address, including back edges and self references.
struct Entry {
    address: Address,
    targets: Vec<Address>,
    evidence: Vec<u8>,
    context: Vec<u8>,
    state: i64,
    revision: i64,
    digest: [u8; 32],
}

fn entry(
    snapshot: &Snapshot,
    index: usize,
    entries: &mut BTreeMap<usize, Entry>,
    pending: &mut BTreeSet<usize>,
) -> Result<(), Status> {
    if entries.contains_key(&index) { return Ok(()) }
    if !pending.insert(index) { return Err(data_loss("Recursive accepted copy")) }
    let mut member = snapshot.member(index)?.clone();
    let mut address = Address::active(member.table_id, member.row_id);
    let targets = bind_targets(&mut member, |ordinal| {
        let i = ordinal as usize;
        let target = snapshot.member(i)?;
        if target.baseline {
            entry(snapshot, i, entries, pending)?;
            Ok(entries[&i].address.clone())
        } else {
            Ok(Address::active(target.table_id, target.row_id))
        }
    })?;
    let state = *snapshot.states.get(index).ok_or_else(|| data_loss("Missing version row state"))?;
    member.label.clear();
    member.field_metadata.clear();
    member.overrides.clear();
    member.captured_at = None;
    // The stream head is immutable evidence. Which streams are expanded
    // depends on this table's role in the named snapshot.
    member.include_movements = false;
    for field in &mut member.fields {
        *field = wire::VersionField { key: field.key, ..Default::default() };
    }
    let context = wire::VersionMember {
        table_id: member.table_id,
        table_name: std::mem::take(&mut member.table_name),
        row_id: member.row_id,
        baseline: member.baseline,
        relations: std::mem::take(&mut member.relations),
        ..Default::default()
    };
    let revision = std::mem::take(&mut member.row_revision);
    member.table_id = 0;
    member.row_id = 0;
    member.baseline = false;
    let evidence = member.encode_to_vec();
    let mut hash = Sha256::new();
    hash.update(state.to_be_bytes());
    // Two accepted copies of identical values can represent distinct
    // revisions. The active row instead gets its revision from the snapshot.
    if context.baseline { hash.update(revision.to_be_bytes()); }
    hash.update(Sha256::digest(&evidence));
    let encoded = context.encode_to_vec();
    hash.update(Sha256::digest(&encoded));
    hash.update(serde_json::to_vec(&targets).map_err(internal)?);
    let digest: [u8; 32] = hash.finalize().into();
    if context.baseline { address.variant = digest.to_vec() }
    pending.remove(&index);
    entries.insert(index, Entry {
        address, targets, evidence, context: encoded, state, revision, digest,
    });
    Ok(())
}

fn bind_targets(
    member: &mut wire::VersionMember,
    mut resolve: impl FnMut(u32) -> Result<Address, Status>,
) -> Result<Vec<Address>, Status> {
    let mut targets = Vec::new();
    let mut relations = Vec::new();
    for mut edge in std::mem::take(&mut member.relations) {
        if edge.incoming { continue }
        let target = resolve(edge.member_index)?;
        edge.member_index = 0;
        // The ordinal refers to the complete (table, row, variant) address.
        // Only a reader with a snapshot can fill in the wire version id.
        edge.table_version_id = 0;
        edge.row_id = target.row;
        // An automatic LOOKUP baseline is observed at snapshot time.
        if target.variant.is_empty() { edge.captured_at = None }
        relations.push((target, edge.encode_to_vec(), edge));
    }
    relations.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    for (target, _, mut edge) in relations {
        edge.member_index = targets.len() as u32;
        targets.push(target);
        member.relations.push(edge);
    }
    for calculation in &mut member.calculations {
        let mut inputs = calculation.contributor_indices.drain(..)
            .map(&mut resolve).collect::<Result<Vec<_>, _>>()?;
        inputs.sort();
        for input in inputs {
            calculation.contributor_indices.push(targets.len() as u32);
            targets.push(input);
        }
    }
    Ok(targets)
}

// These targets can point back to a table that merely references this
// row. Binding them in the table itself would create false dependencies
// and make the first trigger decide every later snapshot's evidence.
pub(super) fn apply(
    member: &mut wire::VersionMember,
    mut details: wire::VersionMember,
    offset: u32,
) -> Result<(), Status> {
    member.postings = details.postings;
    for edge in &mut details.relations {
        edge.member_index += offset;
    }
    member.relations.extend(details.relations);
    for related in details.calculations {
        let calculation = member.calculations.iter_mut().find(|c| c.key == related.key)
            .ok_or_else(|| data_loss("Unknown historical calculation"))?;
        calculation.contributor_indices.extend(related.contributor_indices.into_iter().map(|i| i + offset));
    }
    Ok(())
}

impl Snapshot {
    fn member(&self, index: usize) -> Result<&wire::VersionMember, Status> {
        let row = self.graph.members.get(index).ok_or_else(|| data_loss("Unknown version row"))?;
        if !self.tables.contains_key(&row.table_id) {
            return Err(data_loss("Unknown version table"));
        }
        Ok(row)
    }

    async fn persist_contexts(
        &self,
        conn: &mut PgConnection,
        snapshot: i64,
    ) -> Result<(), Status> {
        for (page, rows) in self.graph.members.chunks(512).enumerate() {
            let mut tables = Vec::new();
            let mut ids = Vec::new();
            let mut contexts = Vec::new();
            let mut bindings = Vec::new();
            let mut revisions = Vec::new();
            for (offset, member) in rows.iter().enumerate() {
                if member.baseline { continue }
                let index = (page * 512 + offset) as u32;
                let mut details = self.supplements.get(&index).cloned().unwrap_or_default();
                let targets = bind_targets(&mut details, |ordinal| {
                    let row = self.member(ordinal as usize)?;
                    if row.baseline { return Err(data_loss("Expected active evidence target")) }
                    Ok(Address::active(row.table_id, row.row_id))
                })?;
                tables.push(member.table_id);
                ids.push(member.row_id);
                revisions.push(member.row_revision);
                contexts.push(details.encode_to_vec());
                bindings.push(serde_json::to_value(targets).map_err(internal)?);
            }
            // Every active binding came from a graph ordinal. Verify every
            // such row against the selected version, including reused ones.
            let matched = sqlx::query_scalar::<_, i64>(
                "WITH input AS (
                     SELECT i.*, m.row_revision AS base_revision
                     FROM unnest($2::bigint[], $3::bigint[], $4::bigint[], $5::bytea[], $6::jsonb[])
                         AS i(table_id, row_id, revision, details, targets)
                     JOIN record_version_tables_map t ON t.snapshot_id = $1 AND t.table_id = i.table_id
                     JOIN record_version_members m ON m.table_version_id = t.table_version_id AND m.row_id = i.row_id
                 ), saved AS (
                     INSERT INTO record_version_contexts (snapshot_id, table_id, row_id, row_revision, details, targets)
                     SELECT $1, table_id, row_id, revision, details, targets FROM input
                     WHERE details <> ''::bytea OR revision <> base_revision
                 )
                 SELECT COUNT(*) FROM input",
            ).bind(snapshot).bind(tables).bind(&ids).bind(revisions).bind(contexts).bind(bindings)
                .fetch_one(&mut *conn).await.map_err(database)?;
            if matched != ids.len() as i64 { return Err(data_loss("Incomplete table version selection")) }
        }
        Ok(())
    }

    // Keep only one batch of encoded contexts at a time. Frozen
    // descendants are emitted alongside the rows that point to them.
    fn entries(
        &self,
        start: usize,
        include: impl Fn(i64) -> bool,
    ) -> Result<BTreeMap<usize, Entry>, Status> {
        let mut entries = BTreeMap::new();
        let mut pending = BTreeSet::new();
        for index in start..(start + 512).min(self.graph.members.len()) {
            let member = &self.graph.members[index];
            if !member.baseline && include(member.table_id) {
                entry(self, index, &mut entries, &mut pending)?;
            }
        }
        Ok(entries)
    }

    fn contents(&self) -> Result<BTreeMap<i64, Content>, Status> {
        let mut local = self.tables.iter().map(|(&id, name)| {
            (id, Content { name: name.clone(), ..Default::default() })
        }).collect::<BTreeMap<_, _>>();
        for start in (0..self.graph.members.len()).step_by(512) {
            for row in self.entries(start, |_| true)?.into_values() {
                if !row.address.variant.is_empty() { continue }
                let table = local.get_mut(&row.address.table).ok_or_else(|| data_loss("Unknown version table"))?;
                if table.rows.insert(row.address.row, row.digest).is_some() {
                    return Err(data_loss("Duplicate version row"));
                }
            }
        }
        Ok(local)
    }

    pub(super) async fn persist(self, conn: &mut PgConnection, scope: i64, snapshot: i64) -> Result<(), Status> {
        let local = self.contents()?;
        let expanded = self.graph.members.iter().filter(|m| m.include_movements)
            .map(|m| m.table_id).collect::<BTreeSet<_>>();
        let mut created = BTreeSet::new();
        for (&id, name) in &self.tables {
            let digest = local[&id].identity(id);
            let existing = sqlx::query_scalar::<_, i64>(
                "SELECT id FROM record_table_versions WHERE schema_id = $1 AND table_id = $2 AND fingerprint = $3",
            ).bind(scope).bind(id).bind(&digest[..]).fetch_optional(&mut *conn).await.map_err(database)?;
            let version = match existing {
                Some(version) => version,
                None => {
                    let version = sqlx::query_scalar::<_, i64>(
                        "INSERT INTO record_table_versions (schema_id, table_id, table_name, number, fingerprint, row_count)
                         SELECT $1, $2, $3, COALESCE(MAX(number), 0) + 1, $4, $5
                         FROM record_table_versions WHERE schema_id = $1 AND table_id = $2
                         ON CONFLICT DO NOTHING RETURNING id",
                    ).bind(scope).bind(id).bind(name).bind(&digest[..]).bind(local[&id].rows.len() as i64)
                        .fetch_optional(&mut *conn).await.map_err(database)?
                        .ok_or_else(|| Status::aborted("Concurrent table version"))?;
                    created.insert(id);
                    version
                }
            };
            sqlx::query(
                "INSERT INTO record_version_tables_map (snapshot_id, table_id, table_version_id, include_movements)
                 VALUES ($1, $2, $3, $4)",
            ).bind(snapshot).bind(id).bind(version).bind(expanded.contains(&id))
                .execute(&mut *conn).await.map_err(database)?;
        }
        for start in (0..self.graph.members.len()).step_by(512) {
            if created.is_empty() { break }
            let entries = self.entries(start, |id| created.contains(&id))?;
            let rows = entries.values().collect::<Vec<_>>();
            for batch in rows.chunks(512) {
                write(conn, scope, snapshot, batch).await?;
            }
        }
        self.persist_contexts(conn, snapshot).await
    }
}

async fn write(conn: &mut PgConnection, scope: i64, snapshot: i64, rows: &[&Entry]) -> Result<(), Status> {
    let evidence = rows.iter().map(|e| e.evidence.as_slice()).collect::<Vec<_>>();
    sqlx::query(
        "INSERT INTO record_version_evidence (fingerprint, evidence)
         SELECT DISTINCT sha256(data), data FROM unnest($1::bytea[]) AS items(data)
         ORDER BY 1 ON CONFLICT DO NOTHING",
    ).bind(&evidence).execute(&mut *conn).await.map_err(database)?;
    let matched = sqlx::query_scalar::<_, i64>(
        "WITH input AS (
             SELECT i.*, e.id AS evidence_id, t.table_version_id
             FROM unnest($1::bigint[], $2::bigint[], $3::bytea[], $4::bigint[], $5::bytea[], $6::bytea[], $7::jsonb[], $8::bigint[])
                 AS i(table_id, row_id, variant, state, data, context, targets, revision)
             JOIN record_version_evidence e ON e.fingerprint = sha256(i.data) AND e.evidence = i.data
             JOIN record_version_tables_map t ON t.snapshot_id = $9 AND t.table_id = i.table_id
         ), saved AS (
             INSERT INTO record_version_members (table_version_id, row_id, state_id, evidence_id, context, targets, row_revision)
             SELECT table_version_id, row_id, state, evidence_id, context, targets, revision FROM input
             WHERE variant = ''::bytea
         ), copies AS (
             INSERT INTO record_version_copies (schema_id, table_id, row_id, variant, state_id, evidence_id, context, targets, row_revision)
             SELECT $10, table_id, row_id, variant, state, evidence_id, context, targets, revision FROM input
             WHERE variant <> ''::bytea ORDER BY table_id, row_id, variant ON CONFLICT DO NOTHING
         )
         SELECT COUNT(*) FROM input",
    )
    .bind(rows.iter().map(|e| e.address.table).collect::<Vec<_>>())
    .bind(rows.iter().map(|e| e.address.row).collect::<Vec<_>>())
    .bind(rows.iter().map(|e| e.address.variant.as_slice()).collect::<Vec<_>>())
    .bind(rows.iter().map(|e| e.state).collect::<Vec<_>>())
    .bind(&evidence)
    .bind(rows.iter().map(|e| e.context.as_slice()).collect::<Vec<_>>())
    .bind(rows.iter().map(|e| serde_json::to_value(&e.targets)).collect::<Result<Vec<_>, _>>().map_err(internal)?)
    .bind(rows.iter().map(|e| e.revision).collect::<Vec<_>>())
    .bind(snapshot).bind(scope)
    .fetch_one(conn).await.map_err(database)?;
    if matched != rows.len() as i64 { return Err(data_loss("Incomplete table version evidence")) }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cycle() -> Snapshot {
        let row = |table_id, row_id, member_index| wire::VersionMember {
            table_id, row_id,
            relations: vec![wire::VersionRelation { member_index, ..Default::default() }],
            ..Default::default()
        };
        Snapshot {
            graph: wire::RecordVersionGraph {
                members: vec![row(1, 11, 1), row(2, 22, 0)], ..Default::default()
            },
            states: vec![101, 202],
            tables: BTreeMap::from([(1, "A".into()), (2, "B".into())]),
            supplements: BTreeMap::new(),
        }
    }

    #[test]
    fn only_the_edited_table_changes_version_in_a_cycle() {
        let mut snapshot = cycle();
        let original = snapshot.contents().unwrap();
        let rows = snapshot.entries(0, |id| id == 1).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[&0].targets, [Address::active(2, 22)]);
        let stored = wire::VersionMember::decode(rows[&0].context.as_slice()).unwrap();
        assert_eq!(stored.relations[0].table_version_id, 0);
        snapshot.states[1] = 203;
        let changed = snapshot.contents().unwrap();
        assert_eq!(changed[&1].identity(1), original[&1].identity(1));
        assert_ne!(changed[&2].identity(2), original[&2].identity(2));
        snapshot.states[1] = 202;
        snapshot.graph.members[1].row_revision += 1;
        assert_eq!(snapshot.contents().unwrap()[&2].identity(2), original[&2].identity(2));
    }

    #[test]
    fn capture_rejects_missing_link_tables_and_rows() {
        let mut snapshot = cycle();
        snapshot.tables.remove(&2);
        assert!(snapshot.contents().is_err());
        let mut snapshot = cycle();
        snapshot.graph.members[0].relations[0].member_index = 2;
        assert!(snapshot.contents().is_err());
    }
}

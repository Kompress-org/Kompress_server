//! Allocate all table versions before binding references. A cycle has a
//! finite identity: its reachable set of sorted local content digests.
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
    pub version: i64,
    pub row: i64,
    pub variant: Vec<u8>,
}

impl Address {
    pub fn active(version: i64, row: i64) -> Self {
        Self { version, row, variant: Vec::new() }
    }
}

#[derive(Default)]
struct Content {
    name: String,
    rows: BTreeMap<i64, [u8; 32]>,
    dependencies: BTreeSet<i64>,
}

fn identities(local: &BTreeMap<i64, Content>) -> BTreeMap<i64, [u8; 32]> {
    let mut digests = BTreeMap::new();
    for (&id, table) in local {
        let mut hash = Sha256::new();
        hash.update(id.to_be_bytes());
        hash.update(Sha256::digest(table.name.as_bytes()));
        for (&row, digest) in &table.rows {
            hash.update(row.to_be_bytes());
            hash.update(digest);
        }
        digests.insert(id, hash.finalize());
    }
    let mut identities = BTreeMap::new();
    for &root in local.keys() {
        let mut pending = vec![root];
        let mut reachable = BTreeSet::new();
        while let Some(table) = pending.pop() {
            if reachable.insert(table) {
                pending.extend(&local[&table].dependencies);
            }
        }
        let mut hash = Sha256::new();
        for table in reachable {
            hash.update(&digests[&table]);
        }
        identities.insert(root, hash.finalize().into());
    }
    identities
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
    dependencies: BTreeSet<i64>,
}

fn entry(
    snapshot: &Snapshot,
    index: usize,
    versions: Option<&BTreeMap<i64, i64>>,
    entries: &mut BTreeMap<usize, Entry>,
    pending: &mut BTreeSet<usize>,
) -> Result<(), Status> {
    if entries.contains_key(&index) { return Ok(()) }
    if !pending.insert(index) { return Err(data_loss("Recursive accepted copy")) }
    let mut member = snapshot.graph.members[index].clone();
    let version = |table| versions.map_or(table, |ids| ids[&table]);
    let mut address = Address::active(version(member.table_id), member.row_id);
    let mut dependencies = BTreeSet::new();
    let mut resolve = |ordinal: u32| -> Result<Address, Status> {
        let i = ordinal as usize;
        let target = &snapshot.graph.members[i];
        dependencies.insert(target.table_id);
        if target.baseline {
            entry(snapshot, i, versions, entries, pending)?;
            dependencies.extend(&entries[&i].dependencies);
            Ok(entries[&i].address.clone())
        } else {
            Ok(Address::active(version(target.table_id), target.row_id))
        }
    };
    let mut targets = Vec::new();
    let mut relations = Vec::new();
    for mut edge in std::mem::take(&mut member.relations) {
        if edge.incoming { continue }
        let target = resolve(edge.member_index)?;
        edge.member_index = 0;
        edge.table_version_id = target.version;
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
    let state = snapshot.states[index];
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
    hash.update(Sha256::digest(context.encode_to_vec()));
    hash.update(serde_json::to_vec(&targets).map_err(internal)?);
    let digest: [u8; 32] = hash.finalize().into();
    if context.baseline { address.variant = digest.to_vec() }
    pending.remove(&index);
    entries.insert(index, Entry {
        address, targets, evidence, context: context.encode_to_vec(), state, revision, digest, dependencies,
    });
    Ok(())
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
    async fn persist_contexts(
        &self,
        conn: &mut PgConnection,
        snapshot: i64,
        versions: &BTreeMap<i64, i64>,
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
                let mut targets = Vec::new();
                let resolve = |index: u32| {
                    let row = &self.graph.members[index as usize];
                    Address::active(versions[&row.table_id], row.row_id)
                };
                for edge in &mut details.relations {
                    let target = resolve(edge.member_index);
                    edge.member_index = targets.len() as u32;
                    edge.table_version_id = target.version;
                    edge.row_id = target.row;
                    targets.push(target);
                }
                for calculation in &mut details.calculations {
                    let mut inputs = calculation.contributor_indices.drain(..).map(resolve).collect::<Vec<_>>();
                    inputs.sort();
                    for input in inputs {
                        calculation.contributor_indices.push(targets.len() as u32);
                        targets.push(input);
                    }
                }
                tables.push(versions[&member.table_id]);
                ids.push(member.row_id);
                revisions.push(member.row_revision);
                contexts.push(details.encode_to_vec());
                bindings.push(serde_json::to_value(targets).map_err(internal)?);
            }
            sqlx::query(
                "INSERT INTO record_version_contexts (snapshot_id, table_version_id, row_id, row_revision, details, targets)
                 SELECT $1, i.* FROM unnest($2::bigint[], $3::bigint[], $4::bigint[], $5::bytea[], $6::jsonb[])
                     AS i(version, row_id, revision, details, targets)
                 JOIN record_version_members m ON m.table_version_id = i.version AND m.row_id = i.row_id AND m.variant = ''::bytea
                 WHERE i.details <> ''::bytea OR i.revision <> m.row_revision",
            ).bind(snapshot).bind(tables).bind(ids).bind(revisions).bind(contexts).bind(bindings)
                .execute(&mut *conn).await.map_err(database)?;
        }
        Ok(())
    }

    // Keep only one batch of encoded contexts at a time. Frozen
    // descendants are emitted alongside the rows that point to them.
    fn entries(
        &self,
        start: usize,
        versions: Option<&BTreeMap<i64, i64>>,
    ) -> Result<BTreeMap<usize, Entry>, Status> {
        let mut entries = BTreeMap::new();
        let mut pending = BTreeSet::new();
        for index in start..(start + 512).min(self.graph.members.len()) {
            if !self.graph.members[index].baseline {
                entry(self, index, versions, &mut entries, &mut pending)?;
            }
        }
        Ok(entries)
    }

    pub(super) async fn persist(self, conn: &mut PgConnection, scope: i64, snapshot: i64) -> Result<(), Status> {
        let mut local = self.tables.iter().map(|(&id, name)| {
            (id, Content { name: name.clone(), ..Default::default() })
        }).collect::<BTreeMap<_, _>>();
        let batches = (0..self.graph.members.len()).step_by(512);
        for start in batches.clone() {
            for row in self.entries(start, None)?.into_values() {
                if !row.address.variant.is_empty() { continue }
                let table = local.get_mut(&row.address.version).ok_or_else(|| data_loss("Unknown version table"))?;
                if table.rows.insert(row.address.row, row.digest).is_some() {
                    return Err(data_loss("Duplicate version row"));
                }
                table.dependencies.extend(row.dependencies);
            }
        }
        let fingerprints = identities(&local);
        let expanded = self.graph.members.iter().filter(|m| m.include_movements)
            .map(|m| m.table_id).collect::<BTreeSet<_>>();
        let mut versions = BTreeMap::new();
        let mut created = BTreeSet::new();
        for (&id, name) in &self.tables {
            let digest = fingerprints[&id];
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
                    created.insert(version);
                    version
                }
            };
            versions.insert(id, version);
            sqlx::query(
                "INSERT INTO record_version_tables_map (snapshot_id, table_id, table_version_id, include_movements)
                 VALUES ($1, $2, $3, $4)",
            ).bind(snapshot).bind(id).bind(version).bind(expanded.contains(&id))
                .execute(&mut *conn).await.map_err(database)?;
        }
        for start in batches {
            if created.is_empty() { break }
            let entries = self.entries(start, Some(&versions))?;
            let rows = entries.values()
                .filter(|e| created.contains(&e.address.version) || !e.address.variant.is_empty())
                .collect::<Vec<_>>();
            for batch in rows.chunks(512) {
                write(conn, batch).await?;
            }
        }
        self.persist_contexts(conn, snapshot, &versions).await
    }
}

async fn write(conn: &mut PgConnection, rows: &[&Entry]) -> Result<(), Status> {
    let evidence = rows.iter().map(|e| e.evidence.as_slice()).collect::<Vec<_>>();
    sqlx::query(
        "INSERT INTO record_version_evidence (fingerprint, evidence)
         SELECT DISTINCT sha256(data), data FROM unnest($1::bytea[]) AS items(data)
         ORDER BY 1 ON CONFLICT DO NOTHING",
    ).bind(&evidence).execute(&mut *conn).await.map_err(database)?;
    let matched = sqlx::query_scalar::<_, i64>(
        "WITH input AS (
             SELECT i.*, e.id AS evidence_id
             FROM unnest($1::bigint[], $2::bigint[], $3::bytea[], $4::bigint[], $5::bytea[], $6::bytea[], $7::jsonb[], $8::bigint[])
                 AS i(version, row_id, variant, state, data, context, targets, revision)
             JOIN record_version_evidence e ON e.fingerprint = sha256(i.data) AND e.evidence = i.data
         ), saved AS (
             INSERT INTO record_version_members (table_version_id, row_id, variant, state_id, evidence_id, context, targets, row_revision)
             SELECT version, row_id, variant, state, evidence_id, context, targets, revision FROM input
             ORDER BY version, row_id, variant ON CONFLICT DO NOTHING
         )
         SELECT COUNT(*) FROM input",
    )
    .bind(rows.iter().map(|e| e.address.version).collect::<Vec<_>>())
    .bind(rows.iter().map(|e| e.address.row).collect::<Vec<_>>())
    .bind(rows.iter().map(|e| e.address.variant.as_slice()).collect::<Vec<_>>())
    .bind(rows.iter().map(|e| e.state).collect::<Vec<_>>())
    .bind(&evidence)
    .bind(rows.iter().map(|e| e.context.as_slice()).collect::<Vec<_>>())
    .bind(rows.iter().map(|e| serde_json::to_value(&e.targets)).collect::<Result<Vec<_>, _>>().map_err(internal)?)
    .bind(rows.iter().map(|e| e.revision).collect::<Vec<_>>())
    .fetch_one(conn).await.map_err(database)?;
    if matched != rows.len() as i64 { return Err(data_loss("Incomplete table version evidence")) }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cyclic_dependencies_change_together_and_ignore_unrelated_tables() {
        let mut local = BTreeMap::from([
            (1, Content { dependencies: BTreeSet::from([2]), ..Default::default() }),
            (2, Content { dependencies: BTreeSet::from([1, 3]), ..Default::default() }),
            (3, Content::default()),
            (4, Content::default()),
        ]);
        let original = identities(&local)[&1];
        assert_eq!(identities(&local)[&2], original);
        local.get_mut(&4).unwrap().rows.insert(11, [4; 32]);
        assert_eq!(identities(&local)[&1], original);
        local.get_mut(&3).unwrap().rows.insert(42, [5; 32]);
        assert_ne!(identities(&local)[&1], original);
        assert_eq!(identities(&local)[&1], identities(&local)[&2]);
        local.get_mut(&3).unwrap().rows.clear();
        assert_eq!(identities(&local)[&1], original);
        local.get_mut(&3).unwrap().name = "renamed".to_owned();
        assert_ne!(identities(&local)[&1], original);
    }
}

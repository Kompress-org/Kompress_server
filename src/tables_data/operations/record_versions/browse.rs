//! Every read starts from an authorized named capture. A table version id
//! alone never grants access, even if a global table participates.
use std::collections::{BTreeSet, HashMap, HashSet};

use prost::Message;
use sqlx::{PgConnection, PgPool};
use tonic::Status;

use super::{Header, capture::{self, MAX_GRAPH_BYTES}, missing, require_data_scope, store::Address, wire};
use crate::error::{data_loss, database};
use crate::tables_data::operations::link_positions;

const MAX_RELATION_PATH: usize = 64;

struct View {
    scope: i64,
    header: Header,
    selected: Option<i64>,
    expanded: HashSet<i64>,
    tables: Vec<wire::VersionTable>,
}

impl View {
    async fn load(
        conn: &mut PgConnection,
        role: &str,
        table: i64,
        input: &wire::GetRecordVersionRequest,
    ) -> Result<Self, Status> {
        let scope = require_data_scope(&mut *conn, &input.profile_name).await?;
        let selected = super::selected_row(input.id)?;
        let header = sqlx::query_as::<_, Header>(
            "SELECT id, number, name, created_at, actor_name, root_table_name, table_id, row_id, member_tables
             FROM record_versions WHERE schema_id = $1 AND id = $4 AND EXISTS (
                 SELECT 1 FROM record_version_tables_map t
                 WHERE t.snapshot_id = $4 AND t.table_id = $2 AND ($3::bigint IS NULL OR EXISTS (
                     SELECT 1 FROM record_version_members m
                     WHERE m.table_version_id = t.table_version_id AND m.row_id = $3
                 ))
             )",
        ).bind(scope).bind(table).bind(selected).bind(input.snapshot_id)
            .fetch_optional(&mut *conn).await.map_err(database)?.ok_or_else(missing)?;
        header.authorize(conn, role).await?;
        let rows = sqlx::query_as::<_, (i64, String, i64, i64, i64, bool)>(
            "SELECT v.table_id, v.table_name, v.id, v.number, v.row_count, t.include_movements
             FROM record_version_tables_map t JOIN record_table_versions v ON v.id = t.table_version_id
             WHERE t.snapshot_id = $1 AND v.schema_id = $2 AND v.table_id = t.table_id ORDER BY v.table_id",
        ).bind(header.id).bind(scope).fetch_all(conn).await.map_err(database)?;
        if !rows.iter().map(|r| r.0).eq(header.member_tables.iter().copied()) {
            return Err(data_loss("Incomplete table version selection"));
        }
        let expanded = rows.iter().filter(|r| r.5).map(|r| r.0).collect();
        let tables = rows.into_iter().map(|(table_id, table_name, table_version_id, number, row_count, _)| {
            wire::VersionTable { table_id, table_name, table_version_id, number, row_count }
        }).collect();
        Ok(Self { scope, header, selected, expanded, tables })
    }

    fn version(&self, table: i64) -> Result<i64, Status> {
        self.tables.iter().find(|t| t.table_id == table).map(|t| t.table_version_id).ok_or_else(missing)
    }

    fn table(&self, version: i64) -> Result<i64, Status> {
        self.tables.iter().find(|t| t.table_version_id == version).map(|t| t.table_id).ok_or_else(missing)
    }
}

#[derive(sqlx::FromRow)]
struct Stored {
    table_version_id: i64,
    row_id: i64,
    variant: Vec<u8>,
    row_revision: i64,
    table_definition_id: i64,
    content: serde_json::Value,
    context: Vec<u8>,
    evidence: Vec<u8>,
    targets: sqlx::types::Json<Vec<Address>>,
    extra: Option<Vec<u8>>,
    extra_targets: Option<sqlx::types::Json<Vec<Address>>>,
}

impl Stored {
    fn decode(self, view: &View) -> Result<(wire::VersionMember, Vec<Address>), Status> {
        let mut member = wire::VersionMember::decode(self.context.as_slice()).map_err(data_loss)?;
        if member.table_id != self.table_definition_id || member.row_id != self.row_id
            || member.table_id != view.table(self.table_version_id)? || member.baseline == self.variant.is_empty()
        {
            return Err(data_loss("Incorrect table version member"));
        }
        member.table_version_id = self.table_version_id;
        member.row_revision = self.row_revision;
        if !member.baseline {
            member.captured_at = Some(wire::record_timestamp(view.header.created_at.to_jiff()));
        }
        let position = link_positions::decode_state(member.table_id, member.row_id, self.content)?;
        let details = wire::VersionMember::decode(self.evidence.as_slice()).map_err(data_loss)?;
        let visible = details.fields.iter().map(|field| field.key).collect::<HashSet<_>>();
        for cell in position.cells.values().filter(|cell| visible.contains(&cell.id)) {
            capture::append_field(&mut member, cell);
        }
        if member.fields.len() != details.fields.len() {
            return Err(data_loss("Incomplete table version fields"));
        }
        member.label = position.label.unwrap_or_default();
        member.calculations = details.calculations;
        member.movements = details.movements;
        member.postings = details.postings;
        member.include_movements = !member.baseline && view.expanded.contains(&member.table_id);
        let mut targets = self.targets.0;
        if let (Some(extra), Some(bindings)) = (self.extra, self.extra_targets) {
            let details = wire::VersionMember::decode(extra.as_slice()).map_err(data_loss)?;
            super::store::apply(&mut member, details, targets.len() as u32)?;
            targets.extend(bindings.0);
        }
        for edge in &mut member.relations {
            if edge.table_version_id != 0 { return Err(data_loss("Unexpected stored table version")) }
            let target = targets.get(edge.member_index as usize).ok_or_else(|| data_loss("Missing version binding"))?;
            edge.table_version_id = view.version(target.table)?;
        }
        Ok((member, targets))
    }
}

fn oversized() -> Status {
    crate::i18n::status(tonic::Code::ResourceExhausted, "server-version-limit")
}

fn preview(mut member: wire::VersionMember) -> wire::VersionMember {
    member.relations.clear();
    member.calculations.clear();
    member.movements.clear();
    member.postings.clear();
    member.include_movements = false;
    member
}

pub(crate) async fn page(
    db: &PgPool,
    role: &str,
    table: i64,
    input: wire::GetVersionRowsRequest,
) -> Result<wire::VersionRows, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let view = View::load(&mut tx, role, table, input.version.as_ref().ok_or_else(missing)?).await?;
    view.table(input.table_version_id)?;
    let limit = if input.limit == 0 { 50 } else { input.limit.min(200) } as usize;
    previews(&mut tx, &view, input.table_version_id, input.start_row_id, limit).await
}

async fn previews(
    conn: &mut PgConnection,
    view: &View,
    version: i64,
    start: Option<i64>,
    limit: usize,
) -> Result<wire::VersionRows, Status> {
    let rows = sqlx::query_as::<_, Stored>(
        "SELECT m.table_version_id, m.row_id, ''::bytea AS variant, s.table_definition_id, s.content, m.context, e.evidence, m.targets,
                COALESCE(c.row_revision, m.row_revision) AS row_revision, NULL::bytea AS extra, NULL::jsonb AS extra_targets
         FROM record_version_members m
         JOIN record_version_tables_map t ON t.snapshot_id = $4 AND t.table_version_id = m.table_version_id
         LEFT JOIN record_version_contexts c ON c.snapshot_id = t.snapshot_id AND c.table_id = t.table_id AND c.row_id = m.row_id
         JOIN record_states s ON s.id = m.state_id AND s.row_id = m.row_id
         JOIN record_version_evidence e ON e.id = m.evidence_id
         WHERE m.table_version_id = $1 AND m.row_id >= $2 ORDER BY m.row_id LIMIT $3",
    ).bind(version).bind(start.unwrap_or(i64::MIN)).bind(limit as i64 + 1).bind(view.header.id)
        .fetch_all(conn).await.map_err(database)?;
    let mut page = wire::VersionRows::default();
    let mut bytes = 0;
    for row in rows {
        let mut preview = preview(row.decode(view)?.0);
        // Keep the cursor usable even if one row cannot fit by itself.
        if preview.encoded_len() + 32 > MAX_GRAPH_BYTES {
            preview = wire::VersionMember {
                table_id: preview.table_id, table_version_id: version,
                row_id: preview.row_id, deferred: true, ..Default::default()
            };
        }
        bytes += preview.encoded_len();
        if page.rows.len() == limit || (!page.rows.is_empty() && bytes > 3 * 1024 * 1024) {
            page.next_row_id = Some(preview.row_id);
            break;
        }
        page.rows.push(preview);
    }
    if page.encoded_len() > MAX_GRAPH_BYTES { return Err(oversized()) }
    Ok(page)
}

pub(crate) async fn open(
    db: &PgPool,
    role: &str,
    table: i64,
    input: wire::GetRecordVersionRequest,
) -> Result<wire::RecordVersionGraph, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let view = View::load(&mut tx, role, table, &input).await?;
    let root = Address::active(view.header.table_id, view.header.row_id);
    let selected = match view.selected {
        Some(id) => Address::active(table, id),
        None => root.clone(),
    };
    let tables = view.tables.clone();
    match graph(&mut tx, view, root, selected, &[]).await {
        Err(status) if status.code() == tonic::Code::ResourceExhausted => {
            let overview = wire::RecordVersionGraph { tables, overview_too_large: true, ..Default::default() };
            if overview.encoded_len() > MAX_GRAPH_BYTES { return Err(status) }
            Ok(overview)
        }
        result => result,
    }
}

pub(crate) async fn row(
    db: &PgPool,
    role: &str,
    table: i64,
    input: wire::GetVersionRowRequest,
) -> Result<wire::RecordVersionGraph, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let view = View::load(&mut tx, role, table, input.version.as_ref().ok_or_else(missing)?).await?;
    let origin = view.table(input.table_version_id)?;
    if input.row_id < 1 { return Err(missing()) }
    if input.relation_path.len() > MAX_RELATION_PATH { return Err(oversized()) }
    let mut selected = Address::active(origin, input.row_id);
    // A variant key alone would also address copies accepted in other
    // snapshots. Replay only outgoing edges from this authorized active row.
    for &ordinal in &input.relation_path {
        let mut rows = load_members(&mut tx, &view, std::slice::from_ref(&selected)).await?;
        let (member, targets) = rows.pop().ok_or_else(missing)?.decode(&view)?;
        let edge = member.relations.get(ordinal as usize).ok_or_else(missing)?;
        let (target, _) = binding(edge, &targets, &view.tables)?;
        selected = target.clone();
    }
    graph(&mut tx, view, selected.clone(), selected, &input.relation_path).await
}

#[derive(Default)]
struct Queue {
    indices: HashMap<Address, u32>,
    addresses: Vec<Address>,
}

impl Queue {
    fn visit(&mut self, address: Address) -> u32 {
        *self.indices.entry(address.clone()).or_insert_with(|| {
            self.addresses.push(address);
            self.addresses.len() as u32 - 1
        })
    }
}

fn binding<'a>(
    edge: &wire::VersionRelation,
    targets: &'a [Address],
    tables: &'a [wire::VersionTable],
) -> Result<(&'a Address, &'a wire::VersionTable), Status> {
    let address = targets.get(edge.member_index as usize).ok_or_else(|| data_loss("Missing version binding"))?;
    let table = tables.iter().find(|table| table.table_id == address.table).ok_or_else(missing)?;
    if edge.incoming || (edge.table_version_id, edge.row_id) != (table.table_version_id, address.row) {
        return Err(data_loss("Incorrect version binding"));
    }
    Ok((address, table))
}

async fn graph(
    conn: &mut PgConnection,
    view: View,
    root: Address,
    selected: Address,
    path: &[u32],
) -> Result<wire::RecordVersionGraph, Status> {
    for incoming in [true, false] {
        match expand(conn, &view, root.clone(), selected.clone(), incoming).await {
            Err(status) if status.code() == tonic::Code::ResourceExhausted => continue,
            result => return result,
        }
    }
    let mut rows = load_members(conn, &view, std::slice::from_ref(&selected)).await?;
    let (member, targets) = rows.pop().ok_or_else(missing)?.decode(&view)?;
    direct(view.tables, member, &targets, path)
}

// A response containing even the unexpanded graph may be too large.
// Keep this row and its ledger heads. An ordinal is local to the stored
// relation list, independent of graph traversal order or table pagination.
fn direct(
    tables: Vec<wire::VersionTable>,
    mut member: wire::VersionMember,
    targets: &[Address],
    path: &[u32],
) -> Result<wire::RecordVersionGraph, Status> {
    member.include_movements = false;
    member.calculations.clear();
    let mut children = Vec::new();
    let mut bytes = member.encoded_len();
    for (ordinal, edge) in member.relations.iter_mut().enumerate() {
        if path.len() == MAX_RELATION_PATH || bytes > MAX_GRAPH_BYTES { return Err(oversized()) }
        let (target, table) = binding(edge, targets, &tables)?;
        let mut relation_path = path.to_vec();
        relation_path.push(ordinal as u32);
        if target.variant.is_empty() && edge.key.is_some() {
            edge.captured_at = member.captured_at.clone();
        }
        edge.member_index = 1 + ordinal as u32;
        let child = wire::VersionMember {
            table_id: table.table_id,
            table_version_id: table.table_version_id,
            table_name: table.table_name.clone(),
            row_id: target.row,
            baseline: !target.variant.is_empty(),
            deferred: true,
            relation_path,
            ..Default::default()
        };
        bytes += child.encoded_len();
        children.push(child);
    }
    let mut result = wire::RecordVersionGraph {
        tables, members: vec![member], overview_too_large: true, more_incoming: true, ..Default::default()
    };
    result.members.extend(children);
    if result.encoded_len() > MAX_GRAPH_BYTES { return Err(oversized()) }
    Ok(result)
}

async fn load_members(
    conn: &mut PgConnection,
    view: &View,
    pending: &[Address],
) -> Result<Vec<Stored>, Status> {
    for address in pending { view.version(address.table)?; }
    let rows = sqlx::query_as::<_, Stored>(
        "SELECT t.table_version_id, i.row_id, i.variant, s.table_definition_id, s.content, m.context, e.evidence, m.targets,
                COALESCE(c.row_revision, m.row_revision) AS row_revision, c.details AS extra, c.targets AS extra_targets
         FROM unnest($1::bigint[], $2::bigint[], $3::bytea[]) WITH ORDINALITY AS i(table_id, row_id, variant, ordinal)
         JOIN record_version_tables_map t ON t.snapshot_id = $4 AND t.table_id = i.table_id
         JOIN LATERAL (
             SELECT row_revision, state_id, evidence_id, context, targets FROM record_version_members r
             WHERE i.variant = ''::bytea AND r.table_version_id = t.table_version_id AND r.row_id = i.row_id
             UNION ALL
             SELECT row_revision, state_id, evidence_id, context, targets FROM record_version_copies p
             WHERE i.variant <> ''::bytea AND p.schema_id = $5 AND p.table_id = i.table_id
               AND p.row_id = i.row_id AND p.variant = i.variant
         ) m ON TRUE
         LEFT JOIN record_version_contexts c ON c.snapshot_id = t.snapshot_id AND c.table_id = t.table_id
             AND c.row_id = i.row_id AND i.variant = ''::bytea
         JOIN record_states s ON s.id = m.state_id AND s.row_id = i.row_id
         JOIN record_version_evidence e ON e.id = m.evidence_id
         ORDER BY i.ordinal",
    ).bind(pending.iter().map(|a| a.table).collect::<Vec<_>>())
        .bind(pending.iter().map(|a| a.row).collect::<Vec<_>>())
        .bind(pending.iter().map(|a| a.variant.as_slice()).collect::<Vec<_>>())
        .bind(view.header.id).bind(view.scope)
        .fetch_all(&mut *conn).await.map_err(database)?;
    if rows.len() != pending.len() { return Err(missing()) }
    Ok(rows)
}

async fn expand(
    conn: &mut PgConnection,
    view: &View,
    root: Address,
    selected: Address,
    include_reverse: bool,
) -> Result<wire::RecordVersionGraph, Status> {
    let mut queue = Queue::default();
    queue.visit(root.clone());
    let mut result = wire::RecordVersionGraph {
        member_index: queue.visit(selected.clone()), more_incoming: !include_reverse, ..Default::default()
    };
    // A customer can be referenced by millions of orders. Never recursively
    // expand reverse edges through a shared source. All rows remain pageable.
    for address in BTreeSet::from([root, selected]) {
        if !include_reverse { break }
        if !address.variant.is_empty() { continue }
        let incoming = sqlx::query_as::<_, (i64, i64)>(
            "SELECT t.table_id, m.row_id FROM record_version_members m
             JOIN record_version_tables_map t ON t.table_version_id = m.table_version_id
             WHERE t.snapshot_id = $1 AND m.targets @> $2
             UNION
             SELECT c.table_id, c.row_id FROM record_version_contexts c
             WHERE c.snapshot_id = $1 AND c.targets @> $2
             ORDER BY 1, 2 LIMIT 101",
        ).bind(view.header.id).bind(serde_json::json!([{"table": address.table, "row": address.row}]))
            .fetch_all(&mut *conn).await.map_err(database)?;
        result.more_incoming |= incoming.len() > 100;
        for (table, row) in incoming.into_iter().take(100) {
            queue.visit(Address::active(table, row));
        }
    }
    let mut bytes = 0;
    while result.members.len() < queue.addresses.len() {
        let start = result.members.len();
        let pending = &queue.addresses[start..queue.addresses.len().min(start + 128)];
        let rows = load_members(conn, view, pending).await?;
        for row in rows {
            let (mut member, targets) = row.decode(view)?;
            let target = |index: u32| targets.get(index as usize).ok_or_else(|| data_loss("Missing version binding"));
            for edge in &mut member.relations {
                let (address, _) = binding(edge, &targets, &view.tables)?;
                if address.variant.is_empty() && edge.key.is_some() {
                    edge.captured_at = member.captured_at.clone();
                }
                edge.member_index = queue.visit(address.clone());
            }
            for calculation in &mut member.calculations {
                for index in &mut calculation.contributor_indices {
                    *index = queue.visit(target(*index)?.clone());
                }
            }
            bytes += member.encoded_len();
            if bytes > MAX_GRAPH_BYTES { return Err(oversized()) }
            result.members.push(member);
        }
    }
    let mut reverse = Vec::new();
    for (from, source) in result.members.iter().enumerate() {
        for edge in &source.relations {
            let incoming = wire::VersionRelation {
                incoming: true, member_index: from as u32, table_version_id: source.table_version_id,
                row_id: source.row_id, ..edge.clone()
            };
            reverse.push((edge.member_index, incoming.clone()));
            // Ownership is still visible from the active parent even if
            // the child displays an independently accepted parent copy.
            if !source.baseline && !edge.baseline && result.members[edge.member_index as usize].baseline
                && let Some(&active) = queue.indices.get(&Address::active(view.table(edge.table_version_id)?, edge.row_id))
            {
                reverse.push((active, incoming));
            }
        }
    }
    for (index, edge) in reverse {
        result.members[index as usize].relations.push(edge);
    }
    result.tables = view.tables.clone();
    if result.encoded_len() > MAX_GRAPH_BYTES { return Err(oversized()) }
    // Hydration mutates the member list before it knows the stream fits.
    // Preserve only the compact heads, never a partial movement stream.
    let heads = result.members.iter().enumerate()
        .filter(|(_, row)| row.include_movements)
        .map(|(index, row)| (index, row.movements.clone())).collect::<Vec<_>>();
    if let Err(status) = capture::hydrate(conn, &mut result).await {
        if status.code() != tonic::Code::ResourceExhausted { return Err(status) }
        for (index, movements) in heads {
            result.members[index].movements = movements;
            result.members[index].include_movements = false;
        }
        result.overview_too_large = true;
        if result.encoded_len() > MAX_GRAPH_BYTES { return Err(oversized()) }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_requires_the_selected_table_version_and_exact_row() {
        let tables = [wire::VersionTable { table_id: 8, table_version_id: 31, ..Default::default() }];
        let targets = [Address::active(8, 2)];
        let mut edge = wire::VersionRelation { table_version_id: 31, row_id: 2, ..Default::default() };
        assert_eq!(binding(&edge, &targets, &tables).unwrap(), (&targets[0], &tables[0]));
        assert!(binding(&edge, &targets, &[]).is_err());
        edge.table_version_id = 32;
        assert!(binding(&edge, &targets, &tables).is_err());
        edge.table_version_id = 31;
        edge.row_id = 3;
        assert!(binding(&edge, &targets, &tables).is_err());
    }

    #[test]
    fn oversized_graph_preserves_heads_and_distinct_paths_to_accepted_copies() {
        let table = wire::VersionTable { table_id: 8, table_version_id: 31, ..Default::default() };
        let row = wire::VersionMember {
            row_id: 1,
            fields: vec![wire::VersionField { key: 12, ..Default::default() }],
            movements: vec![wire::LedgerMovement { entry_id: Some(98), ..Default::default() }],
            relations: (0..2).map(|member_index| wire::VersionRelation {
                member_index, table_version_id: 31, row_id: 2, ..Default::default()
            }).collect(),
            ..Default::default()
        };
        let targets = [1, 2].map(|key| Address { table: 8, row: 2, variant: vec![key; 32] });
        let result = direct(vec![table], row, &targets, &[5, 3]).unwrap();
        assert!(result.overview_too_large);
        assert_eq!(result.members[0].fields[0].key, 12);
        assert_eq!(result.members[0].movements[0].entry_id, Some(98));
        for (ordinal, edge) in result.members[0].relations.iter().enumerate() {
            let target = &result.members[edge.member_index as usize];
            assert!(target.deferred && target.baseline);
            assert_eq!((target.table_version_id, target.row_id), (31, 2));
            assert_eq!(target.relation_path, [5, 3, ordinal as u32]);
        }
    }
}

//! Every read starts from an authorized named capture. A table version id
//! alone never grants access, even if a global table participates.
use std::collections::{BTreeSet, HashMap, HashSet};

use prost::Message;
use sqlx::{PgConnection, PgPool};
use tonic::Status;

use super::{Header, capture, missing, require_data_scope, store::Address, wire};
use crate::error::{data_loss, database};
use crate::tables_data::operations::link_positions;

struct View {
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
                     WHERE m.table_version_id = t.table_version_id AND m.row_id = $3 AND m.variant = ''::bytea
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
        Ok(Self { header, selected, expanded, tables })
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
    table_definition_id: i64,
    content: serde_json::Value,
    context: Vec<u8>,
    evidence: Vec<u8>,
    targets: sqlx::types::Json<Vec<Address>>,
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
        Ok((member, self.targets.0))
    }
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
        "SELECT m.table_version_id, m.row_id, m.variant, s.table_definition_id, s.content, m.context, e.evidence, m.targets
         FROM record_version_members m
         JOIN record_states s ON s.id = m.state_id AND s.row_id = m.row_id
         JOIN record_version_evidence e ON e.id = m.evidence_id
         WHERE m.table_version_id = $1 AND m.variant = ''::bytea AND m.row_id >= $2 ORDER BY m.row_id LIMIT $3",
    ).bind(version).bind(start.unwrap_or(i64::MIN)).bind(limit as i64 + 1)
        .fetch_all(conn).await.map_err(database)?;
    let mut page = wire::VersionRows::default();
    let mut bytes = 0;
    for row in rows {
        let preview = preview(row.decode(view)?.0);
        bytes += preview.encoded_len();
        if page.rows.len() == limit || (!page.rows.is_empty() && bytes > 3 * 1024 * 1024) {
            page.next_row_id = Some(preview.row_id);
            break;
        }
        page.rows.push(preview);
    }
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
    let root = Address::active(view.version(view.header.table_id)?, view.header.row_id);
    let selected = match view.selected {
        Some(id) => Address::active(view.version(table)?, id),
        None => root.clone(),
    };
    graph(&mut tx, view, root, selected).await
}

pub(crate) async fn row(
    db: &PgPool,
    role: &str,
    table: i64,
    input: wire::GetVersionRowRequest,
) -> Result<wire::RecordVersionGraph, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let view = View::load(&mut tx, role, table, input.version.as_ref().ok_or_else(missing)?).await?;
    view.table(input.table_version_id)?;
    if input.row_id < 1 { return Err(missing()) }
    let selected = Address::active(input.table_version_id, input.row_id);
    graph(&mut tx, view, selected.clone(), selected).await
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

async fn graph(
    conn: &mut PgConnection,
    view: View,
    root: Address,
    selected: Address,
) -> Result<wire::RecordVersionGraph, Status> {
    for incoming in [true, false] {
        match expand(conn, &view, root.clone(), selected.clone(), incoming).await {
            Err(status) if status.code() == tonic::Code::ResourceExhausted => continue,
            result => return result,
        }
    }
    let page = previews(conn, &view, selected.version, Some(selected.row), 1).await?;
    if page.rows.first().is_none_or(|member| member.row_id != selected.row) { return Err(missing()) }
    Ok(wire::RecordVersionGraph {
        tables: view.tables, members: page.rows, overview_too_large: true, ..Default::default()
    })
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
        let incoming = sqlx::query_as::<_, (i64, i64)>(
            "SELECT m.table_version_id, m.row_id FROM record_version_members m
             JOIN record_version_tables_map t ON t.table_version_id = m.table_version_id
             WHERE t.snapshot_id = $1 AND m.variant = ''::bytea AND m.targets @> $2
             ORDER BY m.table_version_id, m.row_id LIMIT 101",
        ).bind(view.header.id).bind(serde_json::json!([{"version": address.version, "row": address.row}]))
            .fetch_all(&mut *conn).await.map_err(database)?;
        result.more_incoming |= incoming.len() > 100;
        for (version, row) in incoming.into_iter().take(100) {
            queue.visit(Address::active(version, row));
        }
    }
    let mut bytes = 0;
    while result.members.len() < queue.addresses.len() {
        let start = result.members.len();
        let pending = &queue.addresses[start..queue.addresses.len().min(start + 128)];
        for address in pending { view.table(address.version)?; }
        let rows = sqlx::query_as::<_, Stored>(
            "SELECT m.table_version_id, m.row_id, m.variant, s.table_definition_id, s.content, m.context, e.evidence, m.targets
             FROM unnest($1::bigint[], $2::bigint[], $3::bytea[]) WITH ORDINALITY AS i(version, row_id, variant, ordinal)
             JOIN record_version_members m ON m.table_version_id = i.version AND m.row_id = i.row_id AND m.variant = i.variant
             JOIN record_states s ON s.id = m.state_id AND s.row_id = m.row_id
             JOIN record_version_evidence e ON e.id = m.evidence_id ORDER BY i.ordinal",
        ).bind(pending.iter().map(|a| a.version).collect::<Vec<_>>())
            .bind(pending.iter().map(|a| a.row).collect::<Vec<_>>())
            .bind(pending.iter().map(|a| a.variant.as_slice()).collect::<Vec<_>>())
            .fetch_all(&mut *conn).await.map_err(database)?;
        if rows.len() != pending.len() { return Err(missing()) }
        for row in rows {
            let (mut member, targets) = row.decode(view)?;
            let target = |index: u32| targets.get(index as usize).ok_or_else(|| data_loss("Missing version binding"));
            for edge in &mut member.relations {
                let address = target(edge.member_index)?;
                if (edge.table_version_id, edge.row_id) != (address.version, address.row) {
                    return Err(data_loss("Incorrect version binding"));
                }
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
            if bytes > 15 * 1024 * 1024 {
                return Err(crate::i18n::status(tonic::Code::ResourceExhausted, "server-version-limit"));
            }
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
                && let Some(&active) = queue.indices.get(&Address::active(edge.table_version_id, edge.row_id))
            {
                reverse.push((active, incoming));
            }
        }
    }
    for (index, edge) in reverse {
        result.members[index as usize].relations.push(edge);
    }
    result.tables = view.tables.clone();
    capture::hydrate(conn, &mut result).await?;
    Ok(result)
}

//! Materialise the settled records and their accepted source positions once,
//! inside the caller's transaction. No record is edited to keep history alive.
mod calculations;
mod ledger;
mod module_links;
mod relations;
mod table;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use common::proto::kompress::tables_data as wire;
use prost::Message;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::{Code, Status};

use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::error::{database, internal};
use crate::tables_data::operations::{link_positions::{self, CapturedCell, LinkPosition}, record_fields};
use table::Table;

const MAX_MEMBERS: usize = 5_000;
const MAX_GRAPH_BYTES: usize = 15 * 1024 * 1024;
// Hard exclusions stop traversal through a table in either direction.
// No profile setting, script or client request can narrow a capture.
// Match a module's physical relation, never an installation-specific id
// or a user-editable display alias. No module is excluded by default.
const EXCLUDED_TABLES: &[(Option<&str>, &str)] = &[];

async fn exclusions(conn: &mut PgConnection, scope: i64) -> Result<BTreeSet<i64>, Status> {
    if EXCLUDED_TABLES.is_empty() {
        return Ok(BTreeSet::new());
    }
    let bindings = sqlx::query_as::<_, (i64, Option<String>, String)>(
        "SELECT d.id, b.owner_module, COALESCE(b.storage ->> 'relation', d.table_name)
         FROM active_table_definitions d LEFT JOIN table_storage_bindings b ON d.id = b.table_definition_id
         WHERE d.schema_id = $1 OR d.is_global",
    )
    .bind(scope)
    .fetch_all(conn)
    .await
    .map_err(database)?;
    Ok(bindings.into_iter().filter_map(|(id, module, table)| {
        EXCLUDED_TABLES.contains(&(module.as_deref(), table.as_str())).then_some(id)
    }).collect())
}

// The instant belongs to the accepting edge. Two customers accepting the
// same source at different times can safely share a single immutable member.
fn fingerprint(pin: &LinkPosition) -> Result<[u8; 32], Status> {
    // Child acceptance times belong to this payload. Only the time of
    // the outer edge is supplied independently by its parent.
    let content = (pin.table, &pin.table_name, pin.id, pin.revision, &pin.cells, &pin.ledger_entry_ids, &pin.label, &pin.links);
    Ok(Sha256::digest(serde_json::to_vec(&content).map_err(internal)?).into())
}

fn oversized() -> Status {
    crate::i18n::status(Code::ResourceExhausted, "server-link-history-limit")
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Row {
    table: i64,
    id: i64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Membership {
    Main,
    Direct,
    Reference,
}

#[derive(Default)]
struct Traversal {
    connections_enabled: bool,
    version_time: Option<jiff::Timestamp>,
    lookup_cache: link_positions::LookupCache,
    records: HashMap<Row, Arc<LinkPosition>>,
    excluded: BTreeSet<i64>,
    accepted: HashMap<(u32, u32, i64, bool), jiff::Timestamp>,
    main: BTreeSet<Row>,
    direct: HashSet<Row>,
    // A row can have several different copies even at the same revision.
    indices: HashMap<(Row, Option<[u8; 32]>), u32>,
    pending: VecDeque<(Row, Option<LinkPosition>)>,
    relations: BTreeSet<(u32, u32, String, bool, Option<i64>)>,
    incoming: BTreeSet<(u32, u32, String, bool, Option<i64>)>,
}

impl Traversal {
    async fn record(&mut self, conn: &mut PgConnection, row: Row) -> Result<Arc<LinkPosition>, Status> {
        if let Some(record) = self.records.get(&row) {
            return Ok(Arc::clone(record));
        }
        if self.records.len() >= MAX_MEMBERS {
            return Err(oversized());
        }
        let record = Arc::new(link_positions::record(conn, row.table, row.id).await?);
        self.records.insert(row, Arc::clone(&record));
        Ok(record)
    }

    fn membership(&self, row: Row) -> Membership {
        if self.main.contains(&row) {
            Membership::Main
        } else if self.direct.contains(&row) {
            Membership::Direct
        } else {
            Membership::Reference
        }
    }

    fn visit(&mut self, row: Row, position: Option<LinkPosition>) -> Result<u32, Status> {
        let fingerprint = position.as_ref().map(fingerprint).transpose()?;
        let key = (row, fingerprint);
        if let Some(&index) = self.indices.get(&key) {
            return Ok(index);
        }
        if self.indices.len() >= MAX_MEMBERS {
            return Err(oversized());
        }
        let index = self.indices.len() as u32;
        self.indices.insert(key, index);
        self.pending.push_back((row, position));
        Ok(index)
    }

    fn live(&mut self, table: i64, id: i64) -> Result<u32, Status> {
        self.visit(Row { table, id }, None)
    }

    fn pinned(&mut self, position: LinkPosition) -> Result<u32, Status> {
        self.visit(
            Row {
                table: position.table,
                id: position.id,
            },
            Some(position),
        )
    }

    fn connect(&mut self, from: u32, to: u32, column: &str, baseline: bool) {
        self.relations
            .insert((from, to, column.to_owned(), baseline, None));
    }

    fn field_link(&mut self, from: u32, to: u32, key: i64, column: &str, baseline: bool) {
        self.relations.insert((from, to, column.to_owned(), baseline, Some(key)));
    }

    fn link_copy(
        &mut self,
        from: u32,
        key: i64,
        column: &str,
        pin: LinkPosition,
        baseline: bool,
    ) -> Result<u32, Status> {
        let captured = pin.captured_at;
        let to = self.pinned(pin)?;
        self.field_link(from, to, key, column, baseline);
        if let Some(time) = captured {
            self.accepted.insert((from, to, key, baseline), time);
        }
        Ok(to)
    }

    fn finish(mut self, members: &mut [wire::VersionMember]) {
        for (from, to, column, baseline, key) in self.relations {
            members[from as usize]
                .relations
                .push(wire::VersionRelation {
                    key,
                    column: column.clone(),
                    member_index: to,
                    incoming: false,
                    captured_at: key.and_then(|id| self.accepted.get(&(from, to, id, baseline)).copied()).map(wire::record_timestamp),
                    baseline,
                });
            self.incoming.insert((to, from, column, baseline, key));
        }
        for (to, from, column, baseline, key) in self.incoming {
            members[to as usize].relations.push(wire::VersionRelation {
                captured_at: key.and_then(|id| self.accepted.remove(&(from, to, id, baseline))).map(wire::record_timestamp),
                key,
                column,
                member_index: from,
                incoming: true,
                baseline,
            });
        }
    }
}

fn link_id(cell: &CapturedCell) -> Option<i64> {
    match cell.value.kind.as_ref()? {
        common::proto::kompress::common::cell_value::Kind::Link(link) => Some(link.id),
        _ => None,
    }
}

// Read only effective dependencies of the form. A price or ledger position
// can change without incrementing the revision of the row being reviewed.
// A frozen path never consults today's source. Its root is covered by the
// revision, typed projections and the immutable identities of its anchors.
async fn review(
    conn: &mut PgConnection,
    scope: i64,
    root: Row,
    readable: Option<&HashSet<i64>>,
    traversal: &mut Traversal,
) -> Result<String, Status> {
    use common::proto::kompress::table_definition::LinkMode;
    let mut pending = traversal.form(conn, scope, root).await?;
    let mut hash = Sha256::new();
    hash.update(scope.to_be_bytes());
    let mut size = 0;
    while let Some(row) = pending.pop_first() {
        if traversal.records.contains_key(&row) {
            continue;
        }
        if row != root && readable.is_some_and(|targets| !targets.contains(&row.table)) {
            return Ok(String::new());
        }
        let pin = traversal.record(conn, row).await?;
        let edges = link_positions::edges(conn, row.table).await?;
        let (mut frozen, held) = if edges.is_empty() {
            (BTreeMap::new(), BTreeMap::new())
        } else {
            type Anchors = sqlx::types::Json<BTreeMap<String, serde_json::Value>>;
            let (pins, held) = sqlx::query_as::<_, (Anchors, Anchors)>(
                "SELECT COALESCE((SELECT positions FROM table_row_link_positions
                                  WHERE table_definition_id = $1 AND row_id = $2), '{}'::jsonb),
                        COALESCE((SELECT lookup_values -> '$link_positions' FROM table_row_lookup_suspensions
                                  WHERE table_definition_id = $1 AND row_id = $2), '{}'::jsonb)",
            ).bind(row.table).bind(row.id).fetch_one(&mut *conn).await.map_err(database)?;
            (pins.0, held.0)
        };
        for edge in edges {
            if traversal.excluded.contains(&edge.target) { continue }
            let Some(id) = pin.cells.get(&edge.column).and_then(link_id) else { continue };
            if edge.mode == LinkMode::Lookup {
                // A background capture can update the remembered LOOKUP
                // without changing what the reader actually saw.
                frozen.remove(&edge.key);
                if !held.contains_key(&edge.key) {
                    pending.insert(Row { table: edge.target, id });
                }
            }
        }
        let bytes = serde_json::to_vec(&(pin.as_ref(), frozen, held)).map_err(internal)?;
        size += bytes.len();
        if size > MAX_GRAPH_BYTES {
            return Err(oversized());
        }
        hash.update(bytes);
    }
    Ok(data_encoding::HEXLOWER.encode(&hash.finalize()))
}

pub(crate) struct FormReview {
    pub token: String,
    snapshot: String,
}

impl FormReview {
    // The limit applies to version creation. A large owned tree must not
    // prevent the user from opening and editing the ordinary working row.
    fn new(snapshot: String, review: Result<String, Status>) -> Result<Self, Status> {
        let token = match review {
            Err(status) if status.code() == Code::ResourceExhausted => String::new(),
            result => result?,
        };
        Ok(Self { token, snapshot })
    }

    // When no transaction committed while the form was loading, the first
    // read is sufficient. Otherwise compare only this form's dependencies.
    pub async fn concurrent_write(&self, pool: &sqlx::PgPool) -> Result<bool, Status> {
        if self.token.is_empty() { return Ok(false) }
        sqlx::query_scalar("SELECT pg_current_snapshot()::text <> $1")
            .bind(&self.snapshot).fetch_one(pool).await.map_err(database)
    }
}

pub(crate) async fn review_token(
    pool: &sqlx::PgPool,
    profile: &str,
    table: i64,
    id: i64,
    readable: Option<&HashSet<i64>>,
) -> Result<FormReview, Status> {
    let enabled = sqlx::query_as::<_, (i64, String)>(
        "SELECT h.schema_id, pg_current_snapshot()::text
         FROM record_version_hooks h JOIN schemas s ON s.id = h.schema_id
         WHERE s.name = $1 AND h.table_id = $2 AND (h.manual OR cardinality(h.buttons) > 0)",
    ).bind(profile).bind(table).fetch_optional(pool).await.map_err(database)?;
    let Some((scope, snapshot)) = enabled else {
        return Ok(FormReview { token: String::new(), snapshot: String::new() });
    };
    let mut tx = pool.begin().await.map_err(database)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx).await.map_err(database)?;
    let mut traversal = Traversal { excluded: exclusions(&mut tx, scope).await?, ..Default::default() };
    let result = review(&mut tx, scope, Row { table, id }, readable, &mut traversal).await;
    FormReview::new(snapshot, result)
}

pub(super) struct Snapshot {
    pub graph: wire::RecordVersionGraph,
    pub states: Vec<i64>,
}

pub(super) async fn graph(
    tx: &mut Transaction<'_, Postgres>,
    scope: i64,
    target: &ResolvedTable,
    row: i64,
    manual: Option<(&str, &str)>,
) -> Result<Snapshot, Status> {
    let mut traversal = Traversal { excluded: exclusions(tx, scope).await?, ..Default::default() };
    let root = Row { table: target.table_definition_id, id: row };
    if let Some((_, token)) = manual {
        if review(tx, scope, root, None, &mut traversal).await? != token {
            return Err(super::stale());
        }
    }
    // Discover main records before materialising their values. Reaching a
    // main record through a reference first must not weaken its scope.
    traversal.discover(tx, scope, root).await?;
    materialize(tx, scope, manual.map(|(role, _)| role), traversal).await
}

/// An issue owns its reviewed inputs. In particular two lines can use two
/// different accepted prices for one product, even after its deletion.
pub(crate) async fn issued(
    tx: &mut Transaction<'_, Postgres>,
    scope: i64,
    sources: &mut [common::proto::kompress::document_data::SourceRecord],
    positions: Vec<Option<LinkPosition>>,
) -> Result<wire::RecordVersionGraph, Status> {
    let mut traversal = Traversal { excluded: exclusions(tx, scope).await?, ..Default::default() };
    if sources.is_empty() || sources.len() != positions.len() {
        return Err(crate::error::data_loss("Incomplete document evidence"));
    }
    for (record, pin) in sources.iter_mut().zip(positions) {
        let key = Row { table: record.table_def_id, id: record.record_id };
        record.member_index = Some(match pin {
            Some(pin) if pin.table == key.table && pin.id == key.id => traversal.pinned(pin)?,
            None if record.via.is_none() => {
                traversal.direct.insert(key);
                traversal.live(key.table, key.id)?
            }
            _ => return Err(crate::error::data_loss("Mismatched document source")),
        });
    }
    Ok(materialize(tx, scope, None, traversal).await?.graph)
}

async fn present(conn: &mut PgConnection, table: i64, row: i64) -> Result<bool, Status> {
    let source = crate::catalog::shared::table_source::load(&mut *conn, table).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} src WHERE src.id = $1 AND NOT src.deleted)", source.read_sql(),
    )))
    .bind(row).fetch_one(conn).await.map_err(database)
}

async fn materialize(
    tx: &mut Transaction<'_, Postgres>,
    scope: i64,
    role: Option<&str>,
    mut traversal: Traversal,
) -> Result<Snapshot, Status> {
    let modules = module_links::ModuleLinks::load(tx, scope, &traversal.excluded).await?;
    let mut tables = HashMap::<i64, Arc<Table>>::new();
    let mut graph = wire::RecordVersionGraph::default();
    let mut states = Vec::new();
    // Module keys and ledger assignments can point to the main group
    // without a catalog link. Give them their final role before expansion.
    for row in traversal.main.clone() {
        modules.follow(tx, &mut traversal, row, Membership::Main).await?;
    }
    ledger::contributors(tx, scope, &mut traversal).await?;
    let now = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT CURRENT_TIMESTAMP")
        .fetch_one(&mut **tx)
        .await
        .map_err(database)?
        .to_jiff();
    // Issued documents supply their own explicit sources and have no main set.
    traversal.version_time = (!traversal.main.is_empty()).then_some(now);
    let mut size = 0;
    // FIFO order gives a stable index immediately, including for a back edge
    // to an ancestor whose capture has not yet finished.
    while let Some((key, pin)) = traversal.pending.pop_front() {
        let index = graph.members.len() as u32;
        let table = match tables.get(&key.table) {
            Some(table) => Arc::clone(table),
            None => {
                let table = Arc::new(Table::load(tx, scope, key.table, role, &traversal.excluded).await?);
                tables.insert(key.table, Arc::clone(&table));
                table
            }
        };
        let mut member = wire::VersionMember {
            table_id: key.table,
            table_name: table.target.table_name.clone(),
            row_id: key.id,
            ..Default::default()
        };
        member.baseline = pin.is_some();
        let position = match pin {
            Some(pin) => Arc::new(pin),
            None => traversal.record(tx, key).await?,
        };
        if traversal.version_time.is_some() {
            states.push(link_positions::intern(tx, &position).await?);
        }
        member.row_revision = position.revision;
        member.label = position.label.clone().unwrap_or_default();
        table.copied_fields(&mut member, &position.cells);
        table.save_heads(tx, &mut member, &position.ledger_entry_ids, &position.cells).await?;
        if member.baseline {
            let position = Arc::unwrap_or_clone(position);
            member.table_name = position.table_name;
            table.nested(&mut traversal, index, &position.cells, position.links)?;
        } else {
            member.captured_at = Some(wire::record_timestamp(now));
            let membership = traversal.membership(key);
            member.include_movements = membership != Membership::Reference;
            let inputs = table
                .outgoing(tx, &mut traversal, index, key.id, &position.cells)
                .await?;
            if traversal.connections_enabled && membership != Membership::Main {
                traversal.shared_references(tx, scope, key, index).await?;
            }
            if membership != Membership::Main {
                modules.follow(tx, &mut traversal, key, membership).await?;
            }
            if membership != Membership::Reference {
                member.postings = table
                    .postings(tx, scope, &mut traversal, index, key.id, &position.cells)
                    .await?;
            }
            member.calculations = table
                .calculations(tx, &mut traversal, index, key.id, &inputs, membership)
                .await?;
        }
        size += member.encoded_len();
        if size > MAX_GRAPH_BYTES {
            return Err(oversized());
        }
        graph.members.push(member);
    }
    traversal.finish(&mut graph.members);
    if graph.encoded_len() > MAX_GRAPH_BYTES {
        return Err(crate::i18n::status(Code::ResourceExhausted, "server-version-limit"));
    }
    // Reject an unreadable version in the writing transaction. Only the
    // stream heads are persisted, even for a graph near the response limit.
    if graph.members.iter().any(|m| m.include_movements && m.movements.iter().any(|p| p.entry_id.is_some())) {
        ledger::validate(tx, &mut graph).await?;
    }
    Ok(Snapshot { graph, states })
}

/// A frozen graph can expose inputs through scripts and relationship labels.
/// Reauthorize every member before resolving even one movement.
pub(crate) async fn open(
    conn: &mut PgConnection,
    role: &str,
    data: &[u8],
) -> Result<wire::RecordVersionGraph, Status> {
    let mut graph = wire::RecordVersionGraph::decode(data).map_err(crate::error::data_loss)?;
    let tables = graph.members.iter().map(|member| member.table_id).collect::<BTreeSet<_>>();
    for table in tables {
        crate::auth::rbac::guard::authorize_catalogue_read_on(conn, role, table).await?;
    }
    ledger::hydrate(conn, &mut graph).await?;
    Ok(graph)
}

impl Snapshot {
    /// Retain the graph's ordinals separately from immutable typed content.
    /// Two captures can order the same records differently, or enter a cycle
    /// from different roots, without storing their fields and formulas twice.
    pub(super) async fn persist(self, conn: &mut PgConnection, snapshot: i64) -> Result<(), Status> {
        let mut contexts = Vec::new();
        let mut evidence = Vec::new();
        for mut member in self.graph.members {
            let mut details = wire::VersionMember {
                movements: std::mem::take(&mut member.movements),
                postings: std::mem::take(&mut member.postings),
                calculations: std::mem::take(&mut member.calculations),
                ..Default::default()
            };
            for calculation in &mut details.calculations {
                member.calculations.push(wire::VersionCalculation {
                    contributor_indices: std::mem::take(&mut calculation.contributor_indices),
                    ..Default::default()
                });
            }
            // Only the field selection is specific to the public view. Never
            // expose a hidden module column by reopening under a newer schema.
            for field in member.fields.drain(..) {
                details.fields.push(wire::VersionField { key: field.key, ..Default::default() });
            }
            member.label.clear();
            member.field_metadata.clear();
            member.overrides.clear();
            evidence.push(details.encode_to_vec());
            contexts.push(member.encode_to_vec());
        }
        sqlx::query(
            "INSERT INTO record_version_evidence (fingerprint, evidence)
             SELECT DISTINCT sha256(data), data FROM unnest($1::bytea[]) AS items(data)
             ORDER BY 1 ON CONFLICT DO NOTHING",
        ).bind(&evidence).execute(&mut *conn).await.map_err(database)?;
        let saved = sqlx::query(
            "INSERT INTO record_version_members (snapshot_id, ordinal, state_id, evidence_id, context)
             SELECT $1, i.ordinal - 1, i.state_id, e.id, i.context
             FROM unnest($2::bigint[], $3::bytea[], $4::bytea[]) WITH ORDINALITY AS i(state_id, data, context, ordinal)
             JOIN record_version_evidence e ON e.fingerprint = sha256(i.data) AND e.evidence = i.data",
        ).bind(snapshot).bind(&self.states).bind(&evidence).bind(&contexts)
            .execute(conn).await.map_err(database)?;
        if saved.rows_affected() != contexts.len() as u64 {
            return Err(crate::error::data_loss("Incomplete record version evidence"));
        }
        Ok(())
    }
}

/// The caller has authorized every member table and the active workspace.
/// Only immutable rows and the historical ledger positions are consulted.
pub(super) async fn reopen(
    conn: &mut PgConnection,
    snapshot: i64,
    table: i64,
    row: i64,
) -> Result<wire::RecordVersionGraph, Status> {
    use crate::error::data_loss;
    let rows = sqlx::query_as::<_, (i32, i64, i64, serde_json::Value, Vec<u8>, Vec<u8>)>(
        "SELECT m.ordinal, s.table_definition_id, s.row_id, s.content, e.evidence, m.context
         FROM record_version_members m JOIN record_states s ON s.id = m.state_id
         JOIN record_version_evidence e ON e.id = m.evidence_id
         WHERE m.snapshot_id = $1 ORDER BY m.ordinal",
    ).bind(snapshot).fetch_all(&mut *conn).await.map_err(database)?;
    let mut graph = wire::RecordVersionGraph::default();
    let mut selected = None;
    for (ordinal, source, id, content, evidence, context) in rows {
        let mut member = wire::VersionMember::decode(context.as_slice()).map_err(data_loss)?;
        if graph.members.len() != ordinal as usize || (source, id) != (member.table_id, member.row_id) {
            return Err(data_loss("Incorrect record version member"));
        }
        let position = link_positions::decode_state(source, id, content)?;
        let mut details = wire::VersionMember::decode(evidence.as_slice()).map_err(data_loss)?;
        let visible = details.fields.iter().map(|field| field.key).collect::<HashSet<_>>();
        for cell in position.cells.values().filter(|cell| visible.contains(&cell.id)) {
            table::append_field(&mut member, cell);
        }
        if member.fields.len() != details.fields.len() || member.calculations.len() != details.calculations.len() {
            return Err(data_loss("Incomplete record version member"));
        }
        for (calculation, inputs) in details.calculations.iter_mut().zip(member.calculations) {
            calculation.contributor_indices = inputs.contributor_indices;
        }
        member.calculations = details.calculations;
        member.movements = details.movements;
        member.postings = details.postings;
        member.label = position.label.unwrap_or_default();
        if (source, id) == (table, row) && (selected.is_none() || !member.baseline) {
            selected = Some(ordinal as u32);
        }
        graph.members.push(member);
    }
    graph.member_index = selected.ok_or_else(record_fields::missing)?;
    ledger::hydrate(conn, &mut graph).await?;
    Ok(graph)
}

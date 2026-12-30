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

use crate::catalog::shared::{
    link_paths::{self, MAX_DEPTH},
    table_resolution::ResolvedTable,
};
use crate::column_types::temporal::InstantText;
use crate::error::{database, internal};
use crate::tables_data::operations::{link_positions::LinkPosition, record_fields, value_overrides};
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
    let children = pin.links.iter()
        .map(|(key, child)| Ok((key, fingerprint(child)?)))
        .collect::<Result<BTreeMap<_, _>, Status>>()?;
    let content = (pin.table, &pin.table_name, pin.id, pin.revision, &pin.cells, &pin.ledger_entry_ids, &pin.label, children);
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
    excluded: BTreeSet<i64>,
    accepted: HashMap<(u32, u32, String, bool), jiff::Timestamp>,
    main: BTreeSet<Row>,
    direct: HashSet<Row>,
    // A row can have several different copies even at the same revision.
    indices: HashMap<(Row, Option<[u8; 32]>), u32>,
    pending: VecDeque<(Row, Option<LinkPosition>)>,
    relations: BTreeSet<(u32, u32, String, bool, Option<i64>)>,
    incoming: BTreeSet<(u32, u32, String, bool, Option<i64>)>,
}

impl Traversal {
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
            self.accepted.insert((from, to, column.to_owned(), baseline), time);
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
                    captured_at: self.accepted.get(&(from, to, column.clone(), baseline)).copied().map(wire::record_timestamp),
                    baseline,
                });
            self.incoming.insert((to, from, column, baseline, key));
        }
        for (to, from, column, baseline, key) in self.incoming {
            members[to as usize].relations.push(wire::VersionRelation {
                captured_at: self.accepted.remove(&(from, to, column.clone(), baseline)).map(wire::record_timestamp),
                key,
                column,
                member_index: from,
                incoming: true,
                baseline,
            });
        }
    }
}

pub(super) async fn graph(
    tx: &mut Transaction<'_, Postgres>,
    scope: i64,
    target: &ResolvedTable,
    row: i64,
    role: Option<&str>,
) -> Result<(wire::RecordVersionGraph, i64), Status> {
    let mut traversal = Traversal { excluded: exclusions(tx, scope).await?, ..Default::default() };
    // Discover main records before materialising their values. Reaching a
    // main record through a reference first must not weaken its scope.
    traversal.discover(tx, scope, Row { table: target.table_definition_id, id: row }).await?;
    let graph = materialize(tx, scope, role, traversal).await?;
    let revision = graph.members[0].row_revision;
    Ok((graph, revision))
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
    materialize(tx, scope, None, traversal).await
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
) -> Result<wire::RecordVersionGraph, Status> {
    let modules = module_links::ModuleLinks::load(tx, scope, &traversal.excluded).await?;
    let mut tables = HashMap::<i64, Arc<Table>>::new();
    let mut graph = wire::RecordVersionGraph::default();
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
        if let Some(pin) = pin {
            member.baseline = true;
            member.table_name = pin.table_name;
            member.row_revision = pin.revision;
            member.label = pin.label.unwrap_or_default();
            table.copied_fields(&mut member, &pin.cells);
            table.save_heads(tx, &mut member, pin.ledger_entry_ids).await?;
            // A saved copy already carries the effective links of its own
            // capture. Never fill gaps from a newer generation of the row.
            table.nested(&mut traversal, index, &pin.cells, pin.links)?;
        } else {
            let live = record_fields::live_fields(
                tx,
                &table.target,
                &table.source,
                key.id,
                &table.columns,
                &table.visibility,
            )
            .await?
            .ok_or_else(record_fields::missing)?;
            member.row_revision = live.revision;
            member.captured_at = Some(wire::record_timestamp(now));
            member.label = link_paths::label_rows(
                tx,
                key.table,
                &[(key.id, 0)],
                None,
                MAX_DEPTH - 1,
                InstantText::Canonical,
            )
            .await?
            .remove(&(key.id, 0))
            .unwrap_or_default();
            table.live_fields(&mut member, &live.fields)?;
            member.overrides = value_overrides::records(tx, key.table, &[key.id])
                .await?
                .remove(&key.id)
                .unwrap_or_default()
                .into_iter()
                .filter(|entry| {
                    member
                        .fields
                        .iter()
                        .any(|field| field.key == entry.column_id)
                })
                .map(|entry| entry.warning)
                .collect();
            let heads = table.heads(tx, key.id, &live.fields).await?;
            let membership = traversal.membership(key);
            member.include_movements = membership != Membership::Reference;
            table.save_heads(tx, &mut member, heads).await?;
            let inputs = table
                .outgoing(tx, &mut traversal, index, key.id, &live.fields, &modules)
                .await?;
            if traversal.connections_enabled && membership != Membership::Main {
                traversal.shared_references(tx, scope, key, index).await?;
            }
            if membership != Membership::Main {
                modules.follow(tx, &mut traversal, key, membership).await?;
            }
            if membership != Membership::Reference {
                member.postings = table
                    .postings(tx, scope, &mut traversal, index, key.id, &live.fields)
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
        ledger::hydrate(tx, &mut graph.clone()).await?;
    }
    Ok(graph)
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

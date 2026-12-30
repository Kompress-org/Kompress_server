//! Materialise the settled records and their accepted source positions once,
//! inside the caller's transaction. No record is edited to keep history alive.
mod calculations;
mod ledger;
mod module_links;
mod relations;
mod table;
#[cfg(test)]
mod tests;

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use common::proto::kompress::tables_data as wire;
use prost::Message;
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};

use crate::catalog::shared::{
    link_paths::{self, MAX_DEPTH},
    table_resolution::ResolvedTable,
};
use crate::column_types::temporal::InstantText;
use crate::error::{database, internal};
use crate::tables_data::operations::{link_positions::LinkPosition, row_history, value_overrides};
use table::Table;

const MAX_MEMBERS: usize = 5_000;
// Hard exclusions stop traversal through a table in either direction.
// No profile setting, script or client request can narrow a capture.
const EXCLUDED_TABLE_IDS: &[i64] = &[];

fn oversized() -> Status {
    crate::i18n::status(Code::ResourceExhausted, "server-link-history-limit")
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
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
    main: HashSet<Row>,
    direct: HashSet<Row>,
    // Within a single row generation different callers may have accepted
    // different prices or balances. Even their nested positions may differ.
    indices: HashMap<(Row, Option<[u8; 32]>), u32>,
    pending: VecDeque<(Row, Option<LinkPosition>)>,
    relations: BTreeSet<(u32, u32, String, bool)>,
    incoming: BTreeSet<(u32, u32, String, bool)>,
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
        let fingerprint = position
            .as_ref()
            .map(|pin| {
                let bytes = serde_json::to_vec(pin).map_err(internal)?;
                Ok::<[u8; 32], Status>(Sha256::digest(bytes).into())
            })
            .transpose()?;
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
            .insert((from, to, column.to_owned(), baseline));
    }

    fn finish(mut self, members: &mut [wire::VersionMember]) {
        for (from, to, column, baseline) in self.relations {
            members[from as usize]
                .relations
                .push(wire::VersionRelation {
                    column: column.clone(),
                    member_index: to,
                    incoming: false,
                    baseline,
                });
            self.incoming.insert((to, from, column, baseline));
        }
        for (to, from, column, baseline) in self.incoming {
            members[to as usize].relations.push(wire::VersionRelation {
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
    let modules = module_links::ModuleLinks::load(tx, scope).await?;
    let mut traversal = Traversal::default();
    let mut tables = HashMap::<i64, Arc<Table>>::new();
    let mut graph = wire::RecordVersionGraph::default();
    let mut ledger = ledger::Movements::default();
    let now = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT CURRENT_TIMESTAMP")
        .fetch_one(&mut **tx)
        .await
        .map_err(database)?
        .to_jiff();
    let mut size = 0;
    // Resolve ownership and actual production before materializing any
    // values. A row first encountered as a reference may also be a main
    // record. The result cannot depend on column order or discovery order.
    traversal
        .discover(
            tx,
            scope,
            Row {
                table: target.table_definition_id,
                id: row,
            },
        )
        .await?;
    // FIFO order gives a stable index immediately, including for a back edge
    // to an ancestor whose capture has not yet finished.
    while let Some((key, pin)) = traversal.pending.pop_front() {
        let index = graph.members.len() as u32;
        let table = match tables.get(&key.table) {
            Some(table) => Arc::clone(table),
            None => {
                let table = Arc::new(Table::load(tx, scope, key.table, role).await?);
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
            member.generation = pin.version;
            member.row_revision = pin.revision;
            member.captured_at = pin.captured_at.map(wire::record_timestamp);
            member.label = pin.label.unwrap_or_default();
            table.copied_fields(&mut member, &pin.cells)?;
            ledger
                .append(
                    tx,
                    &table,
                    &mut member,
                    pin.ledger_entry_ids,
                    Membership::Reference,
                )
                .await?;
            // A saved copy already carries the effective links of its own
            // capture. Never fill gaps from a newer generation of the row.
            table.nested(&mut traversal, index, pin.links)?;
        } else {
            let live = row_history::live_fields(
                tx,
                &table.target,
                &table.source,
                key.id,
                &table.columns,
                &table.visibility,
            )
            .await?
            .ok_or_else(row_history::missing)?;
            member.generation = live.version;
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
            ledger
                .append(tx, &table, &mut member, heads, membership)
                .await?;
            let inputs = table
                .outgoing(tx, &mut traversal, index, key.id, &live.fields, &modules)
                .await?;
            if traversal.connections_enabled && membership != Membership::Main {
                traversal.shared_references(tx, scope, key, index).await?;
            }
            modules.follow(tx, &mut traversal, key, membership).await?;
            if membership != Membership::Reference {
                member.postings = table
                    .postings(tx, scope, &mut traversal, index, key.id, membership)
                    .await?;
            }
            member.calculations = table
                .calculations(tx, &mut traversal, index, key.id, &inputs, membership)
                .await?;
        }
        size += member.encoded_len();
        if size > 15 * 1024 * 1024 {
            return Err(oversized());
        }
        graph.members.push(member);
    }
    traversal.finish(&mut graph.members);
    let revision = graph.members[0].row_revision;
    Ok((graph, revision))
}

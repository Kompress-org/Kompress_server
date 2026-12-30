use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use common::proto::kompress::table_definition::LinkMode;
use sqlx::{PgConnection, types::Json};
use tonic::Status;

use super::{MAX_MEMBERS, Row, Table, Traversal, record_fields::Field};
use crate::catalog::shared::{
    link_paths::field_position_key,
    table_source::{self, quote},
};
use crate::error::{data_loss, database};
use crate::tables_data::operations::link_positions::{self, CapturedCell, Positions};

struct Incoming {
    key: i64,
    owner: bool,
    table: i64,
    column: String,
    query: String,
}

impl Incoming {
    pub async fn load(conn: &mut PgConnection, scope: i64, id: i64, excluded: &BTreeSet<i64>) -> Result<Vec<Self>, Status> {
        // A shared global product can have dependents in several profiles.
        // Discover only the edges belonging to the initiating profile.
        let links = sqlx::query_as::<_, (i64, i64, String, String, bool)>(
            "SELECT l.source_table_id, c.id, c.physical_name, c.display_name,
                    (d.lifecycle_policy ->> 'owner_link_column') IS NOT DISTINCT FROM c.physical_name
             FROM table_definition_links l
             JOIN active_table_definitions d ON d.id = l.source_table_id
             JOIN table_definition_columns c ON c.id = l.column_id
             WHERE l.linked_table_id = $1 AND (d.schema_id = $2 OR d.is_global)
             ORDER BY l.source_table_id, c.id",
        )
        .bind(id)
        .bind(scope)
        .fetch_all(&mut *conn)
        .await
        .map_err(database)?;
        let mut incoming = Vec::new();
        for (table, key, physical, column, owner) in links {
            if excluded.contains(&table) {
                continue;
            }
            let source = table_source::load(&mut *conn, table).await?;
            let query = format!(
                "SELECT src.id FROM {} src WHERE src.{} = $1 AND NOT src.deleted ORDER BY src.id LIMIT $2",
                source.read_sql(),
                quote(&physical)
            );
            incoming.push(Self {
                key,
                owner,
                table,
                column,
                query,
            });
        }
        Ok(incoming)
    }
}

impl Traversal {
    /// The main records are exactly the root, owned descendants and records
    /// actually made from one another. Only they expand backwards. Keep the
    /// other direct pointing rows without making them new roots.
    pub(super) async fn discover(
        &mut self,
        conn: &mut PgConnection,
        scope: i64,
        root: Row,
    ) -> Result<(), Status> {
        if self.excluded.contains(&root.table) {
            return Err(super::record_fields::missing());
        }
        self.connections_enabled = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM profile_modules m JOIN schemas s ON s.name = m.scope_name
             WHERE s.id = $1 AND m.module_id = $2)",
        )
        .bind(scope)
        .bind(crate::modules::connect_tables::ID)
        .fetch_one(&mut *conn)
        .await
        .map_err(database)?;
        let mut incoming = HashMap::new();
        let mut main = VecDeque::from([root]);
        self.main.insert(root);
        while let Some(row) = main.pop_front() {
            let index = self.live(row.table, row.id)?;
            if let std::collections::hash_map::Entry::Vacant(slot) = incoming.entry(row.table) {
                slot.insert(Incoming::load(conn, scope, row.table, &self.excluded).await?);
            }
            for link in &incoming[&row.table] {
                let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(link.query.as_str()))
                    .bind(row.id)
                    .bind(MAX_MEMBERS as i64 + 1)
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(database)?;
                for id in ids {
                    let child = Row {
                        table: link.table,
                        id,
                    };
                    let from = self.live(child.table, child.id)?;
                    self.incoming
                        .insert((index, from, link.column.clone(), false, Some(link.key)));
                    if link.owner {
                        if self.main.insert(child) {
                            main.push_back(child);
                        }
                    } else {
                        self.direct.insert(child);
                    }
                }
            }
            if !self.connections_enabled {
                continue;
            }
            for link in
                crate::modules::connect_tables::version_links(conn, scope, row.table, row.id, true)
                    .await?
            {
                if self.excluded.contains(&link.table) || (!link.main && link.incoming) {
                    continue;
                }
                let other = Row {
                    table: link.table,
                    id: link.row,
                };
                let target = self.live(link.table, link.row)?;
                if link.main && self.main.insert(other) {
                    main.push_back(other);
                }
                let (from, to) = if link.incoming {
                    (target, index)
                } else {
                    (index, target)
                };
                self.connect(from, to, &link.label, false);
            }
        }
        Ok(())
    }

    /// Shared matches belong to the outgoing side only. A shared customer's
    /// other orders are never discovered through this path.
    pub(super) async fn shared_references(
        &mut self,
        conn: &mut PgConnection,
        scope: i64,
        row: Row,
        index: u32,
    ) -> Result<(), Status> {
        for link in
            crate::modules::connect_tables::version_links(conn, scope, row.table, row.id, false)
                .await?
        {
            if link.incoming || link.main || self.excluded.contains(&link.table) {
                continue;
            }
            let target = self.live(link.table, link.row)?;
            self.connect(index, target, &link.label, false);
        }
        Ok(())
    }
}

impl Table {
    pub async fn outgoing(
        &self,
        conn: &mut PgConnection,
        traversal: &mut Traversal,
        index: u32,
        row: i64,
        fields: &[Field],
        modules: &super::module_links::ModuleLinks,
    ) -> Result<HashMap<i64, u32>, Status> {
        let mut inputs = HashMap::new();
        if self.outgoing.is_empty() {
            return Ok(inputs);
        }
        let table = self.target.table_definition_id;
        let mut accepted = link_positions::stored(conn, table, row).await?;
        let mut held = sqlx::query_scalar::<_, Option<Json<Positions>>>(
            "SELECT lookup_values -> '$link_positions' FROM table_row_lookup_suspensions
             WHERE table_definition_id = $1 AND row_id = $2",
        )
        .bind(table)
        .bind(row)
        .fetch_optional(&mut *conn)
        .await
        .map_err(database)?
        .flatten()
        .map(|pins| pins.0)
        .unwrap_or_default();
        for edge in &self.outgoing {
            if traversal.excluded.contains(&edge.target) {
                continue;
            }
            let Some(field) = fields.iter().find(|field| field.physical == edge.column) else {
                continue;
            };
            // The producer of a conversion writes the applied id directly.
            // Both the conversion and its metadata are immutable catalog rows.
            if edge.mode == LinkMode::Copied
                && modules.immutable_evidence(edge.target)
                && let Some(id) = field.value.link_id()
                && accepted.get(&edge.key).is_none_or(|pin| pin.id != id)
            {
                let target = traversal.live(edge.target, id)?;
                traversal.field_link(index, target, field.id, &field.name, true);
                traversal.field_link(index, target, field.id, &field.name, false);
                inputs.insert(field.id, target);
                continue;
            }
            let accepted_source = accepted.remove(&edge.key);
            let baseline = if edge.mode == LinkMode::Lookup && edge.is_owner && !edge.copied_values {
                // The effective owner already belongs to this graph. An empty
                // owner baseline carries no separate values to display.
                None
            } else if let Some(pin) = accepted_source {
                if pin.table != edge.target {
                    return Err(data_loss("Incorrect source table on accepted position"));
                }
                let id = pin.id;
                let saved = traversal.link_copy(index, field.id, &field.name, pin, true)?;
                Some((id, saved))
            } else {
                None
            };
            let Some(id) = field.value.link_id() else {
                continue;
            };
            let frozen = match edge.mode {
                LinkMode::Copied => {
                    let (_, saved) = baseline
                        .filter(|(source, _)| *source == id)
                        .ok_or_else(|| data_loss("Missing accepted COPIED source"))?;
                    if let Some(time) = traversal.accepted.get(&(index, saved, field.name.clone(), true)).copied() {
                        traversal.accepted.insert((index, saved, field.name.clone(), false), time);
                    }
                    Some(saved)
                }
                LinkMode::Lookup => {
                    if let Some(pin) = held.remove(&edge.key) {
                        if pin.table != edge.target || pin.id != id {
                            return Err(data_loss("Incorrect held LOOKUP position"));
                        }
                        Some(traversal.link_copy(index, field.id, &field.name, pin, false)?)
                    } else {
                        None
                    }
                }
            };
            let effective = if let Some(saved) = frozen {
                // A frozen reference already owns its values and outgoing
                // links. Following the source again would introduce data
                // the user never accepted, including replacement links.
                saved
            } else {
                traversal.live(edge.target, id)?
            };
            inputs.insert(field.id, effective);
            traversal.field_link(index, effective, field.id, &field.name, false);
        }
        self.selective(traversal, index, accepted)?;
        Ok(inputs)
    }

    // An individually accepted field can have a third position distinct
    // from both the link baseline and the effective LOOKUP value.
    fn selective(
        &self,
        traversal: &mut Traversal,
        index: u32,
        pins: Positions,
    ) -> Result<(), Status> {
        for (key, pin) in pins {
            if traversal.excluded.contains(&pin.table) {
                continue;
            }
            for edge in &self.outgoing {
                if let Some(physical) = key.strip_prefix(&field_position_key(&edge.key, ""))
                    && let Some(column) = self.visible(physical)
                {
                    if edge.target != pin.table {
                        return Err(data_loss("Incorrect selective source table"));
                    }
                    traversal.link_copy(index, column.id, &column.display_name, pin, true)?;
                    break;
                }
            }
        }
        Ok(())
    }

    pub fn nested(
        &self,
        traversal: &mut Traversal,
        index: u32,
        cells: &BTreeMap<String, CapturedCell>,
        mut pins: Positions,
    ) -> Result<(), Status> {
        for (physical, cell) in cells {
            let Some(key) = &cell.link_key else { continue };
            let Some(pin) = pins.remove(key) else { continue };
            if traversal.excluded.contains(&pin.table) || !self.visible_copy(physical, cell) {
                continue;
            }
            if self.outgoing.iter().any(|edge| edge.key == *key && edge.target != pin.table) {
                return Err(data_loss("Incorrect nested position table"));
            }
            traversal.link_copy(index, cell.id, &cell.name, pin, false)?;
        }
        self.selective(traversal, index, pins)
    }
}

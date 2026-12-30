use std::collections::HashMap;

use common::proto::kompress::table_definition::LinkMode;
use sqlx::{PgConnection, types::Json};
use tonic::Status;

use super::{EXCLUDED_TABLE_IDS, MAX_MEMBERS, Table, Traversal, row_history::Field, wire};
use crate::catalog::shared::{
    link_paths::field_position_key,
    table_source::{self, quote},
};
use crate::error::{data_loss, database};
use crate::tables_data::operations::link_positions::{self, Positions};

pub(super) struct Incoming {
    table: i64,
    column: String,
    query: String,
}

impl Incoming {
    pub async fn load(conn: &mut PgConnection, scope: i64, id: i64) -> Result<Vec<Self>, Status> {
        // A shared global product can have dependents in several profiles.
        // Discover only the edges belonging to the initiating profile.
        let links = sqlx::query_as::<_, (i64, String, String)>(
            "SELECT l.source_table_id, c.physical_name, c.display_name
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
        for (table, physical, column) in links {
            if EXCLUDED_TABLE_IDS.contains(&table) {
                continue;
            }
            let source = table_source::load(&mut *conn, table).await?;
            let query = format!(
                "SELECT src.id FROM {} src WHERE src.{} = $1 AND NOT src.deleted ORDER BY src.id LIMIT $2",
                source.read_sql(),
                quote(&physical)
            );
            incoming.push(Self {
                table,
                column,
                query,
            });
        }
        Ok(incoming)
    }
}

impl Table {
    pub async fn incoming(
        &self,
        conn: &mut PgConnection,
        traversal: &mut Traversal,
        index: u32,
        member: &wire::VersionMember,
    ) -> Result<(), Status> {
        for link in &self.incoming {
            let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(link.query.as_str()))
                .bind(member.row_id)
                .bind(MAX_MEMBERS as i64 + 1)
                .fetch_all(&mut *conn)
                .await
                .map_err(database)?;
            for id in ids {
                let from = traversal.live(link.table, id)?;
                // A COPIED link is navigated through its accepted position.
                // Its current source still has the referencing row as a
                // dependent, even if it is now at a different price.
                traversal
                    .incoming
                    .insert((index, from, link.column.clone(), false));
            }
        }
        Ok(())
    }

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
            if EXCLUDED_TABLE_IDS.contains(&edge.target) {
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
                traversal.connect(index, target, &field.name, true);
                traversal.connect(index, target, &field.name, false);
                inputs.insert(field.id, target);
                continue;
            }
            let baseline = if let Some(pin) = accepted.remove(&edge.key) {
                if pin.table != edge.target {
                    return Err(data_loss("Incorrect source table on accepted position"));
                }
                let id = pin.id;
                let saved = traversal.pinned(pin)?;
                traversal.connect(index, saved, &field.name, true);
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
                    Some(saved)
                }
                LinkMode::Lookup => {
                    if let Some(pin) = held.remove(&edge.key) {
                        if pin.table != edge.target || pin.id != id {
                            return Err(data_loss("Incorrect held LOOKUP position"));
                        }
                        Some(traversal.pinned(pin)?)
                    } else {
                        None
                    }
                }
            };
            let effective = if let Some(saved) = frozen {
                // Capture the source's other relationships as well. A deleted
                // source cannot invalidate the self-contained accepted value.
                let source = table_source::load(&mut *conn, edge.target).await?;
                let present = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                    "SELECT EXISTS (SELECT 1 FROM {} src WHERE src.id = $1 AND NOT src.deleted)",
                    source.read_sql()
                )))
                .bind(id)
                .fetch_one(&mut *conn)
                .await
                .map_err(database)?;
                if present {
                    traversal.live(edge.target, id)?;
                }
                saved
            } else {
                traversal.live(edge.target, id)?
            };
            inputs.insert(field.id, effective);
            traversal.connect(index, effective, &field.name, false);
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
            if EXCLUDED_TABLE_IDS.contains(&pin.table) {
                continue;
            }
            for edge in &self.outgoing {
                if let Some(physical) = key.strip_prefix(&field_position_key(&edge.key, ""))
                    && let Some(column) = self.visible(physical)
                {
                    if edge.target != pin.table {
                        return Err(data_loss("Incorrect selective source table"));
                    }
                    let saved = traversal.pinned(pin)?;
                    traversal.connect(index, saved, &column.display_name, true);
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
        mut pins: Positions,
    ) -> Result<(), Status> {
        for edge in &self.outgoing {
            if EXCLUDED_TABLE_IDS.contains(&edge.target) {
                continue;
            }
            let Some(column) = self.visible(&edge.column) else {
                continue;
            };
            if let Some(pin) = pins.remove(&edge.key) {
                if pin.table != edge.target {
                    return Err(data_loss("Incorrect nested position table"));
                }
                let nested = traversal.pinned(pin)?;
                traversal.connect(index, nested, &column.display_name, false);
            }
        }
        self.selective(traversal, index, pins)
    }
}

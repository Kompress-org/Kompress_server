use std::collections::BTreeMap;

use common::field_type::FieldType;
use common::proto::kompress::table_definition::LinkMode;
use sqlx::PgConnection;
use tonic::Status;

use super::{
    MAX_MEMBERS, Row, Table, Traversal, oversized, record_fields::Field,
    wire,
};
use crate::catalog::shared::{cell::Cell, row_data::PhysicalRow};
use crate::column_types::{money::money_from_decimal, stored_decimal::StoredDecimal};
use crate::error::{data_loss, database};
use crate::ledgers::numeric::{get_column_ledger_entry, ledger};
use crate::tables_data::ledger_position::movement;
use crate::tables_data::operations::link_positions::CapturedCell;

// These are the assignments still in effect. Boolean and enum ledgers
// replace or remove assignments and do not have a historical stream.
#[derive(sqlx::FromRow)]
struct Posting {
    target_table: i64,
    target_row: i64,
    table_name: String,
    display_name: String,
    field_type: String,
    signed_amount: Option<StoredDecimal>,
    unit: Option<String>,
    flag: Option<bool>,
    option_value: Option<String>,
    effective_on: Option<jiff_sqlx::Date>,
}

impl Posting {
    fn movement(self) -> Result<wire::DuplicateMovement, Status> {
        let value = match (
            self.signed_amount,
            self.unit,
            self.flag,
            self.option_value,
            self.effective_on.as_ref(),
        ) {
            (Some(amount), Some(unit), None, None, None) => {
                let field_type = FieldType::parse(&self.field_type).map_err(data_loss)?;
                if field_type.is_money() {
                    Cell::Money(money_from_decimal(amount.0, &unit).map_err(data_loss)?)
                } else if field_type.is_integer() {
                    Cell::Integer(i64::try_from(amount.0).map_err(data_loss)?)
                } else {
                    Cell::Decimal(amount.0)
                }
            }
            (None, None, Some(value), None, None) => Cell::Boolean(value),
            (None, None, None, Some(value), Some(_)) => Cell::Text(value),
            _ => return Err(data_loss("Incomplete ledger assignment")),
        };
        Ok(wire::DuplicateMovement {
            table_name: self.table_name,
            column: self.display_name,
            target_id: Some(self.target_row),
            value: Some(value.to_proto()),
            effective_on: self.effective_on.map(|day| day.to_jiff().into()),
        })
    }
}

pub(super) async fn contributors(
    conn: &mut PgConnection,
    scope: i64,
    traversal: &mut Traversal,
) -> Result<(), Status> {
    if traversal.main.is_empty() {
        return Ok(());
    }
    let (tables, rows): (Vec<_>, Vec<_>) = traversal.main.iter().map(|r| (r.table, r.id)).unzip();
    let sources = sqlx::query_as::<_, (i64, i64)>(
        "WITH roots AS (SELECT * FROM unnest($1::bigint[], $2::bigint[]) AS ids(target_table_definition_id, target_row_id)),
              sources AS (
                  SELECT source_table_definition_id, source_row_id FROM quantity_ledger_contributions
                  JOIN roots USING (target_table_definition_id, target_row_id)
                  UNION
                  SELECT source_table_definition_id, source_row_id FROM boolean_ledger_contributions
                  JOIN roots USING (target_table_definition_id, target_row_id)
                  UNION
                  SELECT source_table_definition_id, source_row_id FROM enum_ledger_contributions
                  JOIN roots USING (target_table_definition_id, target_row_id)
              )
         SELECT d.id, s.source_row_id FROM sources s JOIN active_table_definitions d ON d.id = s.source_table_definition_id
         WHERE d.schema_id = $3 OR d.is_global ORDER BY d.id, s.source_row_id LIMIT $4",
    )
    .bind(tables).bind(rows).bind(scope).bind(MAX_MEMBERS as i64 + 1)
    .fetch_all(conn).await.map_err(database)?;
    if sources.len() > MAX_MEMBERS {
        return Err(oversized());
    }
    for (table, id) in sources {
        if !traversal.excluded.contains(&table) {
            traversal.direct.insert(Row { table, id });
            traversal.live(table, id)?;
        }
    }
    Ok(())
}

impl Table {
    pub async fn heads(
        &self,
        conn: &mut PgConnection,
        row: i64,
        fields: &[Field],
    ) -> Result<BTreeMap<String, Option<i64>>, Status> {
        let balances = PhysicalRow::from_storage(
            fields
                .iter()
                .filter(|field| self.balances.contains(&field.physical))
                .map(|field| (field.physical.clone(), field.value.clone()))
                .collect(),
        );
        if balances.is_empty() {
            return Ok(BTreeMap::new());
        }
        ledger::column_entry_ids(
            conn,
            self.target.schema_id,
            self.target.table_definition_id,
            row,
            &balances,
        )
        .await
    }

    pub async fn postings(
        &self,
        conn: &mut PgConnection,
        scope: i64,
        traversal: &mut Traversal,
        index: u32,
        row: i64,
        fields: &[Field],
    ) -> Result<Vec<wire::DuplicateMovement>, Status> {
        // Keep individual effects even when multiple postings share a
        // destination. The traversal separately deduplicates their edges.
        let postings = sqlx::query_as::<_, Posting>(
            "WITH postings AS (
                 SELECT source_table_definition_id, source_row_id, target_table_definition_id, target_row_id,
                        target_physical_column, script_id, posting_column_id, effect_index,
                        signed_amount, unit, NULL::boolean AS flag, NULL::text AS option_value, NULL::date AS effective_on
                 FROM quantity_ledger_contributions
                 UNION ALL
                 SELECT source_table_definition_id, source_row_id, target_table_definition_id, target_row_id,
                        target_physical_column, script_id, posting_column_id, effect_index,
                        NULL, NULL, value, NULL, NULL
                 FROM boolean_ledger_contributions
                 UNION ALL
                 SELECT source_table_definition_id, source_row_id, target_table_definition_id, target_row_id,
                        target_physical_column, script_id, posting_column_id, effect_index,
                        NULL, NULL, NULL, value, effective_on
                 FROM enum_ledger_contributions
             )
             SELECT dst.id AS target_table,
                    p.target_row_id AS target_row, dst.table_name, c.display_name, c.field_type,
                    p.signed_amount, p.unit, p.flag, p.option_value, p.effective_on
             FROM postings p
             JOIN active_table_definitions dst ON dst.id = p.target_table_definition_id
             JOIN table_definition_columns c ON c.table_definition_id = dst.id AND c.physical_name = p.target_physical_column
             WHERE p.source_table_definition_id = $1 AND p.source_row_id = $2
               AND (dst.schema_id = $3 OR dst.is_global)
             ORDER BY dst.id, p.target_row_id, c.id, p.script_id, p.posting_column_id, p.effect_index
             LIMIT $4",
        )
        .bind(self.target.table_definition_id)
        .bind(row)
        .bind(scope)
        .bind(MAX_MEMBERS as i64 + 1)
        .fetch_all(&mut *conn)
        .await
        .map_err(database)?;
        if postings.len() > MAX_MEMBERS {
            return Err(oversized());
        }
        let mut assignments = Vec::new();
        for posting in postings {
            if traversal.excluded.contains(&posting.target_table) {
                continue;
            }
            // A COPIED-only target can legitimately have been deleted. Its
            // accepted member is already linked, and the posting still counts.
            let copied = self.outgoing.iter().any(|edge| {
                edge.mode == LinkMode::Copied && edge.target == posting.target_table
                    && fields.iter().any(|f| f.physical == edge.column && f.value.link_id() == Some(posting.target_row))
            });
            if !copied || super::present(conn, posting.target_table, posting.target_row).await? {
                let to = traversal.live(posting.target_table, posting.target_row)?;
                traversal.connect(index, to, &posting.display_name, false);
            }
            assignments.push(posting.movement()?);
        }
        Ok(assignments)
    }
}

impl Table {
    /// Validate each position against its exact table, row and column while
    /// the row is still available. Keep just the immutable id and balance.
    pub async fn save_heads(
        &self,
        conn: &mut PgConnection,
        member: &mut wire::VersionMember,
        heads: BTreeMap<String, Option<i64>>,
        copied: Option<&BTreeMap<String, CapturedCell>>,
    ) -> Result<(), Status> {
        for (physical, head) in heads {
            let name = if let Some(cells) = copied {
                let cell = cells.get(&physical).ok_or_else(|| data_loss("Missing accepted ledger field"))?;
                if !self.visible_copy(&physical, cell) { continue }
                cell.name.clone()
            } else {
                let Some(column) = self.visible(&physical) else { continue };
                column.display_name.clone()
            };
            let position = match head {
                None => wire::LedgerMovement { column: name, ..Default::default() },
                Some(id) => {
                    let entry = get_column_ledger_entry(
                        conn, self.target.schema_id, member.table_id, member.row_id, &physical, id,
                    ).await?;
                    let mut position = movement(name, entry);
                    position.added = None;
                    position.subtracted = None;
                    position.corrects = None;
                    position
                }
            };
            member.movements.push(position);
        }
        Ok(())
    }
}

/// Called after the graph's table permissions have been checked. The head
/// and its stream are append-only. A later write, correction or column rename
/// never changes which entries belong to this version.
pub(crate) async fn hydrate(
    conn: &mut PgConnection,
    graph: &mut wire::RecordVersionGraph,
) -> Result<(), Status> {
    const MAX_MOVEMENTS: usize = 100_000;
    let mut remaining = MAX_MOVEMENTS;
    let mut size = 0;
    for member in &mut graph.members {
        if !member.include_movements || member.baseline {
            continue;
        }
        for position in std::mem::take(&mut member.movements) {
            let Some(head) = position.entry_id else {
                member.movements.push(position);
                continue;
            };
            let rows = sqlx::query(
                "SELECT profile.name AS profile_name, entry.id, entry.corrects_entry_id,
                        entry.source_table_definition_id, entry.source_row_id, entry.source_row_revision,
                        entry.source_script_id, entry.source_effect_index, entry.name,
                        entry.quantity_type::SMALLINT AS quantity_type, entry.unit,
                        entry.subtracted_amount, entry.added_amount, entry.balance, entry.created_at
                 FROM quantity_ledger head
                 JOIN quantity_ledger entry ON entry.schema_id = head.schema_id
                   AND entry.name = head.name AND entry.id <= head.id
                 JOIN schemas profile ON profile.id = entry.schema_id
                 WHERE head.id = $1 ORDER BY entry.id LIMIT $2",
            )
            .bind(head)
            .bind((remaining + 1) as i64)
            .fetch_all(&mut *conn)
            .await
            .map_err(database)?;
            remaining = remaining.checked_sub(rows.len()).ok_or_else(oversized)?;
            let mut last = None;
            for row in rows {
                let item = movement(position.column.clone(), ledger::column_entry_from_row(row)?);
                size += prost::Message::encoded_len(&item);
                if size > super::MAX_GRAPH_BYTES {
                    return Err(oversized());
                }
                last = item.entry_id;
                member.movements.push(item);
            }
            if last != Some(head) {
                return Err(data_loss("Missing saved ledger movement"));
            }
        }
        member.include_movements = false;
    }
    if prost::Message::encoded_len(graph) > super::MAX_GRAPH_BYTES {
        return Err(oversized());
    }
    Ok(())
}

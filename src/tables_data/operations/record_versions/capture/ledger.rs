use std::collections::BTreeMap;

use sqlx::PgConnection;
use tonic::Status;

use super::{
    EXCLUDED_TABLE_IDS, MAX_MEMBERS, Table, Traversal, oversized, row_history::Field, wire,
};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::error::{data_loss, database};
use crate::ledgers::numeric::{column_ledger_name, ledger};
use crate::tables_data::ledger_position::movement;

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
    ) -> Result<(), Status> {
        // Ledger relationships also exist without a visible FK column.
        // Discover the actual posting rows, including declarative postings.
        let postings = sqlx::query_as::<_, (i64, i64, i64, i64, String)>(
            "WITH postings AS (
                 SELECT source_table_definition_id, source_row_id, target_table_definition_id, target_row_id, target_physical_column
                 FROM quantity_ledger_contributions
                 UNION ALL
                 SELECT source_table_definition_id, source_row_id, target_table_definition_id, target_row_id, target_physical_column
                 FROM boolean_ledger_contributions
                 UNION ALL
                 SELECT source_table_definition_id, source_row_id, target_table_definition_id, target_row_id, target_physical_column
                 FROM enum_ledger_contributions
             )
             SELECT DISTINCT src.id, p.source_row_id, dst.id, p.target_row_id, c.display_name
             FROM postings p
             JOIN table_definitions src ON src.id = p.source_table_definition_id
             JOIN table_definitions dst ON dst.id = p.target_table_definition_id
             JOIN table_definition_columns c ON c.table_definition_id = dst.id AND c.physical_name = p.target_physical_column
             WHERE ((p.source_table_definition_id = $1 AND p.source_row_id = $2)
                 OR (p.target_table_definition_id = $1 AND p.target_row_id = $2))
               AND NOT src.deleted AND (src.schema_id = $3 OR src.is_global)
               AND NOT dst.deleted AND (dst.schema_id = $3 OR dst.is_global)
             ORDER BY 1, 2, 3, 4, 5 LIMIT $4",
        )
        .bind(self.target.table_definition_id)
        .bind(row)
        .bind(scope)
        .bind(MAX_MEMBERS as i64 + 1)
        .fetch_all(conn)
        .await
        .map_err(database)?;
        if postings.len() > MAX_MEMBERS {
            return Err(oversized());
        }
        for (src, source_row, dst, target_row, column) in postings {
            if EXCLUDED_TABLE_IDS.contains(&src) || EXCLUDED_TABLE_IDS.contains(&dst) {
                continue;
            }
            let (from, to) = if (src, source_row) == (self.target.table_definition_id, row) {
                (index, traversal.live(dst, target_row)?)
            } else {
                (traversal.live(src, source_row)?, index)
            };
            traversal.connect(from, to, &column, false);
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Movements {
    count: usize,
}

impl Movements {
    pub async fn append(
        &mut self,
        conn: &mut PgConnection,
        table: &Table,
        member: &mut wire::VersionMember,
        heads: BTreeMap<String, Option<i64>>,
    ) -> Result<(), Status> {
        // Bound memory even for a single record with a very long stream.
        const MAX_MOVEMENTS: usize = 100_000;
        for (physical, head) in heads {
            let Some(column) = table.visible(&physical) else {
                continue;
            };
            let Some(head) = head else {
                member.movements.push(wire::LedgerMovement {
                    column: column.display_name.clone(),
                    ..Default::default()
                });
                continue;
            };
            let stream = column_ledger_name(member.table_id, member.row_id, &physical);
            let rows = sqlx::query(
                "SELECT profile.name AS profile_name, entry.id, entry.corrects_entry_id,
                        entry.source_table_definition_id, entry.source_row_id, entry.source_row_revision,
                        entry.source_script_id, entry.source_effect_index, entry.name,
                        entry.quantity_type::SMALLINT AS quantity_type, entry.unit,
                        entry.subtracted_amount, entry.added_amount, entry.balance, entry.created_at
                 FROM quantity_ledger entry
                 JOIN schemas profile ON profile.id = entry.schema_id
                 WHERE entry.schema_id = $1 AND entry.name = $2 AND entry.id <= $3
                 ORDER BY entry.id LIMIT $4",
            )
            .bind(table.target.schema_id)
            .bind(stream)
            .bind(head)
            .bind((MAX_MOVEMENTS + 1 - self.count) as i64)
            .fetch_all(&mut *conn)
            .await
            .map_err(database)?;
            self.count += rows.len();
            if self.count > MAX_MOVEMENTS {
                return Err(oversized());
            }
            let mut last = None;
            for row in rows {
                let item = movement(
                    column.display_name.clone(),
                    ledger::column_entry_from_row(row)?,
                );
                last = item.entry_id;
                member.movements.push(item);
            }
            if last != Some(head) {
                return Err(data_loss("Missing saved ledger movement"));
            }
        }
        Ok(())
    }
}

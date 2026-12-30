use std::collections::BTreeMap;

use common::field_type::FieldType;
use sqlx::PgConnection;
use tonic::Status;

use super::{
    EXCLUDED_TABLE_IDS, MAX_MEMBERS, Membership, Table, Traversal, oversized, row_history::Field,
    wire,
};
use crate::catalog::shared::{cell::Cell, row_data::PhysicalRow};
use crate::column_types::{money::money_from_decimal, stored_decimal::StoredDecimal};
use crate::error::{data_loss, database};
use crate::ledgers::numeric::{column_ledger_name, ledger};
use crate::tables_data::ledger_position::movement;

// These are the assignments still in effect. Boolean and enum ledgers
// replace or remove assignments and do not have a historical stream.
#[derive(sqlx::FromRow)]
struct Posting {
    source_table: i64,
    source_row: i64,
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
        membership: Membership,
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
             SELECT src.id AS source_table, p.source_row_id AS source_row, dst.id AS target_table,
                    p.target_row_id AS target_row, dst.table_name, c.display_name, c.field_type,
                    p.signed_amount, p.unit, p.flag, p.option_value, p.effective_on
             FROM postings p
             JOIN active_table_definitions src ON src.id = p.source_table_definition_id
             JOIN active_table_definitions dst ON dst.id = p.target_table_definition_id
             JOIN table_definition_columns c ON c.table_definition_id = dst.id AND c.physical_name = p.target_physical_column
             WHERE ((p.source_table_definition_id = $1 AND p.source_row_id = $2)
                 OR ($5 AND p.target_table_definition_id = $1 AND p.target_row_id = $2))
               AND (src.schema_id = $3 OR src.is_global)
               AND (dst.schema_id = $3 OR dst.is_global)
             ORDER BY src.id, p.source_row_id, dst.id, p.target_row_id, c.id, p.script_id, p.posting_column_id, p.effect_index
             LIMIT $4",
        )
        .bind(self.target.table_definition_id)
        .bind(row)
        .bind(scope)
        .bind(MAX_MEMBERS as i64 + 1)
        .bind(membership == Membership::Main)
        .fetch_all(conn)
        .await
        .map_err(database)?;
        if postings.len() > MAX_MEMBERS {
            return Err(oversized());
        }
        let mut assignments = Vec::new();
        for posting in postings {
            if EXCLUDED_TABLE_IDS.contains(&posting.source_table)
                || EXCLUDED_TABLE_IDS.contains(&posting.target_table)
            {
                continue;
            }
            let from = traversal.live(posting.source_table, posting.source_row)?;
            let to = traversal.live(posting.target_table, posting.target_row)?;
            traversal.connect(from, to, &posting.display_name, false);
            if from == index {
                assignments.push(posting.movement()?);
            }
        }
        Ok(assignments)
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
        membership: Membership,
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
                   AND ($5 OR entry.id = $3)
                 ORDER BY entry.id LIMIT $4",
            )
            .bind(table.target.schema_id)
            .bind(stream)
            .bind(head)
            .bind((MAX_MOVEMENTS + 1 - self.count) as i64)
            .bind(membership != Membership::Reference)
            .fetch_all(&mut *conn)
            .await
            .map_err(database)?;
            self.count += rows.len();
            if self.count > MAX_MOVEMENTS {
                return Err(oversized());
            }
            let mut last = None;
            for row in rows {
                let mut item = movement(
                    column.display_name.clone(),
                    ledger::column_entry_from_row(row)?,
                );
                // A reference carries the balance and its exact position.
                // The change at that position can belong to another order.
                if membership == Membership::Reference {
                    item.added = None;
                    item.subtracted = None;
                    item.corrects = None;
                }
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

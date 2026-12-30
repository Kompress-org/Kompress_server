use crate::catalog::shared::cell::Cell;
use crate::ledgers::numeric::ColumnLedgerEntry;
use common::proto::kompress::tables_data::{LedgerMovement, record_timestamp};

use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::catalog::shared::row_data::ColumnNames;
use common::proto::kompress::table_definition::ColumnDefinition;
use std::collections::BTreeSet;
use tonic::Status;

pub(crate) async fn ledger_column_names(
    conn: &mut sqlx::PgConnection,
    table_id: i64,
    columns: &[TableColumnMapping],
) -> Result<BTreeSet<String>, Status> {
    if !columns.iter().any(|column| column.field_type.is_numeric()) {
        return Ok(BTreeSet::new());
    }
    let stored = crate::catalog::repo::tables::columns_by_id(conn, table_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::database)?;
    let declarations: Vec<ColumnDefinition> =
        serde_json::from_value(stored).map_err(crate::error::internal)?;
    if !declarations.iter().any(|column| column.quantity_ledger) {
        return Ok(BTreeSet::new());
    }
    let names = ColumnNames::from_mappings(columns)?;
    declarations
        .iter()
        .filter(|column| column.quantity_ledger)
        .map(|column| names.physical(&column.name).map(str::to_owned))
        .collect()
}

pub(super) fn movement(column: String, entry: ColumnLedgerEntry) -> LedgerMovement {
    match entry {
        ColumnLedgerEntry::Quantity(e) => LedgerMovement {
            column, entry_id: Some(e.id), corrects: e.corrects_entry_id, created_at: Some(record_timestamp(e.created_at)),
            balance: Some(Cell::Decimal(e.balance).to_proto()), unit: e.unit,
            added: e.add.map(|v| Cell::Decimal(v).to_proto()),
            subtracted: e.subtract.map(|v| Cell::Decimal(v).to_proto()),
        },
        ColumnLedgerEntry::Money(e) => LedgerMovement {
            column, entry_id: Some(e.id), corrects: e.corrects_entry_id, created_at: Some(record_timestamp(e.created_at)),
            balance: Some(Cell::Money(e.balance).to_proto()), unit: String::new(),
            added: e.add.map(|v| Cell::Money(v).to_proto()),
            subtracted: e.subtract.map(|v| Cell::Money(v).to_proto()),
        },
    }
}

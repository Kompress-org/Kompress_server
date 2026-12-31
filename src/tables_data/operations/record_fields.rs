use std::collections::{HashMap, HashSet};
use common::field_type::FieldType;
use common::proto::kompress::tables_data::RecordFieldKind;
use sqlx::{PgConnection, Row, postgres::PgRow};
use tonic::{Code, Status};

use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::catalog::shared::option_aliases::OutputAliases;
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::catalog::shared::table_source::TableSource;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{PhysicalRow, read_stored_row, stored_row_select};
use crate::column_types::row_currency::currency_on_row;
use crate::column_types::storage::Storage;
use crate::column_types::temporal::TemporalKind;
use crate::error::internal;

pub(in crate::tables_data) struct Field {
    pub id: i64,
    pub physical: String,
    pub name: String,
    pub field_type: FieldType,
    pub currency: Option<&'static rusty_money::iso::Currency>,
    pub value: Cell,
}

fn currency(code: Option<&str>) -> Result<Option<&'static rusty_money::iso::Currency>, Status> {
    code.map(common::iso_money::require_iso_currency_code).transpose().map_err(crate::error::data_loss)
}

impl Field {
    pub(super) fn public_cell(&self, aliases: &OutputAliases, current_name: &str) -> Cell {
        if let Cell::Text(value) = &self.value
            && let Some(alias) = aliases.get(current_name).and_then(|options| options.get(value))
        {
            return Cell::Text(alias.clone());
        }
        self.value.clone()
    }
}

pub(crate) fn public_type(field_type: &FieldType) -> RecordFieldKind {
    use RecordFieldKind as Kind;
    match field_type {
        FieldType::Currency => Kind::Currency,
        FieldType::EnumLedger(_) => Kind::EnumLedger,
        _ => match Storage::of(field_type) {
            Some(Storage::Text) => Kind::Text,
            Some(Storage::Boolean) => Kind::Boolean,
            Some(Storage::Integer) => Kind::Integer,
            Some(Storage::BigInt) => Kind::BigInteger,
            Some(Storage::Decimal) => Kind::Decimal,
            Some(Storage::Money) => Kind::Money,
            Some(Storage::Link) => Kind::Link,
            Some(Storage::Temporal(temporal)) => match temporal.kind() {
                TemporalKind::Date => Kind::Date,
                TemporalKind::Time => Kind::Time,
                TemporalKind::Instant => Kind::Instant,
                TemporalKind::RawDateTime => Kind::RawDatetime,
                TemporalKind::Duration => Kind::Duration,
                TemporalKind::Period => Kind::Period,
            },
            None => Kind::Unspecified,
        },
    }
}

fn describe(
    columns: &[TableColumnMapping],
    visibility: &crate::capabilities::ColumnVisibility,
    row: &PgRow,
    typed: &PhysicalRow<Cell>,
) -> Result<Vec<Field>, Status> {
    let mut fields = Vec::new();
    for column in columns {
        let physical = &column.physical_name;
        if common::system_column::is_internal_column(physical)
            || !visibility.is_visible(&column.display_name)
        {
            continue;
        }
        let code = if column.field_type.is_money() {
            currency_on_row(row, &column.field_type, column.currency.as_deref(), &column.row_currency)?
        } else {
            None
        };
        fields.push(Field {
            id: column.id,
            physical: physical.clone(),
            name: column.display_name.clone(),
            field_type: column.field_type.clone(),
            currency: currency(code.as_deref())?,
            value: typed.get(physical).cloned().ok_or_else(|| internal("Missing typed history field"))?,
        });
    }
    Ok(fields)
}

pub(in crate::tables_data) struct Live {
    pub revision: i64,
    pub fields: Vec<Field>,
}

pub(in crate::tables_data) async fn live_fields(
    conn: &mut PgConnection,
    table: &ResolvedTable,
    source: &TableSource,
    row_id: i64,
    columns: &[TableColumnMapping],
    visibility: &crate::capabilities::ColumnVisibility,
) -> Result<Option<Live>, Status> {
    let types = columns.iter().filter(|c| !common::system_column::is_internal_column(&c.physical_name))
        .map(|column| (column.physical_name.clone(), column.field_type.clone()))
        .collect::<HashMap<_, _>>();
    let required = types.keys().cloned().collect::<HashSet<_>>();
    let mut selected = required.clone();
    selected.insert("row_revision".to_owned());
    let select = stored_row_select(conn, table.table_definition_id, &selected, &types, columns, "live.").await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {select} FROM {} live WHERE live.id = $1 AND NOT live.deleted",
        source.read_sql(),
    )))
    .bind(row_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(internal)?;
    let Some(row) = row else { return Ok(None) };
    let typed = read_stored_row(&row, &required, &types, columns)?;
    Ok(Some(Live {
        revision: row.try_get("row_revision").map_err(internal)?,
        fields: describe(columns, visibility, &row, &typed)?,
    }))
}

pub(super) fn missing() -> Status {
    crate::i18n::status(Code::NotFound, "server-004fac34ae2c")
}

//! Preserve the field identities and display schema alongside the business
//! values. A saved row must remain readable after renaming or dropping a
//! column, without interpreting a newly added column as a historical null.
use std::collections::{BTreeMap, HashMap, HashSet};

use common::field_type::FieldType;
use common::proto::kompress::common::CellValue;
use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::{
    GetTableDataVersionRequest, RecordFieldKind, RowHistoryField, RowHistoryLink, RowHistoryResponse, RowHistoryVersion,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgConnection, PgPool, Row, postgres::PgRow};
use tonic::{Code, Status};

use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::option_aliases::{self, OutputAliases};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::table_resolution::{ResolvedTable, require_data_scope, resolve_visible_table};
use crate::catalog::shared::table_source::{self, TableSource};
use crate::column_types::row_currency::currency_on_row;
use crate::column_types::storage::Storage;
use crate::column_types::temporal::TemporalKind;
use crate::error::internal;
use crate::tables_data::source_extra_columns;

const FIELDS: &str = "$history_fields";

// Storage descriptors are decoded once. Business decisions compare FieldType,
// typed values and validated currencies, including the currency of a NULL amount.
#[derive(Serialize, Deserialize)]
pub(super) struct StoredField {
    pub id: i64,
    pub physical: String,
    name: String,
    pub field_type: FieldType,
    #[serde(skip_serializing_if = "Option::is_none")]
    currency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<CellValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_alias: Option<String>,
}

pub(super) struct Field {
    pub id: i64,
    pub physical: String,
    pub name: String,
    pub field_type: FieldType,
    pub currency: Option<&'static rusty_money::iso::Currency>,
    pub value: Cell,
    display_alias: Option<String>,
}

fn currency(code: Option<&str>) -> Result<Option<&'static rusty_money::iso::Currency>, Status> {
    code.map(common::iso_money::require_iso_currency_code).transpose().map_err(crate::error::data_loss)
}

impl Field {
    pub(super) fn can_restore_into(&self, current: &Self) -> bool {
        self.id == current.id && self.physical == current.physical
            && self.field_type == current.field_type && self.currency == current.currency
    }

    pub(super) fn public_cell(&self, aliases: &OutputAliases, current_name: &str) -> Cell {
        if let Cell::Text(value) = &self.value
            && let Some(alias) = aliases.get(current_name).and_then(|options| options.get(value))
        {
            return Cell::Text(alias.clone());
        }
        self.value.clone()
    }

    pub(super) fn history_field(&self, current_name: Option<String>) -> RowHistoryField {
        let value = match &self.display_alias {
            Some(alias) => Cell::Text(alias.clone()).to_proto(),
            None => self.value.to_proto(),
        };
        RowHistoryField {
            key: self.id,
            name: self.name.clone(),
            field_type: public_type(&self.field_type).into(),
            value: Some(value),
            unavailable: false,
            current_name,
        }
    }

    fn stored(self, snapshot: &Value, aliases: &OutputAliases) -> StoredField {
        let display_alias = match &self.value {
            Cell::Text(value) if crate::column_types::registry::program_options(&self.field_type).is_none() => {
                aliases.get(&self.name).and_then(|options| options.get(value)).cloned()
            }
            _ => None,
        };
        // Reuse ordinary text in the physical snapshot. Projections and a
        // captured NULL need an explicit variant, even with a raw override.
        let value = match &self.value {
            Cell::Text(text) if snapshot.get(&self.physical).and_then(Value::as_str) == Some(text.as_str()) => None,
            cell => Some(cell.to_proto()),
        };
        StoredField {
            id: self.id, physical: self.physical, name: self.name, field_type: self.field_type,
            currency: self.currency.map(|code| code.iso_alpha_code.to_owned()), value, display_alias,
        }
    }
}

impl StoredField {
    fn decode(self, snapshot: &Value) -> Result<Field, Status> {
        let currency = currency(self.currency.as_deref())?;
        let invalid = || crate::error::data_loss("History value does not match its saved column");
        let value = match self.value {
            Some(cell) => Cell::from_stored(cell, &self.field_type, self.currency.as_deref(), &self.name)?,
            None => {
                let raw = snapshot.get(&self.physical).ok_or_else(invalid)?;
                Cell::from_snapshot(raw, &self.field_type, self.currency.as_deref(), &self.name)?
            }
        };
        if self.display_alias.is_some() && !matches!(&value, Cell::Text(_)) { return Err(invalid()) }
        let display_alias = match &value {
            Cell::Text(text) if crate::column_types::registry::program_options(&self.field_type).is_some() => {
                option_aliases::program_label(&self.field_type, text).map(str::to_owned)
            }
            _ => self.display_alias,
        };
        Ok(Field {
            id: self.id, physical: self.physical, name: self.name, field_type: self.field_type,
            currency, value, display_alias,
        })
    }
}

/// Keep module names, option sets and link targets out of the public formatter.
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

pub(super) struct HistoryColumns {
    types: HashMap<String, FieldType>,
    required: HashSet<String>,
}

impl HistoryColumns {
    pub(super) fn new(columns: &[TableColumnMapping]) -> Self {
        let types = columns.iter().filter(|c| !common::system_column::is_internal_column(&c.physical_name))
            .map(|column| (column.physical_name.clone(), column.field_type.clone()))
            .collect::<HashMap<_, _>>();
        let required = types.keys().cloned().collect();
        Self { types, required }
    }

    pub(super) async fn select(
        &self, conn: &mut PgConnection, table: i64, columns: &[TableColumnMapping],
        versions: &[String], qualifier: &str,
    ) -> Result<String, Status> {
        let mut selected = self.required.clone();
        selected.extend(versions.iter().cloned());
        selected.extend(["version", "row_revision", "created_at"].map(str::to_owned));
        let sql = stored_row_select(conn, table, &selected, &self.types, columns, qualifier).await?;
        Ok(sql)
    }

    pub(super) fn read(&self, row: &PgRow, columns: &[TableColumnMapping]) -> Result<PhysicalRow<Cell>, Status> {
        read_stored_row(row, &self.required, &self.types, columns)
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
            display_alias: None,
        });
    }
    Ok(fields)
}

pub(super) struct Live {
    pub version: i64,
    pub revision: i64,
    pub fields: Vec<Field>,
    versions: HashMap<String, i64>,
    suspended: Option<Value>,
}

pub(super) async fn live_fields(
    conn: &mut PgConnection,
    table: &ResolvedTable,
    source: &TableSource,
    row_id: i64,
    columns: &[TableColumnMapping],
    visibility: &crate::capabilities::ColumnVisibility,
) -> Result<Option<Live>, Status> {
    let extra = source_extra_columns(conn, table.table_definition_id).await?;
    let selection = HistoryColumns::new(columns);
    let select = selection.select(conn, table.table_definition_id, columns, &extra, "live.").await?;
    let held = crate::catalog::shared::link_paths::suspension_sql(
        table.schema_id, table.table_definition_id, "live.id",
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {select}, {held} AS __held FROM {} live WHERE live.id = $1 AND NOT live.deleted",
        source.read_sql(),
    )))
    .bind(row_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(internal)?;
    let Some(row) = row else { return Ok(None) };
    let typed = selection.read(&row, columns)?;
    let mut versions = HashMap::new();
    for key in extra {
        if let Some(version) = row.try_get::<Option<i64>, _>(key.as_str()).map_err(internal)? {
            versions.insert(key, version);
        }
    }
    let fields = describe(columns, visibility, &row, &typed)?;
    Ok(Some(Live {
        version: row.try_get("version").map_err(internal)?,
        revision: row.try_get("row_revision").map_err(internal)?,
        fields,
        versions,
        suspended: row.try_get("__held").map_err(internal)?,
    }))
}

pub(super) async fn capture_fields(
    conn: &mut PgConnection,
    table: &ResolvedTable,
    source: &TableSource,
    row_id: i64,
    stored: &[TableColumnMapping],
    projected: Option<&[TableColumnMapping]>,
    row: &PgRow,
    typed: &PhysicalRow<Cell>,
    snapshot: &mut Value,
) -> Result<(), Status> {
    let visibility = crate::capabilities::for_table_on(conn, table.table_definition_id).await?
        .column_visibility(&table.table_name, projected.unwrap_or(stored))?;
    let mut fields = if let Some(all) = projected {
        // The physical row lock is already held. Resolve virtual fields in
        // this transaction, at the same instant as their stored inputs.
        live_fields(conn, table, source, row_id, all, &visibility).await?
            .ok_or_else(missing)?.fields
    } else {
        describe(stored, &visibility, row, typed)?
    };
    // Module bindings (such as accounting numbers) are internal identities
    // whose public labels may change independently. Do not preserve an id as
    // a historical label, or expose a future label for an old generation.
    let bindings = crate::capabilities::registry().value_bindings(conn, table.table_definition_id).await?;
    let bound = bindings.import_bindings();
    fields.retain(|field| !bound.iter().any(|binding| binding.physical_name == field.physical));
    let aliases = option_aliases::load_output_aliases(&mut *conn, table.table_definition_id).await?;
    let fields = fields.into_iter().map(|field| field.stored(snapshot, &aliases)).collect::<Vec<_>>();
    snapshot[FIELDS] = serde_json::to_value(fields).map_err(internal)?;
    Ok(())
}

pub(super) fn missing() -> Status {
    crate::i18n::status(Code::NotFound, "server-004fac34ae2c")
}

pub(super) async fn snapshot(
    conn: &mut PgConnection,
    table_id: i64,
    row_id: i64,
    version: i64,
) -> Result<Option<Value>, Status> {
    Ok(super::row_versioning::verified_snapshot(conn, table_id, row_id, version).await?
        .map(|(snapshot, _)| snapshot))
}

/// Legacy snapshots without descriptors can only identify fields still
/// present by physical key. Never guess removed fields or historical names.
pub(super) fn saved_fields(
    snapshot: &Value,
    columns: &[TableColumnMapping],
    visibility: &crate::capabilities::ColumnVisibility,
) -> Result<Vec<Field>, Status> {
    let mut fields: Vec<StoredField> = match snapshot.get(FIELDS) {
        Some(schema) => serde_json::from_value(schema.clone()).map_err(crate::error::data_loss)?,
        None => columns.iter().filter(|c| {
            !common::system_column::is_internal_column(&c.physical_name)
                // Without a descriptor we cannot prove the original currency.
                && !c.field_type.is_money()
                && snapshot.get(&c.physical_name).is_some()
        }).map(|column| StoredField {
            id: column.id,
            physical: column.physical_name.clone(),
            name: column.display_name.clone(),
            field_type: column.field_type.clone(),
            currency: column.currency.clone(),
            value: None,
            display_alias: None,
        }).collect(),
    };
    let current: BTreeMap<_, _> = columns.iter().map(|column| (column.id, column)).collect();
    fields.retain(|field| {
        current.get(&field.id).is_none_or(|column| visibility.is_visible(&column.display_name))
            && !common::system_column::is_internal_column(&field.physical)
    });
    fields.into_iter().map(|field| field.decode(snapshot)).collect()
}

fn present(
    fields: Vec<Field>,
    columns: &[TableColumnMapping],
    visibility: &crate::capabilities::ColumnVisibility,
) -> Result<Vec<RowHistoryField>, Status> {
    let mut current: BTreeMap<_, _> = columns.iter().filter(|column| {
        !common::system_column::is_internal_column(&column.physical_name)
            && visibility.is_visible(&column.display_name)
    }).map(|column| (column.id, column)).collect();
    let mut out = Vec::with_capacity(fields.len());
    for field in fields {
        let current_name = current.remove(&field.id).map(|column| column.display_name.clone());
        out.push(field.history_field(current_name));
    }
    out.extend(current.values().map(|column| RowHistoryField {
        key: column.id,
        name: column.display_name.clone(),
        current_name: Some(column.display_name.clone()),
        field_type: public_type(&column.field_type).into(),
        value: None,
        unavailable: true,
    }));
    Ok(out)
}

async fn links(
    conn: &mut PgConnection,
    table_id: i64,
    readable: &HashSet<i64>,
    fields: &[Field],
    saved: Option<&Value>,
    live: Option<&Live>,
) -> Result<Vec<RowHistoryLink>, Status> {
    if readable.is_empty() {
        return Ok(Vec::new());
    }
    let definitions: Vec<(i64, i64, String, String, i16)> = sqlx::query_as(
        "SELECT link.column_id, target.id, target.table_name, link.version_column_name, link.mode
         FROM table_definition_links link
         JOIN table_definitions target ON target.id = link.linked_table_id AND NOT target.deleted
         WHERE link.source_table_id = $1 ORDER BY link.column_id",
    ).bind(table_id).fetch_all(conn).await.map_err(internal)?;
    let fields = fields.iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
    let mut links = Vec::new();
    for (column_id, target, table_name, version_column, mode) in definitions {
        if !readable.contains(&target) { continue }
        let Some(field) = fields.get(&column_id) else { continue };
        let Some(id) = field.value.link_id() else { continue };
        let version = if let Some(snapshot) = saved {
            // Follow only the same target. Reusing an alias or changing a
            // column's target cannot make an old id belong to a different table.
            if let Some(position) = snapshot["$link_positions"].get(&version_column) {
                if position["table"].as_i64() != Some(target) || position["id"].as_i64() != Some(id) {
                    continue;
                }
                position["version"].as_i64().filter(|version| *version > 0)
            } else {
                // Older live LOOKUPs did not record an effective generation.
                // A stored link counter alone cannot prove what they showed.
                let mode = crate::table_definition::models::parse_link_mode(mode)?;
                let held = snapshot["$suspended_lookups"]["$links"].get(&version_column)
                    .and_then(Value::as_i64);
                held.or_else(|| {
                    if mode != LinkMode::Copied { return None }
                    snapshot.get(&version_column).and_then(Value::as_i64)
                }).filter(|version| *version > 0)
            }
        } else if let Some(current) = live {
            let mode = crate::table_definition::models::parse_link_mode(mode)?;
            if mode == LinkMode::Copied {
                current.versions.get(&version_column).copied()
            } else {
                Some(current.suspended.as_ref()
                    .and_then(|held| held["$links"].get(&version_column))
                    .and_then(Value::as_i64).unwrap_or_default())
            }
        } else {
            None
        };
        if let Some(version) = version {
            links.push(RowHistoryLink { column: field.name.clone(), table_name, id, version });
        }
    }
    Ok(links)
}

pub(crate) async fn get(
    pool: &PgPool,
    request: GetTableDataVersionRequest,
    authorized_table_id: i64,
    readable: &HashSet<i64>,
) -> Result<RowHistoryResponse, Status> {
    if request.id < 1 || request.version < 0 {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-b89bcb2411b4"));
    }
    let mut tx = pool.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx).await.map_err(internal)?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let table = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    let table_id = table.table_definition_id;
    if table_id != authorized_table_id { return Err(missing()) }
    let columns = load_table_column_mappings(&mut *tx, table_id, &[]).await.map_err(internal)?;
    let visibility = crate::capabilities::for_table_on(&mut tx, table_id).await?
        .column_visibility(&table.table_name, &columns)?;
    let source = table_source::load(&mut *tx, table_id).await?;
    let versions: Vec<(i64, jiff_sqlx::Timestamp)> = sqlx::query_as(
        "SELECT version_number, saved_at FROM table_row_versions
         WHERE table_definition_id = $1 AND source_row_id = $2 AND explicit_save ORDER BY version_number DESC",
    ).bind(table_id).bind(request.id).fetch_all(&mut *tx).await.map_err(internal)?;
    let saved = if request.version > 0 {
        snapshot(&mut tx, table_id, request.id, request.version).await?
    } else {
        None
    };
    let from_archive = saved.is_some();
    let (current_version, schema_captured, mut fields, links) = if let Some(saved) = saved {
        // Reading the original snapshot must not rehydrate today's schema,
        // including new mandatory fields or changed live LOOKUPs.
        let current: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT version FROM {} WHERE id = $1 AND NOT deleted AND {}",
            source.physical_relation(), source.scope_predicate(),
        ))).bind(request.id).fetch_optional(&mut *tx).await.map_err(internal)?;
        let fields = saved_fields(&saved, &columns, &visibility)?;
        let links = links(&mut tx, table_id, readable, &fields, Some(&saved), None).await?;
        (current.unwrap_or_default(), saved.get(FIELDS).is_some(), fields, links)
    } else {
        let live = live_fields(&mut tx, &table, &source, request.id, &columns, &visibility)
            .await?.ok_or_else(missing)?;
        if request.version != 0 && request.version != live.version { return Err(missing()) }
        let links = links(&mut tx, table_id, readable, &live.fields, None, Some(&live)).await?;
        (live.version, true, live.fields, links)
    };
    let saved = from_archive;
    if !saved || !schema_captured {
        let aliases = option_aliases::load_output_aliases(&mut *tx, table_id).await?;
        let bindings = crate::capabilities::registry().value_bindings(&mut tx, table_id).await?;
        let bound = bindings.import_bindings();
        if saved {
            fields.retain(|field| !bound.iter().any(|binding| binding.physical_name == field.physical));
        } else if !bound.is_empty() {
            // Module output resolution takes a pool connection. Release the
            // read transaction first, including on single-connection pools.
            tx.commit().await.map_err(internal)?;
            // The module display API resolves only its bound identifiers.
            // Never route unrelated prices or timestamps through that text map.
            let bound_field = |field: &Field| bound.iter().any(|b| b.physical_name == field.physical);
            let mut values = fields.iter().filter(|field| bound_field(field))
                .filter(|field| !matches!(field.value, Cell::Empty))
                .map(|field| (field.name.clone(), field.value.to_string()))
                .collect::<HashMap<_, _>>();
            bindings.expose_output(pool, &request.profile_name, request.id, &mut values).await?;
            for field in fields.iter_mut().filter(|field| bound_field(field)) {
                field.value = values.remove(bindings.expose_name(&field.name)).map_or(Cell::Empty, Cell::Text);
                field.field_type = FieldType::Text;
            }
        }
        for field in &mut fields {
            field.value = field.public_cell(&aliases, &field.name);
        }
    }
    Ok(RowHistoryResponse {
        current_version,
        schema_captured,
        fields: present(fields, &columns, &visibility)?,
        versions: versions.into_iter().map(|(version, saved_at)| RowHistoryVersion {
            version, saved_at: Some(common::proto::kompress::tables_data::record_timestamp(saved_at.to_jiff())),
        }).collect(),
        links,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn column(id: i64, alias: &str) -> TableColumnMapping {
        TableColumnMapping {
            id,
            ordinal: id as i32,
            physical_name: format!("col_{id}"),
            display_name: alias.to_owned(),
            field_type: common::field_type::FieldType::Text,
            rounding: common::money::MoneyRounding::None,
            currency: None,
            row_currency: Default::default(),
            generated_from_physical_column: None,
            generated_role: None,
        }
    }

    #[test]
    fn history_uses_current_register_names_without_saving_them() {
        let saved = json!({
            "col_1": "sk",
            "$history_fields": [
                {"id": 1, "name": "Origin", "physical": "col_1", "field_type": "company_source", "display_alias": "SK/CZ (RPO / ARES)"}
            ],
        });
        let mut source = column(1, "Register");
        source.field_type = FieldType::CompanySource;
        let visibility = crate::capabilities::ColumnVisibility::default();
        let mut fields = saved_fields(&saved, &[source], &visibility).unwrap();
        let field = fields.remove(0);
        assert_eq!(field.history_field(None).value, Some(Cell::Text("Slovakia (RPO)".into()).to_proto()));
        let aliases = OutputAliases::from([("Origin".into(), std::collections::HashMap::from([
            ("sk".into(), "Slovakia (RPO)".into()),
        ]))]);
        assert!(field.stored(&saved, &aliases).display_alias.is_none());
    }

    #[test]
    fn history_keeps_saved_option_labels_and_restore_uses_current_public_input() {
        use crate::catalog::shared::cell::Cell;
        let saved = json!({
            "col_1": "internal",
            "$history_fields": [
                {"id": 1, "name": "Status", "physical": "col_1", "field_type": "text", "display_alias": "Ready"}
            ],
        });
        let columns = [column(1, "Stage")];
        let visibility = crate::capabilities::ColumnVisibility::default();
        let fields = saved_fields(&saved, &columns, &visibility).unwrap();
        let aliases = OutputAliases::from([("Stage".into(), std::collections::HashMap::from([
            ("internal".into(), "Prepared".into()),
        ]))]);
        assert_eq!(fields[0].public_cell(&aliases, "Stage"), Cell::Text("Prepared".into()));
        assert_eq!(present(fields, &columns, &visibility).unwrap()[0].value, Some(Cell::Text("Ready".into()).to_proto()));
        assert_eq!(public_type(&FieldType::parse("instant(3)").unwrap()), RecordFieldKind::Instant);
        assert_eq!(public_type(&FieldType::Link("hidden".into())), RecordFieldKind::Link);
    }

    #[test]
    fn history_uses_the_captured_currency_and_distinguishes_empty_text_from_null() {
        use common::proto::kompress::common::cell_value::Kind;
        let saved = json!({
            "price": "150.00", "note": "", "quantity": null,
            "$history_fields": [
                {"id": 1, "name": "Price", "physical": "price", "field_type": "money", "currency": "EUR"},
                {"id": 2, "name": "Note", "physical": "note", "field_type": "text"},
                {"id": 3, "name": "Count", "physical": "quantity", "field_type": "int"}
            ]
        });
        let mut current = column(1, "Price");
        current.field_type = common::field_type::FieldType::Money;
        current.currency = Some("USD".into());
        let columns = [current];
        let visibility = crate::capabilities::ColumnVisibility::default();
        let fields = present(saved_fields(&saved, &columns, &visibility).unwrap(), &columns, &visibility).unwrap();
        let kind = |index: usize| fields[index].value.as_ref().unwrap().kind.clone().unwrap();
        assert!(matches!(kind(0), Kind::Money(m) if m.amount == "150.00" && m.currency == "EUR"));
        assert_eq!(kind(1), Kind::Text(String::new()));
        assert!(matches!(kind(2), Kind::Empty(_)));

        let missing_currency = json!({ "col_1": "150.00" });
        let unknown = saved_fields(&missing_currency, &columns, &visibility).unwrap();
        let unavailable = present(unknown, &columns, &visibility).unwrap();
        assert!(unavailable[0].unavailable);
        assert!(unavailable[0].value.is_none());
    }

    #[test]
    fn history_distinguishes_renames_removals_reused_aliases_and_nulls() {
        let saved = json!({
            "col_1": "original", "col_2": "removed", "col_3": null,
            "$history_fields": [
                {"id": 1, "name": "Old", "physical": "col_1", "field_type": "text"},
                {"id": 2, "name": "Reused", "physical": "col_2", "field_type": "text"},
                {"id": 3, "name": "Nullable", "physical": "col_3", "field_type": "text"},
                {"id": 5, "name": "Hidden", "physical": "col_5", "field_type": "text", "value": Cell::Text("omit".into()).to_proto()}
            ],
        });
        let columns = [column(1, "New"), column(3, "Nullable"), column(4, "Reused"), column(5, "Hidden")];
        let mut visibility = crate::capabilities::ColumnVisibility::default();
        visibility.hide("Hidden");
        use crate::catalog::shared::cell::Cell;
        let fields = present(saved_fields(&saved, &columns, &visibility).unwrap(), &columns, &visibility).unwrap();
        assert_eq!(fields.len(), 4);
        assert_eq!(fields[0].name, "Old");
        assert_eq!(fields[0].current_name.as_deref(), Some("New"));
        assert_eq!(fields[1].value, Some(Cell::Text("removed".into()).to_proto()));
        assert_eq!(fields[1].current_name, None);
        assert!(!fields[2].unavailable);
        assert_eq!(fields[2].value, Some(Cell::Empty.to_proto()));
        assert_eq!(fields[3].value, None);
        assert!(fields[3].unavailable);
        assert_ne!(fields[1].key, fields[3].key);
    }
}

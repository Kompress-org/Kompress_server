//! Preserve the field identities and display schema alongside the business
//! values. A saved row must remain readable after renaming or dropping a
//! column, without interpreting a newly added column as a historical null.
use std::collections::{BTreeMap, HashSet};

use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::{
    GetTableDataVersionRequest, RowHistoryField, RowHistoryLink, RowHistoryResponse, RowHistoryVersion,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgConnection, PgPool, Row, ValueRef, postgres::PgRow};
use tonic::{Code, Status};

use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::option_aliases::{self, OutputAliases};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_resolution::{ResolvedTable, require_data_scope, resolve_visible_table};
use crate::catalog::shared::table_source::{self, TableSource};
use crate::column_types::row_currency::{CurrencySources, currency_on_row};
use crate::error::internal;
use crate::tables_data::{source_extra_columns, source_row_strings, source_string_select};

const FIELDS: &str = "$history_fields";

#[derive(Serialize, Deserialize)]
pub(super) struct Field {
    pub id: i64,
    pub physical: String,
    pub name: String,
    pub field_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    // Store rendered canonical data only for projections and values whose
    // stored representation differs. Large plain text remains in one place.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_alias: Option<String>,
}

impl Field {
    pub(super) fn cell(&self, value: Option<&str>) -> Result<crate::catalog::shared::cell::Cell, Status> {
        let kind = crate::table_definition::models::decode_field_type(&self.field_type, &self.name).map_err(internal)?;
        crate::catalog::shared::cell::Cell::from_snapshot(value, &kind, self.currency.as_deref(), &self.name)
    }

    pub(super) fn public_cell(
        &self, aliases: &OutputAliases, current_name: &str,
    ) -> Result<crate::catalog::shared::cell::Cell, Status> {
        self.cell(self.public_value(aliases, current_name).as_deref())
    }

    pub(super) fn public_value(&self, aliases: &OutputAliases, current_name: &str) -> Option<String> {
        let value = self.value.as_ref()?;
        Some(aliases.get(current_name).and_then(|options| options.get(value)).unwrap_or(value).clone())
    }
}

// Column type arguments include link targets and internal option values.
// The public formatter needs just the type name. Restoration still compares
// the complete, private type declarations.
pub(super) fn public_type(declaration: &str) -> String {
    declaration.split('(').next().unwrap_or(declaration).to_owned()
}

fn scalar(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(value) => Some(value.clone()),
        other => Some(other.to_string()),
    }
}

fn describe(
    columns: &[TableColumnMapping],
    visibility: &crate::capabilities::ColumnVisibility,
    row: &PgRow,
    typed: &PhysicalRow<String>,
) -> Result<Vec<Field>, Status> {
    let mut fields = Vec::new();
    for column in columns {
        let physical = &column.physical_name;
        if common::system_column::is_internal_column(physical)
            || !visibility.is_visible(&column.display_name)
        {
            continue;
        }
        let currency = currency_on_row(
            row, &column.field_type, column.currency.as_deref(), &column.row_currency,
        )?;
        let value = if row.try_get_raw(physical.as_str()).map_err(internal)?.is_null() {
            None
        } else {
            Some(typed.get(physical).cloned().ok_or_else(|| internal("Missing typed history field"))?)
        };
        fields.push(Field {
            id: column.id,
            physical: physical.clone(),
            name: column.display_name.clone(),
            field_type: column.field_type.to_string(),
            currency,
            value,
            display_alias: None,
        });
    }
    Ok(fields)
}

pub(super) struct Live {
    pub version: i64,
    pub revision: i64,
    pub fields: Vec<Field>,
    versions: PhysicalRow<String>,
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
    let currency = CurrencySources::load(conn, table.table_definition_id, columns).await?;
    let select = source_string_select(columns, &extra, "live", &currency)?;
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
    let typed = source_row_strings(&row, columns, &extra)?;
    let fields = describe(columns, visibility, &row, &typed)?;
    Ok(Some(Live {
        version: typed["version"].parse().map_err(internal)?,
        revision: typed["row_revision"].parse().map_err(internal)?,
        fields,
        versions: typed,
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
    typed: &PhysicalRow<String>,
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
    for field in &mut fields {
        field.display_alias = aliases.get(&field.name)
            .and_then(|options| options.get(field.value.as_ref()?)).cloned();
        if snapshot.get(&field.physical).and_then(scalar) == field.value {
            field.value = None;
        }
    }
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
    let mut fields: Vec<Field> = match snapshot.get(FIELDS) {
        Some(schema) => serde_json::from_value(schema.clone()).map_err(crate::error::data_loss)?,
        None => columns.iter().filter(|c| {
            !common::system_column::is_internal_column(&c.physical_name)
                // Without a descriptor we cannot prove the original currency.
                && !c.field_type.is_money()
                && snapshot.get(&c.physical_name).is_some()
        }).map(|column| Field {
            id: column.id,
            physical: column.physical_name.clone(),
            name: column.display_name.clone(),
            field_type: column.field_type.to_string(),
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
    for field in &mut fields {
        if field.value.is_none() {
            field.value = snapshot.get(&field.physical).and_then(scalar);
        }
    }
    Ok(fields)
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
        let cell = field.cell(field.display_alias.as_deref().or(field.value.as_deref()))?;
        out.push(RowHistoryField {
            key: field.id.to_string(),
            name: field.name,
            field_type: public_type(&field.field_type),
            value: Some(cell.to_proto()),
            unavailable: false,
            current_name: current.remove(&field.id).map(|column| column.display_name.clone()),
        });
    }
    out.extend(current.values().map(|column| RowHistoryField {
        key: column.id.to_string(),
        name: column.display_name.clone(),
        current_name: Some(column.display_name.clone()),
        field_type: column.field_type.name().to_owned(),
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
        let Some(id) = field.value.as_deref().and_then(|id| id.parse::<i64>().ok()) else { continue };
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
                current.versions.get(&version_column).and_then(|version| version.parse().ok())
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
         WHERE table_definition_id = $1 AND source_row_id = $2 ORDER BY version_number DESC",
    ).bind(table_id).bind(request.id).fetch_all(&mut *tx).await.map_err(internal)?;
    let saved = if request.version > 0 {
        snapshot(&mut tx, table_id, request.id, request.version).await?
    } else {
        None
    };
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
    let saved = versions.iter().any(|(version, _)| *version == request.version);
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
            let mut values = fields.iter().filter_map(|field| {
                Some((field.name.clone(), field.value.clone()?))
            }).collect::<std::collections::HashMap<_, _>>();
            bindings.expose_output(pool, &request.profile_name, request.id, &mut values).await?;
            for field in &mut fields {
                field.value = values.remove(bindings.expose_name(&field.name));
            }
        }
        for field in &mut fields {
            field.value = field.public_value(&aliases, &field.name);
        }
    }
    Ok(RowHistoryResponse {
        current_version,
        schema_captured,
        fields: present(fields, &columns, &visibility)?,
        versions: versions.into_iter().map(|(version, saved_at)| RowHistoryVersion {
            version, saved_at: saved_at.to_jiff().to_string(),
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
        assert_eq!(fields[0].public_value(&aliases, "Stage").as_deref(), Some("Prepared"));
        assert_eq!(present(fields, &columns, &visibility).unwrap()[0].value, Some(Cell::Text("Ready".into()).to_proto()));
        assert_eq!(public_type("instant(3)"), "instant");
        assert_eq!(public_type("link(hidden)"), "link");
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
                {"id": 5, "name": "Hidden", "physical": "col_5", "field_type": "text", "value": "omit"}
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

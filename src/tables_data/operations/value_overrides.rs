//! Row presence records manual intent for both formulas and copied fields.
//! The record holds the actual typed cell, which may deliberately be empty.

use std::collections::{BTreeMap, HashMap, HashSet};

use common::proto::kompress::common::{CellValue, CellWrite, cell_write::Operation};
use common::proto::kompress::tables_data::{OverrideSource, ValueOverride};
use sqlx::{PgConnection, PgExecutor, Row, types::Json};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::link_paths::copied_column;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use crate::error::internal;
use crate::table_definition::models::companion_role::{EXCHANGE_RATE, EXCHANGE_RATE_DATE};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OverrideWrite {
    Automatic,
    Manual,
    Ledger(common::proto::kompress::common::LedgerReference),
}

/// Separate intent from value before ordinary typed validation. Resolving
/// the whole row once also catches aliases repeated with different modes.
pub(super) fn write_cells(
    input: HashMap<String, CellWrite>,
    names: &ColumnNames,
) -> Result<(PhysicalRow<Cell>, HashMap<String, OverrideWrite>), Status> {
    physical_write_cells(PhysicalRow::from_public(input, names, &[])?, names)
}

pub(crate) fn physical_write_cells(
    input: PhysicalRow<CellWrite>,
    names: &ColumnNames,
) -> Result<(PhysicalRow<Cell>, HashMap<String, OverrideWrite>), Status> {
    let mut modes = HashMap::new();
    let mut values = HashMap::with_capacity(input.len());
    for (column, value) in input.into_inner() {
        let reference = value.ledger_reference.map(OverrideWrite::Ledger);
        let value = match value.operation {
            Some(Operation::Automatic(_)) => {
                modes.insert(column, reference.unwrap_or(OverrideWrite::Automatic));
                continue;
            }
            Some(Operation::Manual(value)) => {
                modes.insert(column.clone(), reference.unwrap_or(OverrideWrite::Manual));
                value
            }
            Some(Operation::Value(value)) if reference.is_none() => value,
            _ => return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-cell-value-mode",
                &[("v0", names.alias(&column)?.to_owned())],
            )),
        };
        let cell = Cell::from_request(value, names.alias(&column)?)?;
        values.insert(column, cell);
    }
    Ok((PhysicalRow::from_storage(values), modes))
}

/// Import staging and descriptor generation use the same physical targets.
pub(crate) async fn targets(
    executor: impl PgExecutor<'_>, table_id: i64,
) -> Result<HashMap<String, OverrideSource>, Status> {
    let names = sqlx::query_as::<_, (String, i32)>(
        r#"SELECT target_column, $3::int FROM table_scripts WHERE table_definitions_id = $1 AND enforcement = $2
           UNION ALL
           SELECT target.physical_name, $4 FROM table_definition_link_projections projection
           JOIN table_definition_columns target ON target.id = projection.output_column_id
           WHERE target.table_definition_id = $1 AND projection.overridable
           UNION ALL
           SELECT physical_name, $5 FROM table_definition_columns
           WHERE table_definition_id = $1 AND generated_role IN ($6, $7)
           UNION ALL
           SELECT col.physical_name, $8 FROM table_definitions t
           CROSS JOIN LATERAL jsonb_array_elements(t.columns) AS definition
           JOIN table_definition_columns col ON col.display_name = definition->>'name'
           WHERE t.id = $1 AND col.table_definition_id = t.id
             AND definition @> '{"ledger_override":true}'"#,
    )
    .bind(table_id)
    .bind(common::blueprint::ScriptEnforcement::Overridable.as_db())
    .bind(OverrideSource::Script as i32)
    .bind(OverrideSource::CopiedLinkedValue as i32)
    .bind(OverrideSource::ExchangeRate as i32)
    .bind(EXCHANGE_RATE).bind(EXCHANGE_RATE_DATE)
    .bind(OverrideSource::QuantityLedger as i32)
    .fetch_all(executor).await.map_err(crate::error::internal)?;
    names.into_iter().map(|(name, source)| {
        Ok((name, OverrideSource::try_from(source).map_err(internal)?))
    }).collect()
}

pub(super) fn target(
    name: &str,
    copies: &[super::link_projections::OverridableValue],
    script: impl FnOnce() -> bool,
) -> Option<OverrideSource> {
    if copies.iter().any(|copy| copy.output == name) {
        Some(OverrideSource::CopiedLinkedValue)
    } else {
        script().then_some(OverrideSource::Script)
    }
}

pub(crate) fn validate_modes(
    modes: &HashMap<String, OverrideWrite>,
    values: &PhysicalRow<Cell>,
    names: &ColumnNames,
    target: impl Fn(&str) -> Option<OverrideSource>,
) -> Result<(), Status> {
    for name in modes.keys().chain(values.keys().filter(|name| !modes.contains_key(*name))) {
        let source = target(name);
        if modes.contains_key(name) != source.is_some()
            || matches!(modes.get(name), Some(OverrideWrite::Ledger(_))) && source != Some(OverrideSource::QuantityLedger)
        {
            let key = if source.is_some() { "server-cell-value-mode-required" } else { "server-cell-value-mode" };
            return Err(crate::i18n::status_args(tonic::Code::InvalidArgument, key,
                &[("v0", names.alias(name)?.to_owned())]));
        }
    }
    Ok(())
}

/// Return the manual cell to store, if any. An absent key retains the prior
/// choice. Only Manual carries a value, including a deliberate clear.
pub(super) fn resolve(
    mode: Option<OverrideWrite>,
    submitted: Option<&Cell>,
    stored: Option<&Cell>,
) -> Result<Option<Cell>, Status> {
    match (mode, submitted) {
        (Some(OverrideWrite::Manual), Some(cell)) => Ok(Some(cell.clone())),
        (Some(OverrideWrite::Automatic), None) => Ok(None),
        (None, None) => Ok(stored.cloned()),
        _ => Err(crate::error::internal("An override instruction and its payload disagree")),
    }
}

/// A script has to capture its automatic result. A copy already has a
/// versioned, independently refreshable source, so never cache its value.
#[derive(Clone, Debug)]
pub(crate) struct ManualOverride {
    script_baseline: Option<CellValue>,
    retained: bool,
}

impl ManualOverride {
    pub(crate) fn script(expected: &Cell) -> Self {
        Self { script_baseline: Some(expected.to_proto()), retained: false }
    }

    pub(super) fn copied() -> Self {
        Self { script_baseline: None, retained: false }
    }

    pub(crate) fn retained(mut self) -> Self {
        self.retained = true;
        self
    }
}

/// Persist within the row's transaction, after preserving the old version and
/// before reading back the effective values or applying dependent postings.
pub(crate) async fn persist(
    conn: &mut PgConnection,
    table_id: i64,
    row_id: i64,
    changes: &[(String, Option<ManualOverride>)],
    actor: Option<Uuid>,
) -> Result<(), Status> {
    for (column, entry) in changes {
        if let Some(entry) = entry {
            sqlx::query(
                "INSERT INTO table_row_value_overrides AS previous
                    (table_definition_id, row_id, target_column, script_baseline, overridden_by)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (table_definition_id, row_id, target_column) DO UPDATE SET
                    script_baseline = EXCLUDED.script_baseline,
                    overridden_by = CASE WHEN $6 THEN previous.overridden_by ELSE EXCLUDED.overridden_by END,
                    overridden_at = CASE WHEN $6 THEN previous.overridden_at ELSE EXCLUDED.overridden_at END",
            )
            .bind(table_id).bind(row_id).bind(column).bind(entry.script_baseline.as_ref().map(Json))
            .bind(actor.filter(|id| !id.is_nil())).bind(entry.retained)
            .execute(&mut *conn).await.map_err(internal)?;
        } else {
            sqlx::query(
                "DELETE FROM table_row_value_overrides WHERE table_definition_id = $1 AND row_id = $2 AND target_column = $3",
            ).bind(table_id).bind(row_id).bind(column).execute(&mut *conn).await.map_err(internal)?;
        }
    }
    Ok(())
}

pub(crate) async fn delete_row(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_id: i64,
) -> Result<(), Status> {
    sqlx::query("DELETE FROM table_row_value_overrides WHERE table_definition_id = $1 AND row_id = $2")
        .bind(table_definition_id).bind(row_id).execute(executor).await.map_err(internal)?;
    Ok(())
}

/// Include automatic fields as well, so restore can tell which targets
/// were overridable under the saved schema.
pub(super) async fn manual_modes(
    conn: &mut PgConnection, table_id: i64, row_id: i64,
) -> Result<BTreeMap<String, bool>, Status> {
    let targets = targets(&mut *conn, table_id).await?;
    if targets.is_empty() { return Ok(BTreeMap::new()) }
    let manual: HashSet<_> = overridden_columns(conn, table_id, row_id).await?.into_iter().collect();
    Ok(targets.into_keys().map(|name| {
        let active = manual.contains(&name);
        (name, active)
    }).collect())
}

pub(crate) async fn overridden_columns(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<String>, Status> {
    sqlx::query_scalar(
        "SELECT target_column FROM table_row_value_overrides WHERE table_definition_id = $1 AND row_id = $2",
    ).bind(table_definition_id).bind(row_id).fetch_all(executor).await.map_err(internal)
}

pub(crate) async fn warnings(
    connection: &mut PgConnection,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<ValueOverride>, Status> {
    Ok(warnings_for_rows(connection, table_definition_id, &[row_id]).await?
        .remove(&row_id).unwrap_or_default())
}

#[derive(sqlx::FromRow)]
struct Entry {
    row_id: i64,
    column_id: i64,
    ledger_decision_id: Option<i64>,
    target_column: String,
    script_baseline: Option<Json<CellValue>>,
    overridden_at: jiff_sqlx::Timestamp,
    overridden_by: Option<Uuid>,
    source_table: Option<i64>,
    source_column: Option<i64>,
}

/// Keep stable identities so a rename preserves historical evidence and
/// a dropped column cannot transfer it to a new field using the same name.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct SavedOverride {
    pub column_id: i64,
    pub copied_from: Option<(i64, i64)>,
    pub warning: ValueOverride,
}

pub(crate) async fn warnings_for_rows(
    connection: &mut PgConnection,
    table_definition_id: i64,
    row_ids: &[i64],
) -> Result<HashMap<i64, Vec<ValueOverride>>, Status> {
    Ok(records(connection, table_definition_id, row_ids).await?.into_iter()
        .map(|(row, entries)| (row, entries.into_iter().map(|entry| entry.warning).collect()))
        .collect())
}

/// Resolve both sources in a batch. Read actual values from the same typed
/// columns as scripts, after normalization. Only warnings need display text.
pub(super) async fn records(
    connection: &mut PgConnection,
    table_definition_id: i64,
    row_ids: &[i64],
) -> Result<HashMap<i64, Vec<SavedOverride>>, Status> {
    if row_ids.is_empty() { return Ok(HashMap::new()) }
    let entries = sqlx::query_as::<_, Entry>(
        "SELECT entry.row_id, col.id AS column_id, entry.target_column, entry.script_baseline, entry.ledger_decision_id,
                entry.overridden_at, entry.overridden_by, src.table_definition_id AS source_table,
                projection.source_column_id AS source_column
         FROM table_row_value_overrides entry
         JOIN table_definition_columns col ON col.table_definition_id = entry.table_definition_id
             AND col.physical_name = entry.target_column AND col.child_link_column_id IS NULL
         LEFT JOIN table_definition_link_projections projection ON projection.output_column_id = col.id
         LEFT JOIN table_definition_columns src ON src.id = projection.source_column_id
         WHERE entry.table_definition_id = $1 AND entry.row_id = ANY($2)
         ORDER BY entry.row_id, projection.output_column_id IS NOT NULL, col.ordinal",
    ).bind(table_definition_id).bind(row_ids).fetch_all(&mut *connection).await.map_err(internal)?;
    if entries.is_empty() { return Ok(HashMap::new()) }

    let mut required = HashSet::new();
    let mut ids = Vec::new();
    let mut by_row: HashMap<i64, Vec<Entry>> = HashMap::new();
    for entry in entries {
        if ids.last() != Some(&entry.row_id) { ids.push(entry.row_id) }
        required.insert(entry.target_column.clone());
        by_row.entry(entry.row_id).or_default().push(entry);
    }
    let columns = load_table_column_mappings(&mut *connection, table_definition_id, &[]).await.map_err(internal)?;
    let names = ColumnNames::from_mappings(&columns)?;
    let types = columns.iter().map(|c| (c.physical_name.clone(), c.field_type.clone())).collect();
    let select = stored_row_select(connection, table_definition_id, &required, &types, &columns, "live.").await?;
    let source = crate::catalog::shared::table_source::load(&mut *connection, table_definition_id).await?;
    let relation = source.overrides_sql().map(str::to_owned).unwrap_or_else(|| source.read_sql());
    let copies = by_row.values().flatten().filter(|e| e.source_column.is_some())
        .map(|e| e.target_column.as_str()).collect::<std::collections::BTreeSet<_>>();
    let mut select = format!("live.id, {select}");
    for name in copies {
        let key = quote(&copied_column(name));
        let cast = crate::catalog::shared::cell::read_cast(&types[name]);
        select.push_str(&format!(", live.{key}{cast} AS {key}"));
    }
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {select} FROM {relation} live WHERE live.id = ANY($1)"
    ))).bind(&ids).fetch_all(&mut *connection).await.map_err(internal)?;
    let mut result = HashMap::new();
    for row in rows {
        let id: i64 = row.try_get("id").map_err(internal)?;
        let values = read_stored_row(&row, &required, &types, &columns)?;
        let mut warnings = Vec::new();
        for entry in by_row.remove(&id).unwrap_or_default() {
            let name = &entry.target_column;
            let copied_from = entry.source_table.zip(entry.source_column);
            let mut ledger_decision = None;
            let mut ledger_current = None;
            let mut keep_difference = None;
            let (source, expected) = match (copied_from, entry.script_baseline, entry.ledger_decision_id) {
                (None, None, Some(decision)) => {
                    let (original, current) = super::ledger_override::evidence(
                        connection, table_definition_id, id, name, decision, &values[name],
                    ).await?;
                    let mapping = columns.iter().find(|c| c.id == entry.column_id)
                        .ok_or_else(|| internal("Missing ledger column metadata"))?;
                    keep_difference = current.carry(&original, &values[name], mapping.rounding);
                    ledger_decision = Some(original.point());
                    ledger_current = Some(current.point());
                    (OverrideSource::QuantityLedger, Cell::Money(current.balance))
                }
                (Some(_), None, None) => {
                    let column = columns.iter().find(|c| c.physical_name == *name)
                        .ok_or_else(|| internal("Missing copied field metadata"))?;
                    let currency = crate::column_types::row_currency::currency_on_row(
                        &row, &column.field_type, column.currency.as_deref(), &column.row_currency,
                    )?;
                    (OverrideSource::CopiedLinkedValue,
                        Cell::read(&row, &copied_column(name), &column.field_type, currency.as_deref())?)
                }
                (None, Some(Json(cell)), None) => {
                    let source = if columns.iter().any(|c| c.physical_name == *name
                        && crate::column_types::exchange_rate::is_output(c.generated_role.as_deref()))
                    { OverrideSource::ExchangeRate } else { OverrideSource::Script };
                    (source, Cell::from_request(cell, names.alias(name)?)?)
                }
                _ => return Err(crate::error::data_loss("Override baseline disagrees with its column")),
            };
            let warning = ValueOverride {
                ledger_decision, ledger_current, keep_difference,
                column: names.alias(name)?.to_owned(),
                expected_value: expected.to_string(),
                actual_value: values[name].to_string(),
                overridden_at: entry.overridden_at.to_jiff().to_string(),
                overridden_by: entry.overridden_by.map(|actor| actor.to_string()),
                source: source.into(),
            };
            warnings.push(SavedOverride { column_id: entry.column_id, copied_from, warning });
        }
        result.insert(id, warnings);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::proto::kompress::common::{CellValue, cell_value::Kind};

    #[test]
    fn omission_keeps_the_choice_and_only_manual_accepts_a_cell() {
        let saved = Cell::Integer(42);
        assert_eq!(resolve(None, None, Some(&saved)).unwrap(), Some(saved.clone()));
        assert_eq!(resolve(None, None, None).unwrap(), None);
        assert_eq!(resolve(Some(OverrideWrite::Automatic), None, Some(&saved)).unwrap(), None);
        assert!(resolve(Some(OverrideWrite::Automatic), Some(&saved), None).is_err());
        assert_eq!(resolve(Some(OverrideWrite::Manual), Some(&saved), None).unwrap(), Some(saved.clone()));
        assert_eq!(resolve(Some(OverrideWrite::Manual), Some(&Cell::Empty), None).unwrap(), Some(Cell::Empty));
        assert!(resolve(None, Some(&saved), None).is_err());
        assert!(resolve(Some(OverrideWrite::Manual), None, Some(&saved)).is_err());
    }

    #[test]
    fn write_modes_use_current_public_aliases_and_reject_duplicates() {
        let mut names = ColumnNames::default();
        names.insert("Renamed", "col_42").unwrap();
        names.insert("col_42", "col_99").unwrap();
        let manual = CellWrite::manual(CellValue { kind: Some(Kind::Integer(15)) });
        let (values, modes) = write_cells(HashMap::from([("RENAMED".into(), manual.clone())]), &names).unwrap();
        assert_eq!(values["col_42"], Cell::Integer(15));
        assert!(modes.get("col_42") == Some(&OverrideWrite::Manual));
        assert!(validate_modes(&modes, &values, &names, |name| (name == "col_42").then_some(OverrideSource::Script)).is_ok());
        assert!(validate_modes(&HashMap::new(), &values, &names, |name| (name == "col_42").then_some(OverrideSource::Script)).is_err());
        let (values, modes) = write_cells(HashMap::from([("Renamed".into(), CellWrite::automatic())]), &names).unwrap();
        assert!(values.is_empty());
        assert_eq!(modes["col_42"], OverrideWrite::Automatic);
        assert!(validate_modes(&modes, &values, &names, |_| None).is_err());
        assert!(write_cells(HashMap::from([("Renamed".into(), CellWrite::default())]), &names).is_err());
        assert!(write_cells(HashMap::from([
            ("Renamed".into(), manual.clone()), ("renamed".into(), manual.clone()),
        ]), &names).is_err());
        assert!(write_cells(HashMap::from([("old".into(), manual.clone())]), &names).is_err());
        let (values, modes) = write_cells(HashMap::from([("col_42".into(), manual)]), &names).unwrap();
        assert!(modes.contains_key("col_99"));
        assert!(validate_modes(&modes, &values, &names, |name| (name == "col_42").then_some(OverrideSource::Script)).is_err());
    }
}

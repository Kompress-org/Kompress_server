//! Manual row values, even when today's calculation gives the same result.
//!
//! An overridable script lets a row keep a value other than the computed one.
//! Each such column is recorded in `table_row_script_overrides`, with both
//! values as display text, so readers can warn about it. Readers warn about
//! an overridden copied linked value too, which the row itself holds.

use std::collections::HashMap;

use common::proto::kompress::tables_data::{OverrideSource, ValueOverride};
use sqlx::PgExecutor;
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OverrideWrite {
    Automatic,
    Manual,
    Reset,
}

/// Separate intent from value before ordinary typed validation. Resolving
/// the whole row once also catches aliases repeated with different modes.
pub(super) fn write_cells(
    input: HashMap<String, common::proto::kompress::common::CellValue>,
    names: &ColumnNames,
) -> Result<(PhysicalRow<Cell>, HashMap<String, OverrideWrite>), Status> {
    physical_write_cells(PhysicalRow::from_public(input, names, &[])?, names)
}

pub(crate) fn physical_write_cells(
    input: PhysicalRow<common::proto::kompress::common::CellValue>,
    names: &ColumnNames,
) -> Result<(PhysicalRow<Cell>, HashMap<String, OverrideWrite>), Status> {
    use common::proto::kompress::common::cell_value::Kind;
    let mut modes = HashMap::new();
    let mut values = HashMap::with_capacity(input.len());
    for (column, value) in input.into_inner() {
        let value = match value.kind {
            Some(Kind::AutomaticValue(_)) => {
                modes.insert(column, OverrideWrite::Automatic);
                continue;
            }
            Some(Kind::ResetValue(_)) => {
                modes.insert(column, OverrideWrite::Reset);
                continue;
            }
            Some(Kind::ManualValue(value)) => {
                modes.insert(column.clone(), OverrideWrite::Manual);
                *value
            }
            _ => value,
        };
        // Nested write instructions are never cells.
        let cell = Cell::from_request(value, names.alias(&column)?)?;
        values.insert(column, cell);
    }
    Ok((PhysicalRow::from_storage(values), modes))
}

/// Import staging and descriptor generation use the same physical targets.
pub(crate) async fn targets(
    executor: impl PgExecutor<'_>, table_id: i64,
) -> Result<HashMap<String, OverrideSource>, Status> {
    let names = sqlx::query_as::<_, (String, bool)>(
        r#"SELECT target_column, FALSE FROM table_scripts WHERE table_definitions_id = $1 AND enforcement = $2
           UNION ALL
           SELECT target.physical_name, TRUE FROM table_definition_link_projections projection
           JOIN table_definition_columns target ON target.id = projection.output_column_id
           WHERE target.table_definition_id = $1 AND projection.overridable"#,
    )
    .bind(table_id)
    .bind(common::blueprint::ScriptEnforcement::Overridable.as_db())
    .fetch_all(executor).await.map_err(crate::error::internal)?;
    Ok(names.into_iter().map(|(name, copied)| {
        (name, if copied { OverrideSource::CopiedLinkedValue } else { OverrideSource::Script })
    }).collect())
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
        if modes.contains_key(name) != source.is_some() {
            let key = if source.is_some() { "server-cell-value-mode-required" } else { "server-cell-value-mode" };
            return Err(crate::i18n::status_args(tonic::Code::InvalidArgument, key,
                &[("v0", names.alias(name)?.to_owned())]));
        }
        if source == Some(OverrideSource::CopiedLinkedValue) && values.get(name).is_some_and(Cell::is_empty) {
            return Err(crate::i18n::status_args(tonic::Code::InvalidArgument, "server-cell-copy-mode",
                &[("v0", names.alias(name)?.to_owned())]));
        }
    }
    Ok(())
}

/// Return the manual cell to store, if any. An absent key retains the prior
/// choice. Only Manual carries a value, including a deliberately blank formula.
pub(super) fn resolve(
    mode: Option<OverrideWrite>,
    submitted: Option<&Cell>,
    stored: Option<&Cell>,
) -> Result<Option<Cell>, Status> {
    match (mode, submitted) {
        (Some(OverrideWrite::Manual), Some(cell)) => Ok(Some(cell.clone())),
        (Some(OverrideWrite::Automatic | OverrideWrite::Reset), None) => Ok(None),
        (None, None) => Ok(stored.cloned()),
        _ => Err(crate::error::internal("An override instruction and its payload disagree")),
    }
}

/// One overridden column of a row, by its physical name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScriptOverride {
    pub target_column: String,
    pub expected_value: String,
    pub actual_value: String,
}

impl ScriptOverride {
    pub(crate) fn new(target_column: &str, expected: &Cell, actual: &Cell) -> Self {
        Self {
            target_column: target_column.to_string(),
            expected_value: expected.to_string(),
            actual_value: actual.to_string(),
        }
    }
}

/// Records an override. Its time stays while the kept value stays the same.
pub(crate) async fn upsert(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_id: i64,
    entry: &ScriptOverride,
) -> Result<(), Status> {
    sqlx::query!(
        r#"INSERT INTO table_row_script_overrides
           (table_definition_id, row_id, target_column, expected_value, actual_value)
           VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (table_definition_id, row_id, target_column)
           DO UPDATE SET
               expected_value = EXCLUDED.expected_value,
               actual_value = EXCLUDED.actual_value,
               overridden_at = CASE
                   WHEN table_row_script_overrides.actual_value = EXCLUDED.actual_value
                   THEN table_row_script_overrides.overridden_at
                   ELSE EXCLUDED.overridden_at
               END"#,
        table_definition_id,
        row_id,
        &entry.target_column,
        &entry.expected_value,
        &entry.actual_value,
    )
    .execute(executor)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// Forgets a manual value after a reset.
pub(crate) async fn delete(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_id: i64,
    target_column: &str,
) -> Result<(), Status> {
    sqlx::query!(
        "DELETE FROM table_row_script_overrides WHERE table_definition_id = $1 AND row_id = $2 AND target_column = $3",
        table_definition_id,
        row_id,
        target_column,
    )
    .execute(executor)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// Forgets every override of a row.
pub(crate) async fn delete_row(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_id: i64,
) -> Result<(), Status> {
    sqlx::query!(
        "DELETE FROM table_row_script_overrides WHERE table_definition_id = $1 AND row_id = $2",
        table_definition_id,
        row_id,
    )
    .execute(executor)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// Capture the enforcement state separately from the typed value in the
/// snapshot. A calculated zero and an explicitly entered zero are distinct.
pub(super) async fn manual_modes(
    conn: &mut sqlx::PgConnection, table_id: i64, row_id: i64,
) -> Result<std::collections::BTreeMap<String, bool>, Status> {
    let rows = sqlx::query_as::<_, (String, bool)>(
        "SELECT script.target_column, entry.row_id IS NOT NULL
         FROM table_scripts script LEFT JOIN table_row_script_overrides entry
           ON entry.table_definition_id = script.table_definitions_id
          AND entry.target_column = script.target_column AND entry.row_id = $2
         WHERE script.table_definitions_id = $1 AND script.enforcement = $3",
    ).bind(table_id).bind(row_id).bind(common::blueprint::ScriptEnforcement::Overridable.as_db())
        .fetch_all(conn).await.map_err(crate::error::internal)?;
    Ok(rows.into_iter().collect())
}

/// The physical columns of a row that hold an override.
pub(crate) async fn overridden_columns(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<String>, Status> {
    sqlx::query_scalar!(
        "SELECT target_column FROM table_row_script_overrides WHERE table_definition_id = $1 AND row_id = $2",
        table_definition_id,
        row_id,
    )
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)
}

/// Every override of a row, named by display column: script overrides in
/// column order, then copied linked values in column order.
pub(crate) async fn warnings(
    connection: &mut sqlx::PgConnection,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<ValueOverride>, Status> {
    let rows = sqlx::query!(
        r#"SELECT column_meta.display_name, entry.expected_value, entry.actual_value, entry.overridden_at AS "overridden_at: jiff_sqlx::Timestamp"
           FROM table_row_script_overrides entry
           JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = entry.table_definition_id
            AND column_meta.physical_name = entry.target_column
           WHERE entry.table_definition_id = $1 AND entry.row_id = $2
           ORDER BY column_meta.ordinal"#,
        table_definition_id,
        row_id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut warnings = rows
        .into_iter()
        .map(|row| ValueOverride {
            column: row.display_name,
            expected_value: row.expected_value,
            actual_value: row.actual_value,
            overridden_at: row.overridden_at.to_jiff().to_string(),
            source: OverrideSource::Script as i32,
        })
        .collect::<Vec<_>>();
    warnings.extend(
        super::link_projections::override_warnings(connection, table_definition_id, &[row_id])
            .await?
            .remove(&row_id)
            .unwrap_or_default(),
    );
    Ok(warnings)
}

/// Every override for a batch of rows in one table, keyed by row id, ordered
/// as [`warnings`] orders them.
pub(crate) async fn warnings_for_rows(
    connection: &mut sqlx::PgConnection,
    table_definition_id: i64,
    row_ids: &[i64],
) -> Result<HashMap<i64, Vec<ValueOverride>>, Status> {
    if row_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query!(
        r#"SELECT entry.row_id, column_meta.display_name, entry.expected_value, entry.actual_value, entry.overridden_at AS "overridden_at: jiff_sqlx::Timestamp"
           FROM table_row_script_overrides entry
           JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = entry.table_definition_id
            AND column_meta.physical_name = entry.target_column
           WHERE entry.table_definition_id = $1 AND entry.row_id = ANY($2)
           ORDER BY entry.row_id, column_meta.ordinal"#,
        table_definition_id,
        row_ids,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut by_row: HashMap<i64, Vec<ValueOverride>> = HashMap::new();
    for row in rows {
        by_row
            .entry(row.row_id)
            .or_default()
            .push(ValueOverride {
                column: row.display_name,
                expected_value: row.expected_value,
                actual_value: row.actual_value,
                overridden_at: row.overridden_at.to_jiff().to_string(),
                source: OverrideSource::Script as i32,
            });
    }
    for (row_id, warnings) in
        super::link_projections::override_warnings(connection, table_definition_id, row_ids).await?
    {
        by_row.entry(row_id).or_default().extend(warnings);
    }
    Ok(by_row)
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
        for mode in [OverrideWrite::Automatic, OverrideWrite::Reset] {
            assert_eq!(resolve(Some(mode), None, Some(&saved)).unwrap(), None);
            assert!(resolve(Some(mode), Some(&saved), None).is_err());
        }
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
        let manual = CellValue { kind: Some(Kind::ManualValue(Box::new(CellValue {
            kind: Some(Kind::Integer(15)),
        }))) };
        let (values, modes) = write_cells(HashMap::from([("RENAMED".into(), manual.clone())]), &names).unwrap();
        assert_eq!(values["col_42"], Cell::Integer(15));
        assert!(modes.get("col_42") == Some(&OverrideWrite::Manual));
        assert!(validate_modes(&modes, &values, &names, |name| (name == "col_42").then_some(OverrideSource::Script)).is_ok());
        assert!(validate_modes(&HashMap::new(), &values, &names, |name| (name == "col_42").then_some(OverrideSource::Script)).is_err());
        for (kind, mode) in [
            (Kind::AutomaticValue(Default::default()), OverrideWrite::Automatic),
            (Kind::ResetValue(Default::default()), OverrideWrite::Reset),
        ] {
            let choice = CellValue { kind: Some(kind) };
            let (values, modes) = write_cells(HashMap::from([("Renamed".into(), choice.clone())]), &names).unwrap();
            assert!(values.is_empty());
            assert_eq!(modes["col_42"], mode);
            assert!(validate_modes(&modes, &values, &names, |_| None).is_err());
            let nested = CellValue { kind: Some(Kind::ManualValue(Box::new(choice))) };
            assert!(write_cells(HashMap::from([("Renamed".into(), nested)]), &names).is_err());
        }
        assert!(write_cells(HashMap::from([
            ("Renamed".into(), manual.clone()), ("renamed".into(), manual.clone()),
        ]), &names).is_err());
        assert!(write_cells(HashMap::from([("old".into(), manual.clone())]), &names).is_err());
        let (values, modes) = write_cells(HashMap::from([("col_42".into(), manual)]), &names).unwrap();
        assert!(modes.contains_key("col_99"));
        assert!(validate_modes(&modes, &values, &names, |name| (name == "col_42").then_some(OverrideSource::Script)).is_err());
    }
}

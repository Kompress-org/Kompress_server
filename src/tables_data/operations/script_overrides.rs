//! Row values that differ from what their overridable script computes.
//!
//! An overridable script lets a row keep a value other than the computed one.
//! Each such column is recorded in `table_row_script_overrides`, with both
//! values as display text, so readers can warn about it.

use std::collections::HashMap;

use common::proto::komp_ac::tables_data::ScriptOverrideWarning;
use sqlx::{PgExecutor, Row};
use tonic::Status;

use crate::catalog::shared::cell::Cell;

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
    sqlx::query(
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
    )
    .bind(table_definition_id)
    .bind(row_id)
    .bind(&entry.target_column)
    .bind(&entry.expected_value)
    .bind(&entry.actual_value)
    .execute(executor)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// Forgets the override of one column, once the row holds the computed value.
pub(crate) async fn delete(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_id: i64,
    target_column: &str,
) -> Result<(), Status> {
    sqlx::query(
        "DELETE FROM table_row_script_overrides WHERE table_definition_id = $1 AND row_id = $2 AND target_column = $3",
    )
    .bind(table_definition_id)
    .bind(row_id)
    .bind(target_column)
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
    sqlx::query(
        "DELETE FROM table_row_script_overrides WHERE table_definition_id = $1 AND row_id = $2",
    )
    .bind(table_definition_id)
    .bind(row_id)
    .execute(executor)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// The physical columns of a row that hold an override.
pub(crate) async fn overridden_columns(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<String>, Status> {
    sqlx::query_scalar(
        "SELECT target_column FROM table_row_script_overrides WHERE table_definition_id = $1 AND row_id = $2",
    )
    .bind(table_definition_id)
    .bind(row_id)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)
}

/// Every override of a row, named by display column, in column order.
pub(crate) async fn warnings(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_id: i64,
) -> Result<Vec<ScriptOverrideWarning>, Status> {
    let rows = sqlx::query(
        r#"SELECT column_meta.display_name, entry.expected_value, entry.actual_value, entry.overridden_at
           FROM table_row_script_overrides entry
           JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = entry.table_definition_id
            AND column_meta.physical_name = entry.target_column
           WHERE entry.table_definition_id = $1 AND entry.row_id = $2
           ORDER BY column_meta.ordinal"#,
    )
    .bind(table_definition_id)
    .bind(row_id)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            let overridden_at: jiff_sqlx::Timestamp = row
                .try_get("overridden_at")
                .map_err(crate::error::internal)?;
            Ok(ScriptOverrideWarning {
                column: row
                    .try_get("display_name")
                    .map_err(crate::error::internal)?,
                expected_value: row
                    .try_get("expected_value")
                    .map_err(crate::error::internal)?,
                actual_value: row
                    .try_get("actual_value")
                    .map_err(crate::error::internal)?,
                overridden_at: overridden_at.to_jiff().to_string(),
            })
        })
        .collect()
}

/// Every override for a batch of rows in one table, keyed by row id, in column order.
pub(crate) async fn warnings_for_rows(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    row_ids: &[i64],
) -> Result<HashMap<i64, Vec<ScriptOverrideWarning>>, Status> {
    if row_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query(
        r#"SELECT entry.row_id, column_meta.display_name, entry.expected_value, entry.actual_value, entry.overridden_at
           FROM table_row_script_overrides entry
           JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = entry.table_definition_id
            AND column_meta.physical_name = entry.target_column
           WHERE entry.table_definition_id = $1 AND entry.row_id = ANY($2)
           ORDER BY entry.row_id, column_meta.ordinal"#,
    )
    .bind(table_definition_id)
    .bind(row_ids)
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    let mut by_row: HashMap<i64, Vec<ScriptOverrideWarning>> = HashMap::new();
    for row in rows {
        let row_id: i64 = row.try_get("row_id").map_err(crate::error::internal)?;
        let overridden_at: jiff_sqlx::Timestamp = row
            .try_get("overridden_at")
            .map_err(crate::error::internal)?;
        by_row
            .entry(row_id)
            .or_default()
            .push(ScriptOverrideWarning {
                column: row
                    .try_get("display_name")
                    .map_err(crate::error::internal)?,
                expected_value: row
                    .try_get("expected_value")
                    .map_err(crate::error::internal)?,
                actual_value: row
                    .try_get("actual_value")
                    .map_err(crate::error::internal)?,
                overridden_at: overridden_at.to_jiff().to_string(),
            });
    }
    Ok(by_row)
}

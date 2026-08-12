use crate::catalog::object_naming::foreign_key_physical_column;
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::system_column::{internal_column_names, is_internal_column, is_system_column};
use sqlx::{PgExecutor, PgPool, Row};
use std::collections::{HashMap, HashSet};
use tonic::Status;

#[derive(Debug, Clone)]
pub struct TableColumnMapping {
    pub ordinal: i32,
    pub physical_name: String,
    pub display_name: String,
    pub field_type: String,
    pub rounding: String,
    pub currency: Option<String>,
}

pub async fn load_table_column_mappings(
    db_pool: &PgPool,
    table_definition_id: i64,
    stored_columns: &[ColumnDefinition],
) -> Result<Vec<TableColumnMapping>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT ordinal, physical_name, display_name, field_type, rounding, currency
        FROM table_definition_columns
        WHERE table_definition_id = $1
        ORDER BY ordinal
        "#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await?;

    if rows.is_empty() && !stored_columns.is_empty() {
        return Err(sqlx::Error::RowNotFound);
    }

    rows.into_iter()
        .map(|row| {
            Ok(TableColumnMapping {
                ordinal: row.try_get("ordinal")?,
                physical_name: row.try_get("physical_name")?,
                display_name: row.try_get("display_name")?,
                field_type: row.try_get("field_type")?,
                rounding: row.try_get("rounding")?,
                currency: row.try_get("currency")?,
            })
        })
        .collect()
}

pub async fn load_internal_column_names<'e, E>(
    executor: E,
    table_definition_id: i64,
) -> Result<HashSet<String>, sqlx::Error>
where
    E: PgExecutor<'e>,
{
    let columns = sqlx::query_scalar::<_, String>(
        r#"SELECT version_column_name
           FROM table_definition_links
           WHERE source_table_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(executor)
    .await?;
    let mut internal = internal_column_names().map(str::to_string).collect::<HashSet<_>>();
    internal.extend(columns);
    Ok(internal)
}

pub fn display_to_physical_map(mappings: &[TableColumnMapping]) -> HashMap<String, String> {
    mappings
        .iter()
        .map(|mapping| (mapping.display_name.clone(), mapping.physical_name.clone()))
        .collect()
}

pub fn physical_to_display_map(mappings: &[TableColumnMapping]) -> HashMap<String, String> {
    mappings
        .iter()
        .map(|mapping| (mapping.physical_name.clone(), mapping.display_name.clone()))
        .collect()
}

pub fn ordered_display_names(mappings: &[TableColumnMapping]) -> Vec<String> {
    let mut ordered = mappings.to_vec();
    ordered.sort_by_key(|mapping| mapping.ordinal);
    ordered
        .into_iter()
        .map(|mapping| mapping.display_name)
        .collect()
}

pub fn remap_row_json_to_display_names(
    value: serde_json::Value,
    mappings: &[TableColumnMapping],
) -> Result<serde_json::Value, String> {
    let physical_to_display = physical_to_display_map(mappings);

    match value {
        serde_json::Value::Object(object) => {
            let mut remapped = serde_json::Map::with_capacity(object.len());
            for (key, value) in object {
                if is_internal_column(&key) {
                    continue;
                }
                let final_key = match physical_to_display.get(&key) {
                    Some(display_name) => display_name.clone(),
                    None if is_system_column(&key) => key,
                    None => {
                        return Err("A table column has no public alias mapping".to_string());
                    }
                };
                remapped.insert(final_key, value);
            }
            Ok(serde_json::Value::Object(remapped))
        }
        other => Ok(other),
    }
}

/// Postgres's `foreign_key_violation`.
const FOREIGN_KEY_VIOLATION: &str = "23503";

/// Explain a write that failed because it named a row that is not there.
///
/// A link is stored as a foreign key, so the database is what discovers a
/// dangling reference -- and it reports the constraint, which is named after
/// the physical column. Recovering the alias from it is the whole reason
/// foreign keys are named by [`crate::catalog::object_naming`] instead of by
/// Postgres: without it the caller would be handed an ordinal, and with it the
/// caller is handed the column they wrote.
///
/// A violation this cannot attribute to a column returns `None`, because
/// guessing which column the caller got wrong is worse than saying nothing.
pub fn dangling_link_status(
    error: &sqlx::Error,
    mappings: &[TableColumnMapping],
) -> Option<Status> {
    let database_error = error.as_database_error()?;
    if database_error.code().as_deref() != Some(FOREIGN_KEY_VIOLATION) {
        return None;
    }

    let physical_name = foreign_key_physical_column(database_error.constraint()?)?;
    let alias = match physical_to_display_map(mappings).remove(physical_name) {
        Some(alias) => alias,
        None if is_system_column(physical_name) => physical_name.to_string(),
        None => return None,
    };

    Some(Status::invalid_argument(format!(
        "Column '{alias}' refers to a row that does not exist"
    )))
}

#[cfg(test)]
mod tests {
    use super::{TableColumnMapping, remap_row_json_to_display_names};

    fn mapping(physical_name: &str, display_name: &str) -> TableColumnMapping {
        TableColumnMapping {
            ordinal: 1,
            physical_name: physical_name.to_string(),
            display_name: display_name.to_string(),
            field_type: "text".to_string(),
            rounding: "none".to_string(),
            currency: None,
        }
    }

    #[test]
    fn row_mapping_exposes_aliases_and_public_system_columns_only() {
        let row = serde_json::json!({
            "1": "value",
            "id": 7,
            "version": 3,
            "closed_by_user_id": "550e8400-e29b-41d4-a716-446655440000"
        });
        let mapped = remap_row_json_to_display_names(row, &[mapping("1", "code")]).unwrap();

        assert_eq!(mapped, serde_json::json!({"code": "value", "id": 7}));
    }

    #[test]
    fn row_mapping_does_not_leak_an_unmapped_physical_column() {
        let error = remap_row_json_to_display_names(
            serde_json::json!({"1": "value", "2": "secret"}),
            &[mapping("1", "code")],
        )
        .unwrap_err();

        assert!(!error.contains("'2'"));
    }
}

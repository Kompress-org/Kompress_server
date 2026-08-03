use common::proto::komp_ac::table_definition::ColumnDefinition;
use sqlx::{PgPool, Row};
use std::collections::HashMap;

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
) -> serde_json::Value {
    let physical_to_display = physical_to_display_map(mappings);

    match value {
        serde_json::Value::Object(object) => {
            let mut remapped = serde_json::Map::with_capacity(object.len());
            for (key, value) in object {
                let final_key = physical_to_display.get(&key).cloned().unwrap_or(key);
                remapped.insert(final_key, value);
            }
            serde_json::Value::Object(remapped)
        }
        other => other,
    }
}

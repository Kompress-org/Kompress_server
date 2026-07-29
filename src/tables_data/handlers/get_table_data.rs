// src/tables_data/handlers/get_table_data.rs

use crate::shared::column_mapping::{load_table_column_mappings, ordered_display_names};
use crate::shared::schema_qualifier::qualify_table_name_for_data;
use crate::shared::temporal::{
    TemporalKind, TemporalType, format_interval_for_kind, format_timestamp_for_user,
};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::{GetTableDataRequest, GetTableDataResponse};
use jiff_sqlx::{
    Date as SqlxDate, DateTime as SqlxDateTime, Span as SqlxSpan, Time as SqlxTime,
    Timestamp as SqlxTimestamp,
};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use tonic::Status;

use crate::shared::money::money_from_decimal;

pub async fn get_table_data(
    db_pool: &PgPool,
    request: GetTableDataRequest,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_for_timezone(db_pool, request, "UTC").await
}

pub async fn get_table_data_for_timezone(
    db_pool: &PgPool,
    request: GetTableDataRequest,
    user_timezone: &str,
) -> Result<GetTableDataResponse, Status> {
    let profile_name = request.profile_name;
    let table_name = request.table_name;
    let record_id = request.id;

    // Lookup profile
    let schema = sqlx::query!("SELECT id FROM schemas WHERE name = $1", profile_name)
        .fetch_optional(db_pool)
        .await
        .map_err(|e| Status::internal(format!("Profile lookup error: {}", e)))?;

    let schema_id = schema
        .ok_or_else(|| Status::not_found("Profile not found"))?
        .id;

    // Lookup table_definition
    let table_def = sqlx::query(
        r#"SELECT id, columns, row_display_columns, base_currency FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2"#,
    )
    .bind(schema_id)
    .bind(&table_name)
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Table lookup error: {}", e)))?;

    let table_def = table_def.ok_or_else(|| Status::not_found("Table not found"))?;
    let table_def_id: i64 = table_def
        .try_get("id")
        .map_err(|e| Status::internal(format!("Table id read error: {}", e)))?;
    let stored_columns_json: serde_json::Value = table_def
        .try_get("columns")
        .map_err(|e| Status::internal(format!("Column metadata read error: {}", e)))?;
    let row_display_columns: Vec<String> = table_def
        .try_get("row_display_columns")
        .map_err(|e| Status::internal(format!("Row display columns read error: {}", e)))?;
    let base_currency: Option<String> = table_def
        .try_get("base_currency")
        .map_err(|e| Status::internal(format!("Base currency read error: {}", e)))?;

    // Parse user-defined columns from JSON
    let stored_columns: Vec<ColumnDefinition> = serde_json::from_value(stored_columns_json)
        .map_err(|e| Status::internal(format!("Column parsing error: {}", e)))?;
    let column_mappings = load_table_column_mappings(db_pool, table_def_id, &stored_columns)
        .await
        .map_err(|e| Status::internal(format!("Column mapping lookup error: {}", e)))?;

    let user_columns = ordered_display_names(&column_mappings);
    let temporal_types = column_mappings
        .iter()
        .filter_map(|mapping| {
            TemporalType::parse(&mapping.field_type)
                .ok()
                .map(|temporal_type| (mapping.display_name.clone(), temporal_type))
        })
        .collect::<HashMap<_, _>>();

    let fk_columns_query = sqlx::query!(
        r#"SELECT ltd.table_name
        FROM table_definition_links tdl
        JOIN table_definitions ltd ON tdl.linked_table_id = ltd.id
        WHERE tdl.source_table_id = $1"#,
        table_def_id
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Foreign key lookup error: {}", e)))?;

    let mut foreign_key_columns = Vec::new();
    for fk in fk_columns_query {
        foreign_key_columns.push(format!("{}_id", fk.table_name));
    }
    let has_account_reference = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_accounting_definitions
               WHERE table_definition_id = $1
           )"#,
    )
    .bind(table_def_id)
    .fetch_one(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Accounting reference lookup error: {e}")))?;
    if has_account_reference {
        foreign_key_columns.push("account_id".to_string());
    }

    let mut all_column_names = vec![
        "id".to_string(),
        "deleted".to_string(),
        "row_revision".to_string(),
    ];
    all_column_names.extend(user_columns.clone());
    all_column_names.extend(foreign_key_columns);

    let columns_clause = all_column_names
        .iter()
        .map(|name| {
            if let Some(mapping) = column_mappings
                .iter()
                .find(|mapping| mapping.display_name == *name)
            {
                if temporal_types.contains_key(&mapping.display_name)
                    || mapping.field_type.eq_ignore_ascii_case("money")
                {
                    format!(
                        "\"{}\" AS \"{}\"",
                        mapping.physical_name, mapping.display_name
                    )
                } else {
                    format!(
                        "COALESCE(\"{}\"::TEXT, '') AS \"{}\"",
                        mapping.physical_name, mapping.display_name
                    )
                }
            } else {
                format!("COALESCE(\"{0}\"::TEXT, '') AS \"{0}\"", name)
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let qualified_table = qualify_table_name_for_data(db_pool, &profile_name, &table_name).await?;

    let sql = format!(
        "SELECT {} FROM {} WHERE id = $1 AND deleted = false",
        columns_clause, qualified_table
    );

    let row_result = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(record_id)
        .fetch_one(db_pool)
        .await;

    let row = match row_result {
        Ok(row) => row,
        Err(sqlx::Error::RowNotFound) => return Err(Status::not_found("Record not found")),
        Err(e) => {
            if let Some(db_err) = e.as_database_error() {
                if db_err.code() == Some(std::borrow::Cow::Borrowed("42P01")) {
                    return Err(Status::internal(format!(
                        "Table '{}' is defined but does not physically exist in the database as {}",
                        table_name, qualified_table
                    )));
                }
            }
            return Err(Status::internal(format!("Database error: {}", e)));
        }
    };

    let mut data = HashMap::new();
    for column_name in &all_column_names {
        let mapping = column_mappings
            .iter()
            .find(|mapping| mapping.display_name == *column_name);
        let value = if mapping
            .is_some_and(|mapping| mapping.field_type.eq_ignore_ascii_case("money"))
        {
            let currency = base_currency
                .as_deref()
                .ok_or_else(|| Status::internal("MONEY table is missing its base currency"))?;
            row.try_get::<Option<Decimal>, _>(column_name.as_str())
                .map_err(|e| {
                    Status::internal(format!("Failed to get money column {}: {}", column_name, e))
                })?
                .map(|amount| {
                    money_from_decimal(amount, currency)
                        .map(|money| money.amount().to_string())
                        .map_err(Status::internal)
                })
                .transpose()?
                .unwrap_or_default()
        } else if let Some(temporal_type) = temporal_types.get(column_name) {
            let mapping = column_mappings
                .iter()
                .find(|mapping| mapping.display_name == *column_name)
                .ok_or_else(|| Status::internal(format!("Missing mapping for {}", column_name)))?;
            let kind = temporal_type.kind();
            match kind {
                TemporalKind::Instant | TemporalKind::UserDateTime => {
                    let stored = row
                        .try_get::<Option<SqlxTimestamp>, _>(mapping.display_name.as_str())
                        .map_err(|e| {
                            Status::internal(format!("Failed to get column {}: {}", column_name, e))
                        })?;
                    match stored {
                        Some(value) => format_timestamp_for_user(value.to_jiff(), user_timezone)?,
                        None => String::new(),
                    }
                }
                TemporalKind::RawDateTime => row
                    .try_get::<Option<SqlxDateTime>, _>(mapping.display_name.as_str())
                    .map_err(|e| {
                        Status::internal(format!("Failed to get column {}: {}", column_name, e))
                    })?
                    .map(|value| value.to_jiff().to_string())
                    .unwrap_or_default(),
                TemporalKind::Date => row
                    .try_get::<Option<SqlxDate>, _>(mapping.display_name.as_str())
                    .map_err(|e| {
                        Status::internal(format!("Failed to get column {}: {}", column_name, e))
                    })?
                    .map(|value| value.to_jiff().to_string())
                    .unwrap_or_default(),
                TemporalKind::Time => row
                    .try_get::<Option<SqlxTime>, _>(mapping.display_name.as_str())
                    .map_err(|e| {
                        Status::internal(format!("Failed to get column {}: {}", column_name, e))
                    })?
                    .map(|value| value.to_jiff().to_string())
                    .unwrap_or_default(),
                TemporalKind::Duration | TemporalKind::Period => {
                    let stored = row
                        .try_get::<Option<SqlxSpan>, _>(mapping.display_name.as_str())
                        .map_err(|e| {
                            Status::internal(format!("Failed to get column {}: {}", column_name, e))
                        })?;
                    match stored {
                        Some(value) => format_interval_for_kind(value, kind)?,
                        None => String::new(),
                    }
                }
            }
        } else {
            row.try_get::<String, _>(column_name.as_str())
                .map_err(|e| {
                    Status::internal(format!("Failed to get column {}: {}", column_name, e))
                })?
        };
        data.insert(column_name.clone(), value);
    }

    // One value per display column, positionally aligned with them, so a column
    // that is NULL for this row stays visible as an empty slot.
    let row_display_values = row_display_columns
        .iter()
        .map(|column| data.get(column).cloned().unwrap_or_default())
        .collect();

    Ok(GetTableDataResponse {
        data,
        row_display_values,
        row_display_columns,
    })
}

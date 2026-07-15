// src/steel/server/functions.rs

use crate::shared::column_mapping::{display_to_physical_map, load_table_column_mappings};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use sqlx::PgPool;
use sqlx::Row;
use std::collections::HashMap;
use std::sync::Arc;
use steel::rvals::SteelVal;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum FunctionError {
    #[error("Column not found: {0}")]
    ColumnNotFound(String),
    #[error("Foreign key not found: {0}")]
    ForeignKeyNotFound(String),
    #[error("Table not found: {0}")]
    TableNotFound(String),
    #[error("Database error: {0}")]
    DatabaseError(String),
    #[error("Required row '{table}.{row_id}' is deleted or does not exist")]
    RequiredRowUnavailable { table: String, row_id: i64 },
    #[error("Prohibited data type access: {0}")]
    ProhibitedTypeAccess(String),
}

const PROHIBITED_TYPES: &[&str] = &["BIGINT", "DATE", "TIMESTAMPTZ"];

#[derive(Clone)]
pub struct SteelContext {
    pub current_table: String,
    pub schema_id: i64,
    pub schema_name: String,
    pub row_data: HashMap<String, String>,
    pub db_pool: Arc<PgPool>,
    pub value_overrides: HashMap<(String, i64, String), String>,
}

impl SteelContext {
    async fn get_column_type(
        &self,
        table_name: &str,
        column_name: &str,
    ) -> Result<String, FunctionError> {
        let table_def = sqlx::query!(
            r#"SELECT columns FROM table_definitions
               WHERE schema_id = $1 AND table_name = $2"#,
            self.schema_id,
            table_name
        )
        .fetch_optional(&*self.db_pool)
        .await
        .map_err(|e| FunctionError::DatabaseError(e.to_string()))?
        .ok_or_else(|| FunctionError::TableNotFound(table_name.to_string()))?;

        let columns: Vec<ColumnDefinition> = serde_json::from_value(table_def.columns)
            .map_err(|e| FunctionError::DatabaseError(format!("Invalid column data: {}", e)))?;

        for col_def in columns {
            if col_def.name == column_name {
                return Ok(col_def.field_type.to_uppercase());
            }
        }

        Err(FunctionError::ColumnNotFound(format!(
            "Column '{}' not found in table '{}'",
            column_name, table_name
        )))
    }

    async fn get_physical_column_name(
        &self,
        table_name: &str,
        column_name: &str,
    ) -> Result<String, FunctionError> {
        let table_def = sqlx::query!(
            r#"SELECT id, columns FROM table_definitions
               WHERE schema_id = $1 AND table_name = $2"#,
            self.schema_id,
            table_name
        )
        .fetch_optional(&*self.db_pool)
        .await
        .map_err(|e| FunctionError::DatabaseError(e.to_string()))?
        .ok_or_else(|| FunctionError::TableNotFound(table_name.to_string()))?;

        let columns: Vec<ColumnDefinition> = serde_json::from_value(table_def.columns)
            .map_err(|e| FunctionError::DatabaseError(format!("Invalid column data: {}", e)))?;
        let display_to_physical = display_to_physical_map(
            &load_table_column_mappings(&self.db_pool, table_def.id, &columns)
                .await
                .map_err(|e| FunctionError::DatabaseError(e.to_string()))?,
        );

        display_to_physical
            .get(column_name)
            .cloned()
            .ok_or_else(|| {
                FunctionError::ColumnNotFound(format!(
                    "Column '{}' not found in table '{}'",
                    column_name, table_name
                ))
            })
    }

    fn convert_value_to_steel_format(&self, value: &str, column_type: &str) -> String {
        let normalized_type = normalize_data_type(column_type);

        match normalized_type.as_str() {
            "BOOLEAN" | "BOOL" => match value.to_lowercase().as_str() {
                "true" | "t" | "1" | "yes" | "on" => "#true".to_string(),
                "false" | "f" | "0" | "no" | "off" => "#false".to_string(),
                _ => value.to_string(),
            },
            "INTEGER" => value.to_string(),
            _ => value.to_string(),
        }
    }

    async fn validate_column_type_and_get_type(
        &self,
        table_name: &str,
        column_name: &str,
    ) -> Result<String, FunctionError> {
        let column_type = self.get_column_type(table_name, column_name).await?;

        if is_prohibited_type(&column_type) {
            return Err(FunctionError::ProhibitedTypeAccess(format!(
                "Cannot access column '{}' in table '{}' because it has prohibited type '{}'. Steel scripts cannot access columns of type: {}",
                column_name,
                table_name,
                column_type,
                PROHIBITED_TYPES.join(", ")
            )));
        }

        Ok(column_type)
    }

    pub fn steel_get_column(&self, table: &str, column: &str) -> Result<SteelVal, SteelVal> {
        if table == self.current_table {
            // current table
            let column_type = tokio::task::block_in_place(|| {
                let handle = tokio::runtime::Handle::current();
                handle
                    .block_on(async { self.validate_column_type_and_get_type(table, column).await })
            });

            let column_type = match column_type {
                Ok(ct) => ct,
                Err(e) => return Err(SteelVal::StringV(e.to_string().into())),
            };

            return self
                .row_data
                .get(column)
                .map(|v| {
                    let converted = self.convert_value_to_steel_format(v, &column_type);
                    SteelVal::StringV(converted.into())
                })
                .ok_or_else(|| SteelVal::StringV(format!("Column {} not found", column).into()));
        }

        // Cross-table via FK: use exact table name FK convention: "<table>_id"
        let result = tokio::task::block_in_place(|| {
            let handle = tokio::runtime::Handle::current();
            handle.block_on(async {
                let fk_column = format!("{}_id", table);
                let fk_value = self.row_data.get(&fk_column).ok_or_else(|| {
                    FunctionError::ForeignKeyNotFound(format!(
                        "Foreign key column '{}' not found on '{}'",
                        fk_column, self.current_table
                    ))
                })?;

                let column_type = self
                    .validate_column_type_and_get_type(table, column)
                    .await?;
                let row_id = fk_value.parse::<i64>().map_err(|_| {
                    FunctionError::DatabaseError("Invalid foreign key format".into())
                })?;
                if let Some(value) = self.value_overrides.get(&(
                    table.to_string(),
                    row_id,
                    column.to_string(),
                )) {
                    return Ok(self.convert_value_to_steel_format(value, &column_type));
                }
                let physical_column = self.get_physical_column_name(table, column).await?;

                // TODO SQL INJECTION cant figure it out now, user cant make mistake
                let raw_value = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
                    "SELECT \"{}\" FROM \"{}\".\"{}\" WHERE id = $1 AND deleted = FALSE",
                    physical_column, self.schema_name, table
                )))
                .bind(row_id)
                .fetch_one(&*self.db_pool)
                .await
                .map_err(|error| match error {
                    sqlx::Error::RowNotFound => FunctionError::RequiredRowUnavailable {
                        table: table.to_string(),
                        row_id,
                    },
                    _ => FunctionError::DatabaseError(error.to_string()),
                })?;

                let converted = self.convert_value_to_steel_format(&raw_value, &column_type);
                Ok::<String, FunctionError>(converted)
            })
        });

        match result {
            Ok(v) => Ok(SteelVal::StringV(v.into())),
            Err(e) => Err(SteelVal::StringV(e.to_string().into())),
        }
    }

    pub fn steel_get_column_with_index(
        &self,
        table: &str,
        index: i64,
        column: &str,
    ) -> Result<SteelVal, SteelVal> {
        // Cross-table: interpret 'index' as the row id to fetch directly
        if table != self.current_table {
            let result = tokio::task::block_in_place(|| {
                let handle = tokio::runtime::Handle::current();
                handle.block_on(async {
                    let column_type = self
                        .validate_column_type_and_get_type(table, column)
                        .await?;
                    if let Some(value) = self.value_overrides.get(&(
                        table.to_string(),
                        index,
                        column.to_string(),
                    )) {
                        return Ok(self.convert_value_to_steel_format(value, &column_type));
                    }
                    let physical_column = self.get_physical_column_name(table, column).await?;

                    // TODO SQL INJECTION cant figure it out now, user cant make mistake
                    let raw_value = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
                        "SELECT \"{}\" FROM \"{}\".\"{}\" WHERE id = $1 AND deleted = FALSE",
                        physical_column, self.schema_name, table
                    )))
                    .bind(index)
                    .fetch_one(&*self.db_pool)
                    .await
                    .map_err(|error| match error {
                        sqlx::Error::RowNotFound => FunctionError::RequiredRowUnavailable {
                            table: table.to_string(),
                            row_id: index,
                        },
                        _ => FunctionError::DatabaseError(error.to_string()),
                    })?;

                    let converted = self.convert_value_to_steel_format(&raw_value, &column_type);
                    Ok::<String, FunctionError>(converted)
                })
            });

            return match result {
                Ok(v) => Ok(SteelVal::StringV(v.into())),
                Err(e) => Err(SteelVal::StringV(e.to_string().into())),
            };
        }

        // Current table: existing behavior (index in comma-separated string)
        let value = self.steel_get_column(table, column)?;
        if let SteelVal::StringV(s) = value {
            let parts: Vec<_> = s.split(',').collect();
            if let Some(part) = parts.get(index as usize) {
                let trimmed = part.trim();

                let column_type = tokio::task::block_in_place(|| {
                    let handle = tokio::runtime::Handle::current();
                    handle.block_on(async { self.get_column_type(table, column).await })
                });

                match column_type {
                    Ok(ct) => {
                        let converted = self.convert_value_to_steel_format(trimmed, &ct);
                        Ok(SteelVal::StringV(converted.into()))
                    }
                    Err(_) => Ok(SteelVal::StringV(trimmed.into())),
                }
            } else {
                Err(SteelVal::StringV("Index out of bounds".into()))
            }
        } else {
            Err(SteelVal::StringV("Expected comma-separated string".into()))
        }
    }

    pub fn steel_query_sql(&self, query: &str) -> Result<SteelVal, SteelVal> {
        if !is_read_only_query(query) {
            return Err(SteelVal::StringV("Only SELECT queries are allowed".into()));
        }

        if contains_prohibited_column_access(query) {
            return Err(SteelVal::StringV(
                format!(
                    "SQL query may access prohibited column types. Steel scripts cannot access columns of type: {}",
                    PROHIBITED_TYPES.join(", ")
                )
                .into(),
            ));
        }

        let pool = self.db_pool.clone();

        let result = tokio::task::block_in_place(|| {
            let handle = tokio::runtime::Handle::current();
            handle.block_on(async {
                let rows = sqlx::query(sqlx::AssertSqlSafe(query))
                    .fetch_all(&*pool)
                    .await
                    .map_err(|e| SteelVal::StringV(e.to_string().into()))?;

                let mut results = Vec::new();
                for row in rows {
                    let val: String = row
                        .try_get(0)
                        .map_err(|e| SteelVal::StringV(e.to_string().into()))?;
                    results.push(val);
                }

                Ok(results.join(","))
            })
        });

        result.map(|s| SteelVal::StringV(s.into()))
    }
}

fn is_prohibited_type(data_type: &str) -> bool {
    let normalized_type = normalize_data_type(data_type);
    PROHIBITED_TYPES
        .iter()
        .any(|&prohibited| normalized_type.starts_with(prohibited))
}

fn normalize_data_type(data_type: &str) -> String {
    data_type
        .to_uppercase()
        .split('(')
        .next()
        .unwrap_or(data_type)
        .trim()
        .to_string()
}

fn contains_prohibited_column_access(query: &str) -> bool {
    let query_upper = query.to_uppercase();
    let patterns = [
        "EXTRACT(",
        "DATE_PART(",
        "::DATE",
        "::TIMESTAMPTZ",
        "::BIGINT",
    ];
    patterns.iter().any(|p| query_upper.contains(p))
}

fn is_read_only_query(query: &str) -> bool {
    let query = query.trim_start().to_uppercase();
    query.starts_with("SELECT") || query.starts_with("SHOW") || query.starts_with("EXPLAIN")
}

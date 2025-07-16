// src/steel/server/functions.rs
use steel::rvals::SteelVal;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;
use sqlx::Row;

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
    #[error("Prohibited data type access: {0}")]
    ProhibitedTypeAccess(String),
}

// Define prohibited data types (boolean is explicitly allowed)
const PROHIBITED_TYPES: &[&str] = &["BIGINT", "DATE", "TIMESTAMPTZ"];

#[derive(Clone)]
pub struct SteelContext {
    pub current_table: String,
    pub schema_id: i64,
    pub schema_name: String,
    pub row_data: HashMap<String, String>,
    pub db_pool: Arc<PgPool>,
}

impl SteelContext {
    pub async fn get_related_table_name(&self, base_name: &str) -> Result<String, FunctionError> {
        let table_def = sqlx::query!(
            r#"SELECT table_name FROM table_definitions
               WHERE schema_id = $1 AND table_name LIKE $2"#,
            self.schema_id,
            format!("%_{}", base_name)
        )
        .fetch_optional(&*self.db_pool)
        .await
        .map_err(|e| FunctionError::DatabaseError(e.to_string()))?
        .ok_or_else(|| FunctionError::TableNotFound(base_name.to_string()))?;

        Ok(table_def.table_name)
    }

    /// Get column type for a given table and column
    async fn get_column_type(&self, table_name: &str, column_name: &str) -> Result<String, FunctionError> {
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

        // Parse columns JSON to find the column type
        let columns: Vec<String> = serde_json::from_value(table_def.columns)
            .map_err(|e| FunctionError::DatabaseError(format!("Invalid column data: {}", e)))?;

        // Find the column and its type
        for column_def in columns {
            let mut parts = column_def.split_whitespace();
            if let (Some(name), Some(data_type)) = (parts.next(), parts.next()) {
                let column_name_clean = name.trim_matches('"');
                if column_name_clean == column_name {
                    return Ok(data_type.to_string());
                }
            }
        }

        Err(FunctionError::ColumnNotFound(format!(
            "Column '{}' not found in table '{}'",
            column_name,
            table_name
        )))
    }

    /// Convert database value to Steel format based on column type
    fn convert_value_to_steel_format(&self, value: &str, column_type: &str) -> String {
        let normalized_type = normalize_data_type(column_type);

        match normalized_type.as_str() {
            "BOOLEAN" | "BOOL" => {
                // Convert database boolean to Steel boolean syntax
                match value.to_lowercase().as_str() {
                    "true" | "t" | "1" | "yes" | "on" => "#true".to_string(),
                    "false" | "f" | "0" | "no" | "off" => "#false".to_string(),
                    _ => value.to_string(), // Return as-is if not a recognized boolean
                }
            }
            "INTEGER" => {
                value.to_string()
            }
            _ => value.to_string(), // Return as-is for non-boolean types
        }
    }

    /// Validate column type and return the column type if valid
    async fn validate_column_type_and_get_type(&self, table_name: &str, column_name: &str) -> Result<String, FunctionError> {
        let column_type = self.get_column_type(table_name, column_name).await?;

        // Check if this type is prohibited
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

    /// Validate column type before access (legacy method for backward compatibility)
    async fn validate_column_type(&self, table_name: &str, column_name: &str) -> Result<(), FunctionError> {
        self.validate_column_type_and_get_type(table_name, column_name).await?;
        Ok(())
    }

    pub fn steel_get_column(&self, table: &str, column: &str) -> Result<SteelVal, SteelVal> {
        if table == self.current_table {
            // Validate column type for current table access and get the type
            let column_type = tokio::task::block_in_place(|| {
                let handle = tokio::runtime::Handle::current();
                handle.block_on(async {
                    self.validate_column_type_and_get_type(table, column).await
                })
            });

            let column_type = match column_type {
                Ok(ct) => ct,
                Err(e) => return Err(SteelVal::StringV(e.to_string().into())),
            };

            return self.row_data.get(column)
                .map(|v| {
                    let converted_value = self.convert_value_to_steel_format(v, &column_type);
                    SteelVal::StringV(converted_value.into())
                })
                .ok_or_else(|| SteelVal::StringV(format!("Column {} not found", column).into()));
        }

        let base_name = table.split_once('_')
            .map(|(_, rest)| rest)
            .unwrap_or(table);

        let fk_column = format!("{}_id", base_name);
        let fk_value = self.row_data.get(&fk_column)
            .ok_or_else(|| SteelVal::StringV(format!("Foreign key {} not found", fk_column).into()))?;

        // Use `tokio::task::block_in_place` to safely block the thread
        let result = tokio::task::block_in_place(|| {
            let handle = tokio::runtime::Handle::current();
            handle.block_on(async {
                let actual_table = self.get_related_table_name(base_name).await
                    .map_err(|e| SteelVal::StringV(e.to_string().into()))?;

                // Get column type for validation and conversion
                let column_type = self.validate_column_type_and_get_type(&actual_table, column).await
                    .map_err(|e| SteelVal::StringV(e.to_string().into()))?;

                // Fetch the raw value from database
                let raw_value = sqlx::query_scalar::<_, String>(
                    &format!("SELECT {} FROM \"{}\".\"{}\" WHERE id = $1", column, self.schema_name, actual_table)
                )
                .bind(fk_value.parse::<i64>().map_err(|_|
                    SteelVal::StringV("Invalid foreign key format".into()))?)
                .fetch_one(&*self.db_pool)
                .await
                .map_err(|e| SteelVal::StringV(e.to_string().into()))?;

                // Convert to Steel format
                let converted_value = self.convert_value_to_steel_format(&raw_value, &column_type);
                Ok(converted_value)
            })
        });

        result.map(|v| SteelVal::StringV(v.into()))
    }

    pub fn steel_get_column_with_index(
        &self,
        table: &str,
        index: i64,
        column: &str
    ) -> Result<SteelVal, SteelVal> {
        // Get the full value first (this already handles type conversion)
        let value = self.steel_get_column(table, column)?;

        if let SteelVal::StringV(s) = value {
            let parts: Vec<_> = s.split(',').collect();

            if let Some(part) = parts.get(index as usize) {
                let trimmed_part = part.trim();

                // If the original column was boolean type, each part should also be treated as boolean
                // We need to get the column type to determine if conversion is needed
                let column_type = tokio::task::block_in_place(|| {
                    let handle = tokio::runtime::Handle::current();
                    handle.block_on(async {
                        self.get_column_type(table, column).await
                    })
                });

                match column_type {
                    Ok(ct) => {
                        let converted_part = self.convert_value_to_steel_format(trimmed_part, &ct);
                        Ok(SteelVal::StringV(converted_part.into()))
                    }
                    Err(_) => {
                        // If we can't get the type, return as-is
                        Ok(SteelVal::StringV(trimmed_part.into()))
                    }
                }
            } else {
                Err(SteelVal::StringV("Index out of bounds".into()))
            }
        } else {
            Err(SteelVal::StringV("Expected comma-separated string".into()))
        }
    }

    pub fn steel_query_sql(&self, query: &str) -> Result<SteelVal, SteelVal> {
        // Validate query is read-only
        if !is_read_only_query(query) {
            return Err(SteelVal::StringV(
                "Only SELECT queries are allowed".into()
            ));
        }

        // Check if query might access prohibited columns
        if contains_prohibited_column_access(query) {
            return Err(SteelVal::StringV(format!(
                "SQL query may access prohibited column types. Steel scripts cannot access columns of type: {}",
                PROHIBITED_TYPES.join(", ")
            ).into()));
        }

        let pool = self.db_pool.clone();

        // Use `tokio::task::block_in_place` to safely block the thread
        let result = tokio::task::block_in_place(|| {
            let handle = tokio::runtime::Handle::current();
            handle.block_on(async {
                // Execute and get first column of all rows as strings
                let rows = sqlx::query(query)
                    .fetch_all(&*pool)
                    .await
                    .map_err(|e| SteelVal::StringV(e.to_string().into()))?;

                let mut results = Vec::new();
                for row in rows {
                    let val: String = row.try_get(0)
                        .map_err(|e| SteelVal::StringV(e.to_string().into()))?;
                    results.push(val);
                }

                Ok(results.join(","))
            })
        });

        result.map(|s| SteelVal::StringV(s.into()))
    }
}

/// Check if a data type is prohibited for Steel scripts
fn is_prohibited_type(data_type: &str) -> bool {
    let normalized_type = normalize_data_type(data_type);
    PROHIBITED_TYPES.iter().any(|&prohibited| normalized_type.starts_with(prohibited))
}

/// Normalize data type for comparison (handle NUMERIC variations, etc.)
fn normalize_data_type(data_type: &str) -> String {
    data_type.to_uppercase()
        .split('(')  // Remove precision/scale from NUMERIC(x,y)
        .next()
        .unwrap_or(data_type)
        .trim()
        .to_string()
}

/// Basic check for prohibited column access in SQL queries
/// This is a simple heuristic - more sophisticated parsing could be added
fn contains_prohibited_column_access(query: &str) -> bool {
    let query_upper = query.to_uppercase();

    // Look for common patterns that might indicate prohibited type access
    // This is a basic implementation - you might want to enhance this
    let patterns = [
        "EXTRACT(", // Common with DATE/TIMESTAMPTZ
        "DATE_PART(", // Common with DATE/TIMESTAMPTZ
        "::DATE",
        "::TIMESTAMPTZ",
        "::BIGINT",
    ];

    patterns.iter().any(|pattern| query_upper.contains(pattern))
}

fn is_read_only_query(query: &str) -> bool {
    let query = query.trim_start().to_uppercase();
    query.starts_with("SELECT") ||
    query.starts_with("SHOW") ||
    query.starts_with("EXPLAIN")
}

/// Helper function to convert initial row data for boolean columns
pub async fn convert_row_data_for_steel(
    db_pool: &PgPool,
    schema_id: i64,
    table_name: &str,
    row_data: &mut HashMap<String, String>,
) -> Result<(), sqlx::Error> {
    // Get table definition to check column types
    let table_def = sqlx::query!(
        r#"SELECT columns FROM table_definitions
           WHERE schema_id = $1 AND table_name = $2"#,
        schema_id,
        table_name
    )
    .fetch_optional(db_pool)
    .await?
    .ok_or_else(|| sqlx::Error::RowNotFound)?;

    // Parse columns to find boolean types
    if let Ok(columns) = serde_json::from_value::<Vec<String>>(table_def.columns) {
        for column_def in columns {
            let mut parts = column_def.split_whitespace();
            if let (Some(name), Some(data_type)) = (parts.next(), parts.next()) {
                let column_name = name.trim_matches('"');
                let normalized_type = normalize_data_type(data_type);

                // Fixed: Use traditional if let instead of let chains
                if normalized_type == "BOOLEAN" || normalized_type == "BOOL" {
                    if let Some(value) = row_data.get_mut(column_name) {
                        // Convert boolean value to Steel format
                        *value = match value.to_lowercase().as_str() {
                            "true" | "t" | "1" | "yes" | "on" => "#true".to_string(),
                            "false" | "f" | "0" | "no" | "off" => "#false".to_string(),
                            _ => value.clone(), // Keep original if not recognized
                        };
                    }
                }
            }
        }
    }

    Ok(())
}

// src/steel/server/functions.rs

use crate::shared::column_mapping::{display_to_physical_map, load_table_column_mappings};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use sqlx::PgPool;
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
    #[error("Aggregate '{operation}' has no non-null values for '{table}.{column}'")]
    EmptyAggregate {
        operation: String,
        table: String,
        column: String,
    },
}

const PROHIBITED_TYPES: &[&str] = &["BIGINT", "DATE", "TIMESTAMPTZ"];

#[derive(Clone)]
pub struct SteelContext {
    pub current_table: String,
    pub current_row_id: Option<i64>,
    pub schema_id: i64,
    pub schema_name: String,
    pub row_data: HashMap<String, String>,
    pub db_pool: Arc<PgPool>,
    pub value_overrides: HashMap<(String, i64, String), String>,
    pub aggregate_values: HashMap<(String, String, String, String), String>,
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
            return self
                .row_data
                .get(column)
                .map(|value| SteelVal::StringV(value.clone().into()))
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

    pub fn steel_related_aggregate(
        &self,
        operation: &str,
        table: &str,
        column: &str,
    ) -> Result<SteelVal, SteelVal> {
        if let Some(value) = self.aggregate_values.iter().find_map(|(key, value)| {
            (key.0 == operation && key.1 == table && key.2 == column).then_some(value)
        }) {
            return if matches!(operation, "any" | "all") {
                Ok(SteelVal::BoolV(value == "true" || value == "t" || value == "1"))
            } else {
                Ok(SteelVal::StringV(value.clone().into()))
            };
        }

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                let via_table = self.infer_related_via_table(table).await?;
                self.resolve_related_aggregate(operation, table, column, &via_table).await
            })
        });

        result
            .map(|value| {
                if matches!(operation, "any" | "all") {
                    SteelVal::BoolV(value == "true" || value == "t" || value == "1")
                } else {
                    SteelVal::StringV(value.into())
                }
            })
            .map_err(|error| SteelVal::StringV(error.to_string().into()))
    }

    async fn infer_related_via_table(&self, table: &str) -> Result<String, FunctionError> {
        let candidates = sqlx::query_scalar::<_, String>(
            r#"SELECT via.table_name
               FROM table_definition_links target_link
               JOIN table_definitions target ON target.id = target_link.source_table_id
               JOIN table_definitions via ON via.id = target_link.linked_table_id
               WHERE target.schema_id = $1
                 AND target.table_name = $2
                 AND (
                     via.table_name = $3
                     OR EXISTS (
                         SELECT 1
                         FROM table_definition_links current_link
                         JOIN table_definitions current_table ON current_table.id = current_link.source_table_id
                         WHERE current_table.schema_id = $1
                           AND current_table.table_name = $3
                           AND current_link.linked_table_id = via.id
                     )
                 )
               ORDER BY via.table_name"#,
        )
        .bind(self.schema_id)
        .bind(table)
        .bind(&self.current_table)
        .fetch_all(&*self.db_pool)
        .await
        .map_err(|error| FunctionError::DatabaseError(error.to_string()))?;

        match candidates.as_slice() {
            [via_table] => Ok(via_table.clone()),
            [] => Err(FunctionError::ForeignKeyNotFound(format!(
                "No child or shared-parent relationship from '{}' to '{}'",
                self.current_table, table
            ))),
            _ => Err(FunctionError::ForeignKeyNotFound(format!(
                "Relationship from '{}' to '{}' is ambiguous through: {}",
                self.current_table,
                table,
                candidates.join(", ")
            ))),
        }
    }

    async fn resolve_related_aggregate(
        &self,
        operation: &str,
        table: &str,
        column: &str,
        via_table: &str,
    ) -> Result<String, FunctionError> {
        let relation_id = if via_table == self.current_table {
            match self.current_row_id {
                Some(row_id) => row_id,
                None if matches!(operation, "sum" | "count" | "count_distinct") => {
                    return Ok("0".to_string());
                }
                None => {
                    return Err(FunctionError::EmptyAggregate {
                        operation: operation.to_string(),
                        table: table.to_string(),
                        column: column.to_string(),
                    });
                }
            }
        } else {
            self.row_data
                .get(&format!("{}_id", via_table))
                .ok_or_else(|| {
                    FunctionError::ForeignKeyNotFound(format!(
                        "Foreign key column '{}_id' not found on '{}'",
                        via_table, self.current_table
                    ))
                })?
                .parse::<i64>()
                .map_err(|_| FunctionError::DatabaseError("Invalid foreign key format".into()))?
        };

        let target_links_via = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS(
                SELECT 1
                FROM table_definition_links target_link
                JOIN table_definitions target ON target.id = target_link.source_table_id
                JOIN table_definitions via ON via.id = target_link.linked_table_id
                WHERE target.schema_id = $1
                  AND target.table_name = $2
                  AND via.table_name = $3
            )"#,
        )
        .bind(self.schema_id)
        .bind(table)
        .bind(via_table)
        .fetch_one(&*self.db_pool)
        .await
        .map_err(|error| FunctionError::DatabaseError(error.to_string()))?;
        if !target_links_via {
            return Err(FunctionError::ForeignKeyNotFound(format!(
                "Table '{}' does not link to '{}'",
                table, via_table
            )));
        }

        if via_table != self.current_table {
            let current_links_via = sqlx::query_scalar::<_, bool>(
                r#"SELECT EXISTS(
                    SELECT 1
                    FROM table_definition_links current_link
                    JOIN table_definitions current_table ON current_table.id = current_link.source_table_id
                    JOIN table_definitions via ON via.id = current_link.linked_table_id
                    WHERE current_table.schema_id = $1
                      AND current_table.table_name = $2
                      AND via.table_name = $3
                )"#,
            )
            .bind(self.schema_id)
            .bind(&self.current_table)
            .bind(via_table)
            .fetch_one(&*self.db_pool)
            .await
            .map_err(|error| FunctionError::DatabaseError(error.to_string()))?;
            if !current_links_via {
                return Err(FunctionError::ForeignKeyNotFound(format!(
                    "Tables '{}' and '{}' do not share relationship '{}'",
                    self.current_table, table, via_table
                )));
            }
        }

        let column_type = self.get_column_type(table, column).await?;
        let normalized_type = normalize_data_type(&column_type);
        match operation {
            "sum" | "min" | "max"
                if !matches!(normalized_type.as_str(), "INT" | "INTEGER" | "DECIMAL" | "NUMERIC") =>
            {
                return Err(FunctionError::ProhibitedTypeAccess(format!(
                    "Aggregate '{}' requires an integer or decimal column, got '{}' for '{}.{}'",
                    operation, column_type, table, column
                )));
            }
            "any" | "all" if normalized_type != "BOOLEAN" && normalized_type != "BOOL" => {
                return Err(FunctionError::ProhibitedTypeAccess(format!(
                    "Aggregate '{}' requires a boolean column, got '{}' for '{}.{}'",
                    operation, column_type, table, column
                )));
            }
            "sum" | "min" | "max" | "count" | "count_distinct" | "any" | "all" => {}
            _ => {
                return Err(FunctionError::DatabaseError(format!(
                    "Unsupported related aggregate operation '{}'",
                    operation
                )));
            }
        }

        let physical_column = self.get_physical_column_name(table, column).await?;
        let expression = match operation {
            "sum" => format!("COALESCE(SUM(\"{}\"), 0)::TEXT", physical_column),
            "min" => format!("MIN(\"{}\")::TEXT", physical_column),
            "max" => format!("MAX(\"{}\")::TEXT", physical_column),
            "count" => format!("COUNT(\"{}\")::TEXT", physical_column),
            "count_distinct" => {
                format!("COUNT(DISTINCT \"{}\")::TEXT", physical_column)
            }
            "any" => format!("BOOL_OR(\"{}\")::TEXT", physical_column),
            "all" => format!("BOOL_AND(\"{}\")::TEXT", physical_column),
            _ => unreachable!(),
        };
        let sql = format!(
            "SELECT {} FROM \"{}\".\"{}\" WHERE \"{}_id\" = $1 AND deleted = FALSE",
            expression, self.schema_name, table, via_table
        );
        let value = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
            .bind(relation_id)
            .fetch_one(&*self.db_pool)
            .await
            .map_err(|error| FunctionError::DatabaseError(error.to_string()))?;

        value.ok_or_else(|| {
            FunctionError::EmptyAggregate {
                operation: operation.to_string(),
                table: table.to_string(),
                column: column.to_string(),
            }
        })
    }

    pub fn steel_related_count_rows(
        &self,
        table: &str,
    ) -> Result<SteelVal, SteelVal> {
        if let Some(value) = self.aggregate_values.iter().find_map(|(key, value)| {
            (key.0 == "count_rows" && key.1 == table).then_some(value)
        }) {
            return Ok(SteelVal::StringV(value.clone().into()));
        }
        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                let via_table = self.infer_related_via_table(table).await?;
                let relation_id = if via_table == self.current_table {
                    match self.current_row_id {
                        Some(row_id) => row_id,
                        None => return Ok("0".to_string()),
                    }
                } else {
                    self.row_data
                        .get(&format!("{}_id", via_table))
                        .ok_or_else(|| {
                            FunctionError::ForeignKeyNotFound(format!(
                                "Foreign key column '{}_id' not found",
                                via_table
                            ))
                        })?
                        .parse::<i64>()
                        .map_err(|_| FunctionError::DatabaseError("Invalid foreign key format".into()))?
                };
                let sql = format!(
                    "SELECT COUNT(*)::TEXT FROM \"{}\".\"{}\" WHERE \"{}_id\" = $1 AND deleted = FALSE",
                    self.schema_name, table, via_table
                );
                sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql))
                    .bind(relation_id)
                    .fetch_one(&*self.db_pool)
                    .await
                    .map_err(|error| FunctionError::DatabaseError(error.to_string()))
            })
        });
        result
            .map(|value| SteelVal::StringV(value.into()))
            .map_err(|error| SteelVal::StringV(error.to_string().into()))
    }

    pub fn steel_related_exists(&self, table: &str) -> Result<SteelVal, SteelVal> {
        if let Some(value) = self.aggregate_values.iter().find_map(|(key, value)| {
            (key.0 == "exists" && key.1 == table).then_some(value)
        }) {
            return Ok(SteelVal::BoolV(value == "true"));
        }
        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                let via_table = self.infer_related_via_table(table).await?;
                let relation_id = if via_table == self.current_table {
                    match self.current_row_id {
                        Some(row_id) => row_id,
                        None => return Ok(false),
                    }
                } else {
                    self.row_data
                        .get(&format!("{}_id", via_table))
                        .ok_or_else(|| {
                            FunctionError::ForeignKeyNotFound(format!(
                                "Foreign key column '{}_id' not found",
                                via_table
                            ))
                        })?
                        .parse::<i64>()
                        .map_err(|_| FunctionError::DatabaseError("Invalid foreign key format".into()))?
                };
                let sql = format!(
                    "SELECT EXISTS(SELECT 1 FROM \"{}\".\"{}\" WHERE \"{}_id\" = $1 AND deleted = FALSE)",
                    self.schema_name, table, via_table
                );
                sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
                    .bind(relation_id)
                    .fetch_one(&*self.db_pool)
                    .await
                    .map_err(|error| FunctionError::DatabaseError(error.to_string()))
            })
        });
        result
            .map(SteelVal::BoolV)
            .map_err(|error| SteelVal::StringV(error.to_string().into()))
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

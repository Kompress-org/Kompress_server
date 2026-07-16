// src/steel/server/functions.rs

use crate::shared::column_mapping::{display_to_physical_map, load_table_column_mappings};
use crate::table_script::handlers::dependency_analyzer::{
    resolve_anchored_relationship_path, RelationshipHop, RelationshipLink,
};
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
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        if let Some(value) = self.aggregate_values.iter().find_map(|(key, value)| {
            (key.0 == operation && key.1 == table && key.2 == column && key.3 == anchor)
                .then_some(value)
        }) {
            return if value.is_empty() {
                Ok(SteelVal::StringV(String::new().into()))
            } else if matches!(operation, "any" | "all") {
                Ok(SteelVal::BoolV(value == "true" || value == "t" || value == "1"))
            } else {
                Ok(SteelVal::StringV(value.clone().into()))
            };
        }

        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                self.resolve_related_aggregate(operation, table, column, anchor).await
            })
        });

        result
            .map(|value| {
                if value.is_empty() {
                    SteelVal::StringV(String::new().into())
                } else if matches!(operation, "any" | "all") {
                    SteelVal::BoolV(value == "true" || value == "t" || value == "1")
                } else {
                    SteelVal::StringV(value.into())
                }
            })
            .map_err(|error| SteelVal::StringV(error.to_string().into()))
    }

    async fn resolve_relationship_path(
        &self,
        table: &str,
        anchor: &str,
    ) -> Result<Vec<RelationshipHop>, FunctionError> {
        let links = sqlx::query_as::<_, (String, String)>(
            r#"SELECT source.table_name, target.table_name
               FROM table_definition_links link
               JOIN table_definitions source ON source.id = link.source_table_id
               JOIN table_definitions target ON target.id = link.linked_table_id
               WHERE source.schema_id = $1 AND target.schema_id = $1"#,
        )
        .bind(self.schema_id)
        .fetch_all(&*self.db_pool)
        .await
        .map_err(|error| FunctionError::DatabaseError(error.to_string()))?
        .into_iter()
        .map(|(source_table, target_table)| RelationshipLink {
            source_table,
            target_table,
        })
        .collect::<Vec<_>>();

        resolve_anchored_relationship_path(&self.current_table, table, anchor, &links)
            .map_err(FunctionError::ForeignKeyNotFound)
    }

    fn reachable_rows_sql(
        &self,
        start_table: &str,
        target_table: &str,
        target_column: Option<&str>,
        path: &[RelationshipHop],
    ) -> String {
        let mut sql = format!(
            "SELECT DISTINCT t{}.id{} FROM \"{}\".\"{}\" t0",
            path.len(),
            target_column
                .map(|column| format!(", t{}.\"{}\" AS value", path.len(), column))
                .unwrap_or_default(),
            self.schema_name,
            start_table
        );
        for (index, hop) in path.iter().enumerate() {
            let current = format!("t{}", index);
            let next = format!("t{}", index + 1);
            let condition = if hop.fk_source_table == hop.from_table {
                format!("{}.id = {}.\"{}\"", next, current, hop.fk_column)
            } else {
                format!("{}.\"{}\" = {}.id", next, hop.fk_column, current)
            };
            sql.push_str(&format!(
                " JOIN \"{}\".\"{}\" {} ON {} AND {}.deleted = FALSE",
                self.schema_name, hop.to_table, next, condition, next
            ));
        }
        sql.push_str(" WHERE t0.id = $1 AND t0.deleted = FALSE");
        debug_assert_eq!(path.last().map(|hop| hop.to_table.as_str()).unwrap_or(start_table), target_table);
        sql
    }

    fn aggregate_query_start<'a>(
        &'a self,
        path: &'a [RelationshipHop],
    ) -> Result<Option<(i64, &'a str, &'a [RelationshipHop])>, FunctionError> {
        if let Some(row_id) = self.current_row_id {
            return Ok(Some((row_id, &self.current_table, path)));
        }
        let Some(first) = path.first() else {
            return Ok(None);
        };
        if first.fk_source_table != first.from_table {
            return Ok(None);
        }
        let row_id = self
            .row_data
            .get(&first.fk_column)
            .ok_or_else(|| {
                FunctionError::ForeignKeyNotFound(format!(
                    "Foreign key column '{}' not found on pending '{}' row",
                    first.fk_column, self.current_table
                ))
            })?
            .parse::<i64>()
            .map_err(|_| FunctionError::DatabaseError("Invalid foreign key format".into()))?;
        Ok(Some((row_id, first.to_table.as_str(), &path[1..])))
    }

    async fn resolve_related_aggregate(
        &self,
        operation: &str,
        table: &str,
        column: &str,
        anchor: &str,
    ) -> Result<String, FunctionError> {
        let path = self.resolve_relationship_path(table, anchor).await?;
        let Some((start_row_id, start_table, query_path)) = self.aggregate_query_start(&path)? else {
            return Err(FunctionError::ForeignKeyNotFound(format!(
                "Cannot resolve aggregate path from pending '{}' row",
                self.current_table
            )));
        };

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
            "sum" => format!("SUM(\"{}\")::TEXT", physical_column),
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
        let reachable = self.reachable_rows_sql(start_table, table, Some(&physical_column), query_path);
        let sql = format!("SELECT {} FROM ({}) reachable", expression.replace(&format!("\"{}\"", physical_column), "value"), reachable);
        let value = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
            .bind(start_row_id)
            .fetch_one(&*self.db_pool)
            .await
            .map_err(|error| FunctionError::DatabaseError(error.to_string()))?;

        Ok(value.unwrap_or_default())
    }

    pub fn steel_related_count_rows(
        &self,
        table: &str,
        anchor: &str,
    ) -> Result<SteelVal, SteelVal> {
        if let Some(value) = self.aggregate_values.iter().find_map(|(key, value)| {
            (key.0 == "count_rows" && key.1 == table && key.3 == anchor).then_some(value)
        }) {
            return Ok(SteelVal::StringV(value.clone().into()));
        }
        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                let path = self.resolve_relationship_path(table, anchor).await?;
                let Some((row_id, start_table, query_path)) = self.aggregate_query_start(&path)? else {
                    return Err(FunctionError::ForeignKeyNotFound(format!(
                        "Cannot resolve aggregate path from pending '{}' row",
                        self.current_table
                    )));
                };
                let sql = format!("SELECT COUNT(*)::TEXT FROM ({}) reachable", self.reachable_rows_sql(start_table, table, None, query_path));
                sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql))
                    .bind(row_id)
                    .fetch_one(&*self.db_pool)
                    .await
                    .map_err(|error| FunctionError::DatabaseError(error.to_string()))
            })
        });
        result
            .map(|value| SteelVal::StringV(value.into()))
            .map_err(|error| SteelVal::StringV(error.to_string().into()))
    }

    pub fn steel_related_exists(&self, table: &str, anchor: &str) -> Result<SteelVal, SteelVal> {
        if let Some(value) = self.aggregate_values.iter().find_map(|(key, value)| {
            (key.0 == "exists" && key.1 == table && key.3 == anchor).then_some(value)
        }) {
            return Ok(SteelVal::BoolV(value == "true"));
        }
        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                let path = self.resolve_relationship_path(table, anchor).await?;
                let Some((row_id, start_table, query_path)) = self.aggregate_query_start(&path)? else {
                    return Err(FunctionError::ForeignKeyNotFound(format!(
                        "Cannot resolve aggregate path from pending '{}' row",
                        self.current_table
                    )));
                };
                let sql = format!("SELECT EXISTS(SELECT 1 FROM ({}) reachable)", self.reachable_rows_sql(start_table, table, None, query_path));
                sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
                    .bind(row_id)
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

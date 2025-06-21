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
}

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

    pub fn steel_get_column(&self, table: &str, column: &str) -> Result<SteelVal, SteelVal> {
        if table == self.current_table {
            return self.row_data.get(column)
                .map(|v| SteelVal::StringV(v.clone().into()))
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

                // Add quotes around the table name
                sqlx::query_scalar::<_, String>(
                    &format!("SELECT {} FROM \"{}\".\"{}\" WHERE id = $1", column, self.schema_name, actual_table)
                )
                .bind(fk_value.parse::<i64>().map_err(|_|
                    SteelVal::StringV("Invalid foreign key format".into()))?)
                .fetch_one(&*self.db_pool)
                .await
                .map_err(|e| SteelVal::StringV(e.to_string().into()))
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
        let value = self.steel_get_column(table, column)?;
        if let SteelVal::StringV(s) = value {
            let parts: Vec<_> = s.split(',').collect();
            parts.get(index as usize)
                .map(|v| SteelVal::StringV(v.trim().into()))
                .ok_or_else(|| SteelVal::StringV("Index out of bounds".into()))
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

fn is_read_only_query(query: &str) -> bool {
    let query = query.trim_start().to_uppercase();
    query.starts_with("SELECT") ||
    query.starts_with("SHOW") ||
    query.starts_with("EXPLAIN")
}

// src/steel/server/functions.rs
use steel::rvals::SteelVal;
use sqlx::{PgPool, FromRow};
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;
use serde_json::Value;
use sqlx::postgres::PgRow;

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

pub struct SteelContext {
    pub current_table: String,
    pub profile_id: i64,
    pub row_data: HashMap<String, String>,
    pub db_pool: Arc<PgPool>,
}

impl SteelContext {
    pub async fn get_related_table_name(&self, base_name: &str) -> Result<String, FunctionError> {
        let table_def = sqlx::query!(
            r#"SELECT table_name FROM table_definitions
               WHERE profile_id = $1 AND table_name LIKE $2"#,
            self.profile_id,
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

        // Convert to async block for database access
        let result = tokio::runtime::Runtime::new().unwrap().block_on(async {
            let actual_table = self.get_related_table_name(base_name).await
                .map_err(|e| SteelVal::StringV(e.to_string().into()))?;

            sqlx::query_scalar::<_, String>(
                &format!("SELECT {} FROM {} WHERE id = $1", column, actual_table)
            )
            .bind(fk_value.parse::<i64>().map_err(|_| 
                SteelVal::StringV("Invalid foreign key format".into()))?)
            .fetch_one(&*self.db_pool)
            .await
            .map_err(|e| SteelVal::StringV(e.to_string().into()))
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
}

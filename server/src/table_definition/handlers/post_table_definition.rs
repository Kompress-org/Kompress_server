// src/table_definition/handlers/post_table_definition.rs
use tonic::Status;
use sqlx::PgPool;
use serde_json::json;
use common::proto::multieko2::table_definition::{PostTableDefinitionRequest, TableDefinitionResponse};

// Validate SQL identifiers
fn is_valid_identifier(s: &str) -> bool {
    !s.is_empty() &&
    s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') &&
    !s.starts_with('_') &&
    !s.chars().next().unwrap().is_ascii_digit()
}

// Sanitize SQL identifiers
fn sanitize_identifier(s: &str) -> String {
    s.replace(|c: char| !c.is_ascii_alphanumeric() && c != '_', "")
        .trim()
        .to_lowercase()
}

pub async fn post_table_definition(
    db_pool: &PgPool,
    mut request: PostTableDefinitionRequest,
) -> Result<TableDefinitionResponse, Status> {
    // Validate and sanitize table name
    let table_name = sanitize_identifier(&request.table_name);
    if !is_valid_identifier(&table_name) {
        return Err(Status::invalid_argument("Invalid table name"));
    }

    // Validate and sanitize columns
    let mut columns = Vec::with_capacity(request.columns.len());
    for col in request.columns.drain(..) {
        let clean_col = sanitize_identifier(&col);
        if !is_valid_identifier(&clean_col) {
            return Err(Status::invalid_argument(format!("Invalid column name: {}", col)));
        }
        columns.push(clean_col);
    }

    // Validate and sanitize indexes
    let mut indexes = Vec::with_capacity(request.indexes.len());
    for idx in request.indexes.drain(..) {
        let clean_idx = sanitize_identifier(&idx);
        if !is_valid_identifier(&clean_idx) {
            return Err(Status::invalid_argument(format!("Invalid index name: {}", idx)));
        }
        indexes.push(clean_idx);
    }

    // Generate SQL with proper quoting
    let (create_sql, index_sql) = generate_table_sql(&table_name, &columns, &indexes);

    // Store definition in table_definitions
    sqlx::query!(
        r#"INSERT INTO table_definitions
        (firma, table_name, columns, indexes)
        VALUES ($1, $2, $3, $4)"#,
        "system", // Or get from auth context
        &table_name,
        json!(columns), // Use serde_json::json! to convert Vec<String> to JsonValue
        json!(indexes)  // Use serde_json::json! to convert Vec<String> to JsonValue
    )
    .execute(db_pool)
    .await
    .map_err(|e| {
        if let Some(db_err) = e.as_database_error() {
            if db_err.constraint() == Some("table_definitions_table_name_key") {
                return Status::already_exists("Table already exists");
            }
        }
        Status::internal(format!("Database error: {}", e))
    })?;

    // Execute the generated SQL
    sqlx::query(&create_sql)
        .execute(db_pool)
        .await
        .map_err(|e| Status::internal(format!("Table creation failed: {}", e)))?;

    // Iterate over a reference to index_sql to avoid moving it
    for sql in &index_sql {
        sqlx::query(&sql)
            .execute(db_pool)
            .await
            .map_err(|e| Status::internal(format!("Index creation failed: {}", e)))?;
    }

    Ok(TableDefinitionResponse {
        success: true,
        sql: format!("{}\n{}", create_sql, index_sql.join("\n")),
    })
}

fn generate_table_sql(table_name: &str, columns: &[String], indexes: &[String]) -> (String, Vec<String>) {
    // Generate quoted column definitions
    let columns_sql = columns.iter()
        .map(|c| format!("\"{}\" TEXT", c))
        .collect::<Vec<_>>()
        .join(",\n    ");

    // Create table with proper quoting
    let create_sql = format!(
        "CREATE TABLE \"{}\" (
            id BIGSERIAL PRIMARY KEY,
            deleted BOOLEAN NOT NULL DEFAULT FALSE,
            firma TEXT NOT NULL,
            {},
            created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
        )", table_name, columns_sql);

    // Always include firma index
    let mut all_indexes = vec!["firma".to_string()];
    all_indexes.extend(indexes.iter().cloned());
    all_indexes.dedup();

    // Generate safe index SQL
    let index_sql = all_indexes.iter()
        .map(|i| format!(
            "CREATE INDEX idx_{}_{} ON \"{}\" (\"{}\")",
            table_name, i, table_name, i
        ))
        .collect();

    (create_sql, index_sql)
}

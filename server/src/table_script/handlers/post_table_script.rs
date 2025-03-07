// src/table_script/handlers/post_table_script.rs
use tonic::Status;
use sqlx::{PgPool, Error as SqlxError};
use common::proto::multieko2::table_script::{PostTableScriptRequest, TableScriptResponse};
use regex::Regex;
use std::collections::HashSet;

pub async fn post_table_script(
    db_pool: &PgPool,
    request: PostTableScriptRequest,
) -> Result<TableScriptResponse, Status> {
    // Fetch table definition
    let table_def = sqlx::query!(
        r#"SELECT table_name, columns, linked_table_id
        FROM table_definitions WHERE id = $1"#,
        request.table_definition_id
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Database error: {}", e)))?
    .ok_or_else(|| Status::not_found("Table definition not found"))?;

    // Extract source tables and columns from the script
    let (source_tables, source_columns) = extract_sources(&request.script, &db_pool).await
        .map_err(|e| Status::invalid_argument(format!("Source extraction error: {}", e)))?;

    // Store script in database
    let script_record = sqlx::query!(
        r#"INSERT INTO table_scripts
        (table_definitions_id, target_column, script, source_tables, source_columns, description)
        VALUES ($1, $2, $3, $4, $5, $6)
        RETURNING id"#,
        request.table_definition_id,
        request.target_column,
        request.script,
        &source_tables as &[String],
        &source_columns as &[String],
        request.description.unwrap_or_default()
    )
    .fetch_one(db_pool)
    .await
    .map_err(|e| match e {
        SqlxError::Database(db_err) if db_err.constraint() == Some("table_scripts_table_definitions_id_target_column_key") => {
            Status::already_exists("Script already exists for this column")
        }
        _ => Status::internal(format!("Database error: {}", e)),
    })?;

    Ok(TableScriptResponse {
        id: script_record.id,
        warnings: String::new(),
    })
}

// Extract source tables and columns from the script
async fn extract_sources(script: &str, pool: &PgPool) -> Result<(Vec<String>, Vec<String>), String> {
    let mut tables = HashSet::new();
    let mut columns = HashSet::new();
    
    // Regular expression to find table/column references
    // In Steel, we're looking for patterns like:
    // - (get-table-column "table_name" "column_name")
    // - column8 (for the current table)
    
    // Pattern for explicit table.column references
    let table_column_pattern = Regex::new(r#"\(get-table-column\s+"([^"]+)"\s+"([^"]+)"\)"#)
        .map_err(|e| format!("Regex error: {}", e))?;
    
    // Add current table's columns (simple column references)
    let column_pattern = Regex::new(r#"column\d+"#)
        .map_err(|e| format!("Regex error: {}", e))?;
    
    // Find all table.column references
    for cap in table_column_pattern.captures_iter(script) {
        if let (Some(table_match), Some(column_match)) = (cap.get(1), cap.get(2)) {
            let table_name = table_match.as_str().to_string();
            let column_name = column_match.as_str().to_string();
            
            // Verify table exists in the database
            let table_exists = sqlx::query!(
                "SELECT EXISTS(SELECT 1 FROM pg_tables WHERE tablename = $1) as exists",
                table_name
            )
            .fetch_one(pool)
            .await
            .map_err(|e| format!("Database error: {}", e))?
            .exists
            .unwrap_or(false);
            
            if !table_exists {
                return Err(format!("Referenced table '{}' does not exist", table_name));
            }
            
            tables.insert(table_name);
            columns.insert(format!("{}.{}", table_name, column_name));
        }
    }
    
    // Find simple column references (assumed to be from the current table)
    for column_match in column_pattern.find_iter(script) {
        columns.insert(column_match.as_str().to_string());
    }
    
    // Ensure at least one table is identified
    if tables.is_empty() {
        // If no explicit tables found, assume it's using the current table
        tables.insert("current".to_string());
    }
    
    Ok((tables.into_iter().collect(), columns.into_iter().collect()))
}

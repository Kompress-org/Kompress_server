// src/table_definition/handlers/post_table_definition.rs
use tonic::Status;
use sqlx::{PgPool, Row};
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
    // Validate and sanitize inputs
    let table_name = sanitize_identifier(&request.table_name);
    if !is_valid_identifier(&table_name) {
        return Err(Status::invalid_argument("Invalid table name"));
    }

    // Lookup or create profile
    let profile = sqlx::query!(
        "INSERT INTO profiles (name) VALUES ($1)
         ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
         RETURNING id",
        request.profile_name
    )
    .fetch_one(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Profile error: {}", e)))?;

    // Validate linked table if provided
    let linked_table_id = if let Some(linked_table) = &request.linked_table_name {
        let lt = sqlx::query!(
            "SELECT id FROM table_definitions
             WHERE profile_id = $1 AND table_name = $2",
            profile.id,
            sanitize_identifier(linked_table)
        )
        .fetch_optional(db_pool)
        .await
        .map_err(|e| Status::internal(format!("Linked table lookup failed: {}", e)))?;

        lt.map(|r| r.id)
            .ok_or_else(|| Status::not_found("Linked table not found in profile"))?
    } else {
        None
    };

    // Validate columns and indexes (add data type support)
    let mut columns = Vec::new();
    for col_def in request.columns.drain(..) {
        let col_name = sanitize_identifier(&col_def.name);
        if !is_valid_identifier(&col_name) {
            return Err(Status::invalid_argument(format!("Invalid column name: {}", col_def.name)));
        }
        // Add data type validation here
        columns.push(format!("\"{}\" {}", col_name, col_def.data_type));
    }

    let mut indexes = Vec::new();
    for idx in request.indexes.drain(..) {
        let idx_name = sanitize_identifier(&idx);
        if !is_valid_identifier(&idx_name) {
            return Err(Status::invalid_argument(format!("Invalid index name: {}", idx)));
        }
        indexes.push(idx_name);
    }

    // Generate SQL
    let (create_sql, index_sql) = generate_table_sql(&table_name, &columns, &indexes);

    // Store definition
    sqlx::query!(
        r#"INSERT INTO table_definitions
        (profile_id, table_name, columns, indexes, linked_table_id)
        VALUES ($1, $2, $3, $4, $5)"#,
        profile.id,
        &table_name,
        json!(columns),
        json!(indexes),
        linked_table_id
    )
    .execute(db_pool)
    .await
    .map_err(|e| {
        if let Some(db_err) = e.as_database_error() {
            if db_err.constraint() == Some("idx_table_definitions_profile_table") {
                return Status::already_exists("Table already exists in this profile");
            }
        }
        Status::internal(format!("Database error: {}", e))
    })?;

    // Execute generated SQL
    sqlx::query(&create_sql)
        .execute(db_pool)
        .await
        .map_err(|e| Status::internal(format!("Table creation failed: {}", e)))?;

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
    let columns_sql = columns.join(",\n    ");

    let create_sql = format!(
        "CREATE TABLE \"{}\" (
            id BIGSERIAL PRIMARY KEY,
            deleted BOOLEAN NOT NULL DEFAULT FALSE,
            {},
            created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
        )", table_name, columns_sql);

    let index_sql = indexes.iter()
        .map(|i| format!(
            "CREATE INDEX idx_{}_{} ON \"{}\" (\"{}\")",
            table_name, i, table_name, i
        ))
        .collect();

    (create_sql, index_sql)
}

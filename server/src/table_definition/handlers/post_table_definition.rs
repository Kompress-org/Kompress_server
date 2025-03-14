// src/table_definition/handlers/post_table_definition.rs
use tonic::Status;
use sqlx::{PgPool, Transaction, Postgres};
use serde_json::json;
use time::OffsetDateTime;
use common::proto::multieko2::table_definition::{PostTableDefinitionRequest, TableDefinitionResponse};

const PREDEFINED_FIELD_TYPES: &[(&str, &str)] = &[
    ("text", "TEXT"),
    ("psc", "TEXT"),
    ("phone", "VARCHAR(15)"),
    ("address", "TEXT"),
    ("email", "VARCHAR(255)"),
    ("boolean", "BOOLEAN"),
    ("timestamp", "TIMESTAMPTZ"),
];

fn is_valid_identifier(s: &str) -> bool {
    !s.is_empty() &&
    s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') &&
    !s.starts_with('_') &&
    !s.chars().next().unwrap().is_ascii_digit()
}

fn sanitize_table_name(s: &str) -> String {
    let year = OffsetDateTime::now_utc().year();
    let cleaned = s.replace(|c: char| !c.is_ascii_alphanumeric() && c != '_', "")
        .trim()
        .to_lowercase();

    format!("{}_{}", year, cleaned)
}

fn sanitize_identifier(s: &str) -> String {
    s.replace(|c: char| !c.is_ascii_alphanumeric() && c != '_', "")
        .trim()
        .to_lowercase()
}

fn map_field_type(field_type: &str) -> Result<&str, Status> {
    PREDEFINED_FIELD_TYPES
        .iter()
        .find(|(key, _)| *key == field_type.to_lowercase().as_str())
        .map(|(_, sql_type)| *sql_type)
        .ok_or_else(|| Status::invalid_argument(format!("Invalid field type: {}", field_type)))
}

pub async fn post_table_definition(
    db_pool: &PgPool,
    request: PostTableDefinitionRequest, // Removed `mut` since it's not needed here
) -> Result<TableDefinitionResponse, Status> {
    // Validate and sanitize table name
    let table_name = sanitize_table_name(&request.table_name);
    if !is_valid_identifier(&request.table_name) {
        return Err(Status::invalid_argument("Invalid table name"));
    }

    // Start a transaction to ensure atomicity
    let mut tx = db_pool.begin().await
        .map_err(|e| Status::internal(format!("Failed to start transaction: {}", e)))?;

    // Execute all database operations within the transaction
    let result = execute_table_definition(&mut tx, request, table_name).await;

    // Commit or rollback based on the result
    match result {
        Ok(response) => {
            // Commit the transaction
            tx.commit().await
                .map_err(|e| Status::internal(format!("Failed to commit transaction: {}", e)))?;
            Ok(response)
        },
        Err(e) => {
            // Explicitly roll back the transaction (optional but good for clarity)
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

async fn execute_table_definition(
    tx: &mut Transaction<'_, Postgres>,
    mut request: PostTableDefinitionRequest,
    table_name: String,
) -> Result<TableDefinitionResponse, Status> {
    // Lookup or create profile
    let profile = sqlx::query!(
        "INSERT INTO profiles (name) VALUES ($1)
         ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
         RETURNING id",
        request.profile_name
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Profile error: {}", e)))?;

    // Process table links
    let mut links = Vec::new();
    for link in request.links.drain(..) {
        let linked_table = sqlx::query!(
            "SELECT id FROM table_definitions
             WHERE profile_id = $1 AND table_name = $2",
            profile.id,
            link.linked_table_name
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Linked table lookup failed: {}", e)))?;

        let linked_id = linked_table.ok_or_else(||
            Status::not_found(format!("Linked table {} not found", link.linked_table_name))
        )?.id;

        links.push((linked_id, link.required));
    }

    // Process columns
    let mut columns = Vec::new();
    for col_def in request.columns.drain(..) {
        let col_name = sanitize_identifier(&col_def.name);
        if !is_valid_identifier(&col_def.name) {
            return Err(Status::invalid_argument("Invalid column name"));
        }
        let sql_type = map_field_type(&col_def.field_type)?;
        columns.push(format!("\"{}\" {}", col_name, sql_type));
    }

    // Process indexes
    let mut indexes = Vec::new();
    for idx in request.indexes.drain(..) {
        let idx_name = sanitize_identifier(&idx);
        if !is_valid_identifier(&idx) {
            return Err(Status::invalid_argument(format!("Invalid index name: {}", idx)));
        }
        indexes.push(idx_name);
    }

    // Generate SQL with multiple links
    let (create_sql, index_sql) = generate_table_sql(tx, &table_name, &columns, &indexes, &links).await?;

    // Store main table definition
    let table_def = sqlx::query!(
        r#"INSERT INTO table_definitions
           (profile_id, table_name, columns, indexes)
           VALUES ($1, $2, $3, $4)
           RETURNING id"#,
        profile.id,
        &table_name,
        json!(columns),
        json!(indexes)
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| {
        if let Some(db_err) = e.as_database_error() {
            if db_err.constraint() == Some("idx_table_definitions_profile_table") {
                return Status::already_exists("Table already exists in this profile");
            }
        }
        Status::internal(format!("Database error: {}", e))
    })?;

    // Store relationships
    for (linked_id, is_required) in links {
        sqlx::query!(
            "INSERT INTO table_definition_links
             (source_table_id, linked_table_id, is_required)
             VALUES ($1, $2, $3)",
            table_def.id,
            linked_id,
            is_required
        )
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Failed to save link: {}", e)))?;
    }

    // Execute generated SQL within the transaction
    sqlx::query(&create_sql)
        .execute(&mut **tx)
        .await
        .map_err(|e| Status::internal(format!("Table creation failed: {}", e)))?;

    for sql in &index_sql {
        sqlx::query(sql)
            .execute(&mut **tx)
            .await
            .map_err(|e| Status::internal(format!("Index creation failed: {}", e)))?;
    }

    Ok(TableDefinitionResponse {
        success: true,
        sql: format!("{}\n{}", create_sql, index_sql.join("\n")),
    })
}

async fn generate_table_sql(
    tx: &mut Transaction<'_, Postgres>,
    table_name: &str,
    columns: &[String],
    indexes: &[String],
    links: &[(i64, bool)],
) -> Result<(String, Vec<String>), Status> {
    let mut system_columns = vec![
        "id BIGSERIAL PRIMARY KEY".to_string(),
        "deleted BOOLEAN NOT NULL DEFAULT FALSE".to_string(),
    ];

    // Add foreign key columns
    let mut link_info = Vec::new();
    for (linked_id, required) in links {
        let linked_table = get_table_name_by_id(tx, *linked_id).await?;

        // Extract base name after year prefix
        let base_name = linked_table.split_once('_')
            .map(|(_, rest)| rest)
            .unwrap_or(&linked_table)
            .to_string();
        let null_clause = if *required { "NOT NULL" } else { "" };
        system_columns.push(
            format!("\"{0}_id\" BIGINT {1} REFERENCES \"{2}\"(id)",
                base_name, null_clause, linked_table
            )
        );
        link_info.push((base_name, linked_table));
    }

    // Combine all columns
    let all_columns = system_columns
        .iter()
        .chain(columns.iter())
        .cloned()
        .collect::<Vec<_>>();

    // Build CREATE TABLE statement
    let create_sql = format!(
        "CREATE TABLE \"{}\" (\n    {},\n    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP\n)",
        table_name,
        all_columns.join(",\n    ")
    );

    // Generate indexes
    let mut system_indexes = Vec::new();
    for (base_name, _) in &link_info {
        system_indexes.push(format!(
            "CREATE INDEX idx_{}_{}_fk ON \"{}\" (\"{}_id\")",
            table_name, base_name, table_name, base_name
        ));
    }

    let all_indexes = system_indexes
        .into_iter()
        .chain(indexes.iter().map(|idx| {
            format!("CREATE INDEX idx_{}_{} ON \"{}\" (\"{}\")",
                table_name, idx, table_name, idx)
        }))
        .collect();

    Ok((create_sql, all_indexes))
}

async fn get_table_name_by_id(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<String, Status> {
    let record = sqlx::query!(
        "SELECT table_name FROM table_definitions WHERE id = $1",
        table_id
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| Status::internal(format!("Table lookup failed: {}", e)))?;

    Ok(record.table_name)
}

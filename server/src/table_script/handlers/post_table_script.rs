// src/table_script/handlers/post_table_script.rs
use tonic::Status;
use sqlx::{PgPool, Error as SqlxError};
use common::proto::multieko2::table_script::{PostTableScriptRequest, TableScriptResponse};
use crate::steel::handlers::evaluator::{validate_script, validate_target_column};

pub async fn post_table_script(
    db_pool: &PgPool,
    request: PostTableScriptRequest,
) -> Result<TableScriptResponse, Status> {
    // Basic validation
    let table_def = sqlx::query!(
        r#"SELECT id, table_name, columns, profile_id
         FROM table_definitions WHERE id = $1"#,
        request.table_definition_id
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Database error: {}", e)))?
    .ok_or_else(|| Status::not_found("Table definition not found"))?;

    // Call validation functions
    validate_script(&request.script)  // Changed from validate_syntax to validate_script
        .map_err(|e| Status::invalid_argument(e))?;

    validate_target_column(&table_def.table_name, &request.target_column, &table_def.columns)
        .map_err(|e| Status::invalid_argument(e))?;

    // Handle optional description
    let description = request.description;

    // Store script in database
    let script_record = sqlx::query!(
        r#"INSERT INTO table_scripts
        (table_definitions_id, target_column, script, description)
        VALUES ($1, $2, $3, $4)
        RETURNING id"#,
        request.table_definition_id,
        request.target_column,
        request.script,
        description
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

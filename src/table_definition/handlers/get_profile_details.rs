// src/table_definition/handlers/get_profile_details.rs
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, GetProfileDetailsResponse, ScriptInfo, TableDetail,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

pub async fn get_profile_details(
    db_pool: &PgPool,
    request: Request<GetProfileDetailsRequest>,
) -> Result<Response<GetProfileDetailsResponse>, Status> {
    let req = request.into_inner();

    if req.profile_name.is_empty() {
        return Err(Status::invalid_argument("profile_name is required"));
    }

    // First verify the profile exists
    let schema = sqlx::query!("SELECT id FROM schemas WHERE name = $1", req.profile_name)
        .fetch_optional(db_pool)
        .await
        .map_err(|e| Status::internal(format!("Failed to fetch profile: {}", e)))?;

    let schema_id = match schema {
        Some(s) => s.id,
        None => {
            return Ok(Response::new(GetProfileDetailsResponse {
                profile_name: req.profile_name,
                tables: vec![],
            }));
        }
    };

    // Fetch all tables for this profile with columns
    let table_records = sqlx::query!(
        r#"
        SELECT id, table_name, columns
        FROM table_definitions
        WHERE schema_id = $1
        ORDER BY table_name
        "#,
        schema_id
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Failed to fetch tables: {}", e)))?;

    // Fetch all scripts for tables in this profile
    let script_records = sqlx::query!(
        r#"
        SELECT ts.id, ts.table_definitions_id, ts.target_column, ts.target_column_type, ts.script, ts.description
        FROM table_scripts ts
        JOIN table_definitions td ON ts.table_definitions_id = td.id
        WHERE td.schema_id = $1
        ORDER BY ts.table_definitions_id, ts.target_column
        "#,
        schema_id
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Failed to fetch scripts: {}", e)))?;

    // Group scripts by table_definitions_id
    let mut scripts_by_table: std::collections::HashMap<i64, Vec<ScriptInfo>> = std::collections::HashMap::new();
    for rec in script_records {
        let script_info = ScriptInfo {
            script_id: rec.id,
            target_column: rec.target_column,
            target_column_type: rec.target_column_type,
            script: rec.script,
            description: rec.description.unwrap_or_default(),
        };
        scripts_by_table
            .entry(rec.table_definitions_id)
            .or_default()
            .push(script_info);
    }

    // Build response
    let tables = table_records
        .into_iter()
        .map(|rec| {
            let columns: Vec<ColumnDefinition> = serde_json::from_value(rec.columns).unwrap_or_default();

            let scripts = scripts_by_table.remove(&rec.id).unwrap_or_default();

            TableDetail {
                name: rec.table_name,
                id: rec.id,
                columns,
                scripts,
            }
        })
        .collect();

    Ok(Response::new(GetProfileDetailsResponse {
        profile_name: req.profile_name,
        tables,
    }))
}
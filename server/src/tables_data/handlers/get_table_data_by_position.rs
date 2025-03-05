// src/tables_data/handlers/get_table_data_by_position.rs
use tonic::Status;
use sqlx::PgPool;
use common::proto::multieko2::tables_data::{
    GetTableDataByPositionRequest, GetTableDataRequest, GetTableDataResponse
};
use super::get_table_data;

pub async fn get_table_data_by_position(
    db_pool: &PgPool,
    request: GetTableDataByPositionRequest,
) -> Result<GetTableDataResponse, Status> {
    let profile_name = request.profile_name;
    let table_name = request.table_name;

    if request.position < 1 {
        return Err(Status::invalid_argument("Position must be at least 1"));
    }

    let profile = sqlx::query!(
        "SELECT id FROM profiles WHERE name = $1",
        profile_name
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Profile lookup error: {}", e)))?;

    let profile_id = profile.ok_or_else(|| Status::not_found("Profile not found"))?.id;

    let table_exists = sqlx::query!(
        r#"SELECT EXISTS(
            SELECT 1 FROM table_definitions
            WHERE profile_id = $1 AND table_name = $2
        )"#,
        profile_id,
        table_name
    )
    .fetch_one(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Table verification error: {}", e)))?
    .exists
    .unwrap_or(false);

    if !table_exists {
        return Err(Status::not_found("Table not found"));
    }

    let id: i64 = sqlx::query_scalar(
        &format!(
            r#"SELECT id FROM "{}" 
            WHERE deleted = FALSE 
            ORDER BY id ASC 
            OFFSET $1 
            LIMIT 1"#,
            table_name
        )
    )
    .bind(request.position - 1)
    .fetch_optional(db_pool)
    .await
    .map_err(|e| Status::internal(format!("Position query failed: {}", e)))?
    .ok_or_else(|| Status::not_found("Position out of bounds"))?;

    get_table_data(
        db_pool,
        GetTableDataRequest {
            profile_name,
            table_name,
            id,
        }
    ).await
}

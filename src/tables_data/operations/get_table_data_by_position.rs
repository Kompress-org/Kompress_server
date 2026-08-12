// src/tables_data/operations/get_table_data_by_position.rs
use crate::catalog::schema_qualifier::qualify_table_name_for_data;
use common::proto::komp_ac::tables_data::{
    GetTableDataByPositionRequest, GetTableDataRequest, GetTableDataResponse,
};
use sqlx::PgPool;
use std::collections::HashSet;
use tonic::Status;

pub async fn get_table_data_by_position(
    db_pool: &PgPool,
    request: GetTableDataByPositionRequest,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_by_position_for_timezone(db_pool, request, "UTC").await
}

pub async fn get_table_data_by_position_for_timezone(
    db_pool: &PgPool,
    request: GetTableDataByPositionRequest,
    user_timezone: &str,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_by_position_for_timezone_with_link_access(db_pool, request, user_timezone, None)
        .await
}

pub async fn get_table_data_by_position_for_timezone_with_link_access(
    db_pool: &PgPool,
    request: GetTableDataByPositionRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    let profile_name = request.profile_name;
    let table_name = request.table_name;

    if request.position < 1 {
        return Err(Status::invalid_argument("Position must be at least 1"));
    }

    crate::catalog::table_resolution::require_profile(db_pool, &profile_name).await?;
    crate::catalog::table_resolution::resolve_visible_table(db_pool, &profile_name, &table_name)
        .await?;

    // Qualify table name with schema
    let qualified_table = qualify_table_name_for_data(db_pool, &profile_name, &table_name).await?;

    let id_result = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM {}
            WHERE deleted = FALSE
            ORDER BY id ASC
            OFFSET $1
            LIMIT 1"#,
        qualified_table
    )))
    .bind(request.position - 1)
    .fetch_optional(db_pool)
    .await;

    let id: i64 = match id_result {
        Ok(Some(id)) => id,
        Ok(None) => return Err(Status::not_found("Position out of bounds")),
        Err(e) => {
            // Handle "relation does not exist" error specifically
            if let Some(db_err) = e.as_database_error() {
                if db_err.code() == Some(std::borrow::Cow::Borrowed("42P01")) {
                    return Err(crate::error::internal(format!(
                        "Table '{}' is defined but does not physically exist in the database as {}",
                        table_name, qualified_table
                    )));
                }
            }
            return Err(crate::error::internal(format!("Position query failed: {}", e)));
        }
    };

    super::get_table_data::get_table_data_for_timezone_with_link_access(
        db_pool,
        GetTableDataRequest {
            profile_name,
            table_name,
            id,
        },
        user_timezone,
        readable_link_targets,
    )
    .await
}

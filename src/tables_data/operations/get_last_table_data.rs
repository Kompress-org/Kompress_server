use crate::catalog::schema_qualifier::qualified_table_name;
use common::proto::komp_ac::tables_data::{
    GetAdjacentTableDataRequest, GetAdjacentTableDataResponse, GetLastTableDataRequest,
    GetLastTableDataResponse, RowIdDirection,
};
use sqlx::PgPool;
use std::collections::HashSet;
use tonic::Status;

pub async fn get_last_table_data(
    db_pool: &PgPool,
    request: GetLastTableDataRequest,
) -> Result<GetLastTableDataResponse, Status> {
    get_last_table_data_for_timezone(db_pool, request, "UTC").await
}

pub async fn get_last_table_data_for_timezone(
    db_pool: &PgPool,
    request: GetLastTableDataRequest,
    user_timezone: &str,
) -> Result<GetLastTableDataResponse, Status> {
    get_last_table_data_for_timezone_with_link_access(db_pool, request, user_timezone, None).await
}

pub async fn get_last_table_data_for_timezone_with_link_access(
    db_pool: &PgPool,
    request: GetLastTableDataRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetLastTableDataResponse, Status> {
    let profile_name = request.profile_name;
    let table_name = request.table_name;

    crate::catalog::table_resolution::require_data_scope(db_pool, &profile_name).await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;
    let qualified_table = qualified_table_name(&resolved.schema_name, &resolved.table_name);

    let query = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {qualified_table} WHERE deleted = FALSE ORDER BY id DESC LIMIT 1",
    )))
    .fetch_optional(db_pool)
    .await;

    let last_id = match query {
        Ok(result) => result,
        Err(error) => {
            if let Some(database_error) = error.as_database_error()
                && database_error.code() == Some(std::borrow::Cow::Borrowed("42P01"))
            {
                return Err(crate::error::internal(format!(
                    "Table '{table_name}' is defined but does not physically exist in the database as {qualified_table}"
                )));
            }
            return Err(crate::error::internal(format!(
                "Last-id query failed for table {qualified_table}: {error}"
            )));
        }
    };

    let row = match last_id {
        Some(id) => Some(
            super::get_table_data::load_table_data_version_with_resolved(
                db_pool,
                profile_name,
                resolved,
                id,
                0,
                user_timezone,
                readable_link_targets,
            )
            .await?,
        ),
        None => None,
    };

    Ok(GetLastTableDataResponse {
        last_id: last_id.unwrap_or(0),
        row,
    })
}

pub async fn get_adjacent_table_data_for_timezone_with_link_access(
    db_pool: &PgPool,
    request: GetAdjacentTableDataRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetAdjacentTableDataResponse, Status> {
    let direction = RowIdDirection::try_from(request.direction)
        .map_err(|_| Status::invalid_argument("Unknown row-id navigation direction"))?;
    if request.anchor_id < 0 {
        return Err(Status::invalid_argument("Anchor id cannot be negative"));
    }

    let profile_name = request.profile_name;
    let table_name = request.table_name;
    crate::catalog::table_resolution::require_data_scope(db_pool, &profile_name).await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;
    let qualified_table = qualified_table_name(&resolved.schema_name, &resolved.table_name);
    let (comparison, order) = match direction {
        RowIdDirection::Next => (">", "ASC"),
        RowIdDirection::Previous => ("<", "DESC"),
    };
    let adjacent_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {qualified_table} \
         WHERE deleted = FALSE AND id {comparison} $1 ORDER BY id {order} LIMIT 1",
    )))
    .bind(request.anchor_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Adjacent-row query failed for table {qualified_table}: {error}"
        ))
    })?;

    let row = match adjacent_id {
        Some(id) => Some(
            super::get_table_data::load_table_data_version_with_resolved(
                db_pool,
                profile_name,
                resolved,
                id,
                0,
                user_timezone,
                readable_link_targets,
            )
            .await?,
        ),
        None => None,
    };
    Ok(GetAdjacentTableDataResponse { row })
}

pub async fn get_adjacent_table_data(
    db_pool: &PgPool,
    request: GetAdjacentTableDataRequest,
) -> Result<GetAdjacentTableDataResponse, Status> {
    get_adjacent_table_data_for_timezone_with_link_access(db_pool, request, "UTC", None).await
}

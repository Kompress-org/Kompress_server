use crate::catalog::schema_qualifier::qualified_table_name;
use common::proto::komp_ac::tables_data::{GetLastTableDataRequest, GetLastTableDataResponse};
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

    // The scalar subqueries let PostgreSQL use the id index for the last-row
    // lookup while still returning one result row for an empty table.
    let query = sqlx::query_as::<_, (i64, Option<i64>)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT
                (SELECT COUNT(*) FROM {qualified_table} WHERE deleted = FALSE),
                (SELECT id FROM {qualified_table}
                 WHERE deleted = FALSE ORDER BY id DESC LIMIT 1)"#,
    )))
    .fetch_one(db_pool)
    .await;

    let (total_count, last_id) = match query {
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
                "Last-row query failed for table {qualified_table}: {error}"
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

    Ok(GetLastTableDataResponse { total_count, row })
}

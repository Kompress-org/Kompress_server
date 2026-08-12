// src/tables_data/operations/get_table_data_count.rs
use crate::catalog::schema_qualifier::qualify_table_name_for_data;
use common::proto::komp_ac::common::CountResponse;
use common::proto::komp_ac::tables_data::GetTableDataCountRequest;
use sqlx::PgPool;
use tonic::Status;

pub async fn get_table_data_count(
    db_pool: &PgPool,
    request: GetTableDataCountRequest,
) -> Result<CountResponse, Status> {
    crate::catalog::table_resolution::require_data_scope(db_pool, &request.profile_name).await?;
    crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        &request.table_name,
    )
    .await?;

    let qualified_table =
        qualify_table_name_for_data(db_pool, &request.profile_name, &request.table_name).await?;

    let query_sql = format!(
        r#"
        SELECT COUNT(*) AS count
        FROM {}
        WHERE deleted = FALSE
        "#,
        qualified_table
    );

    let count_result = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query_sql))
        .fetch_one(db_pool)
        .await;

    match count_result {
        Ok(count_val) => Ok(CountResponse { count: count_val }),
        Err(e) => {
            if let Some(db_err) = e.as_database_error() {
                if db_err.code() == Some(std::borrow::Cow::Borrowed("42P01")) {
                    return Err(crate::error::internal(format!(
                        "Table '{}' is defined but does not physically exist in the database as {}.",
                        request.table_name, qualified_table
                    )));
                }
            }
            Err(crate::error::internal(format!(
                "Count query failed for table {}: {}",
                qualified_table, e
            )))
        }
    }
}

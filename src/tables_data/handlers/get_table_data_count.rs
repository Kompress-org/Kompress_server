// src/tables_data/handlers/get_table_data_count.rs
use crate::shared::schema_qualifier::qualify_table_name_for_data;
use common::proto::komp_ac::common::CountResponse;
use common::proto::komp_ac::tables_data::GetTableDataCountRequest;
use sqlx::PgPool;
use tonic::Status;

pub async fn get_table_data_count(
    db_pool: &PgPool,
    request: GetTableDataCountRequest,
) -> Result<CountResponse, Status> {
    let schema = sqlx::query!(
        "SELECT id FROM schemas WHERE name = $1",
        request.profile_name
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| {
        crate::shared::error::internal(format!(
            "Profile lookup error for '{}': {}",
            request.profile_name, e
        ))
    })?;

    let schema_id = match schema {
        Some(p) => p.id,
        None => {
            return Err(Status::not_found(format!(
                "Profile '{}' not found",
                request.profile_name
            )));
        }
    };

    let table_defined_for_profile = sqlx::query_scalar!(
        r#"SELECT EXISTS(
            SELECT 1 FROM table_definitions
            WHERE schema_id = $1 AND table_name = $2
        ) AS "exists!" "#,
        schema_id,
        request.table_name
    )
    .fetch_one(db_pool)
    .await
    .map_err(|e| {
        crate::shared::error::internal(format!(
            "Table definition verification error for '{}.{}': {}",
            request.profile_name, request.table_name, e
        ))
    })?;

    if !table_defined_for_profile {
        return Err(Status::not_found(format!(
            "Table '{}' is not defined for profile '{}'",
            request.table_name, request.profile_name
        )));
    }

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
                    return Err(crate::shared::error::internal(format!(
                        "Table '{}' is defined but does not physically exist in the database as {}.",
                        request.table_name, qualified_table
                    )));
                }
            }
            Err(crate::shared::error::internal(format!(
                "Count query failed for table {}: {}",
                qualified_table, e
            )))
        }
    }
}

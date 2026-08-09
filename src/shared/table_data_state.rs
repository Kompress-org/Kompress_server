use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

pub async fn table_has_rows(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
) -> Result<bool, Status> {
    let query = table_has_rows_sql(profile_name, table_name);
    sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(query))
        .fetch_one(db_pool)
        .await
        .map_err(|e| crate::shared::error::internal(format!("Failed to check table data state: {}", e)))
}

pub async fn table_has_rows_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
) -> Result<bool, Status> {
    let query = table_has_rows_sql(profile_name, table_name);
    sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(query))
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| crate::shared::error::internal(format!("Failed to check table data state: {}", e)))
}

pub async fn table_column_has_data_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    physical_column_name: &str,
) -> Result<bool, Status> {
    let query = format!(
        r#"SELECT EXISTS (SELECT 1 FROM "{}"."{}" WHERE "{}" IS NOT NULL LIMIT 1)"#,
        profile_name, table_name, physical_column_name
    );

    sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(query))
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| crate::shared::error::internal(format!("Failed to check column data state: {}", e)))
}

pub fn reject_if_table_has_rows(
    has_rows: bool,
    operation: &str,
    profile_name: &str,
    table_name: &str,
) -> Result<(), Status> {
    if has_rows {
        return Err(Status::failed_precondition(format!(
            "{} is not allowed for {}.{} after data has been posted",
            operation, profile_name, table_name
        )));
    }

    Ok(())
}

fn table_has_rows_sql(profile_name: &str, table_name: &str) -> String {
    format!(
        r#"SELECT EXISTS (SELECT 1 FROM "{}"."{}" LIMIT 1)"#,
        profile_name, table_name
    )
}

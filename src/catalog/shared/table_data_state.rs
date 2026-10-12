use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

pub async fn table_has_rows(
    db_pool: &PgPool,
    profile_name: &str,
    table_name: &str,
) -> Result<bool, Status> {
    let source =
        super::schema_qualifier::qualify_table_name_for_data(db_pool, profile_name, table_name)
            .await?;
    let query = format!("SELECT EXISTS (SELECT 1 FROM {source} catalog_rows)");
    sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(query))
        .fetch_one(db_pool)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to check table data state: {}", e)))
}

pub async fn table_has_rows_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
) -> Result<bool, Status> {
    let source =
        super::schema_qualifier::qualify_table_name_for_data(&mut **tx, profile_name, table_name)
            .await?;
    let query = format!("SELECT EXISTS (SELECT 1 FROM {source} catalog_rows)");
    sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(query))
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to check table data state: {}", e)))
}

pub async fn table_column_has_data_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    physical_column_name: &str,
) -> Result<bool, Status> {
    let source =
        super::schema_qualifier::qualify_table_name_for_data(&mut **tx, profile_name, table_name)
            .await?;
    let query = format!(
        "SELECT EXISTS (SELECT 1 FROM {source} catalog_rows WHERE {} IS NOT NULL LIMIT 1)",
        super::table_source::quote(physical_column_name),
    );

    sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(query))
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to check column data state: {}", e)))
}

pub fn reject_if_table_has_rows(
    has_rows: bool,
    operation: &str,
    profile_name: &str,
    table_name: &str,
) -> Result<(), Status> {
    if has_rows {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-6e4f2b1016d4",
            &[
                ("v0", format!("{}", operation)),
                ("v1", format!("{}", profile_name)),
                ("v2", format!("{}", table_name)),
            ],
        ));
    }

    Ok(())
}

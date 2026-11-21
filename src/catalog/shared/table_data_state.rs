use super::table_source::TableSource;
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::HashMap;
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

/// [`table_has_rows`] for many already-resolved sources in one query, keyed by
/// table definition id.
pub async fn sources_have_rows(
    db_pool: &PgPool,
    sources: &[(i64, TableSource)],
) -> Result<HashMap<i64, bool>, Status> {
    if sources.is_empty() {
        return Ok(HashMap::new());
    }
    let query = sources
        .iter()
        .map(|(table_definition_id, source)| {
            format!(
                "SELECT {table_definition_id}::BIGINT, EXISTS (SELECT 1 FROM {} catalog_rows)",
                source.read_sql()
            )
        })
        .collect::<Vec<_>>()
        .join("\nUNION ALL\n");
    let rows = sqlx::query_as::<_, (i64, bool)>(sqlx::AssertSqlSafe(query))
        .fetch_all(db_pool)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to check table data state: {}", e)))?;
    Ok(rows.into_iter().collect())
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

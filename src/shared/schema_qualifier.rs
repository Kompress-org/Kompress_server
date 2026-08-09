// src/shared/schema_qualifier.rs
use sqlx::{Executor, Postgres};
use tonic::Status;

// TODO in the future, remove database query on every request and implement caching for scalable
// solution with many data and requests

/// Qualifies a table name by checking for its existence in the table_definitions table.
///
/// Rules:
/// - If a table is found in `table_definitions`, it is qualified with the 'gen' schema.
/// - Otherwise, it is assumed to be a system table in the 'public' schema.
pub async fn qualify_table_name<'e, E>(
    executor: E,
    profile_name: &str,
    table_name: &str,
) -> Result<String, Status>
where
    E: Executor<'e, Database = Postgres>,
{
    // Check if a definition exists for this table in the given profile.
    let definition_exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
             SELECT 1 FROM table_definitions td
             JOIN schemas s ON td.schema_id = s.id
             WHERE s.name = $1 AND td.table_name = $2
           )"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_one(executor)
    .await
    .map_err(|e| crate::shared::error::internal(format!("Schema lookup failed: {}", e)))?;

    if definition_exists {
        Ok(format!(
            "{}.{}",
            quote_identifier(profile_name),
            quote_identifier(table_name)
        ))
    } else {
        Ok(quote_identifier(table_name))
    }
}

/// Qualifies table names for data operations
pub async fn qualify_table_name_for_data<'e, E>(
    executor: E,
    profile_name: &str,
    table_name: &str,
) -> Result<String, Status>
where
    E: Executor<'e, Database = Postgres>,
{
    qualify_table_name(executor, profile_name, table_name).await
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

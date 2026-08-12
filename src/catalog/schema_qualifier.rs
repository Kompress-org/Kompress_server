// src/catalog/schema_qualifier.rs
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
    let schema_name = sqlx::query_scalar::<_, String>(
        r#"SELECT schema_meta.name
           FROM table_definitions definition
           JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
           WHERE definition.table_name = $2
             AND definition.deleted = FALSE
             AND (schema_meta.name = $1 OR definition.is_global = TRUE)
           ORDER BY definition.is_global ASC
           LIMIT 1"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_optional(executor)
    .await
    .map_err(|e| crate::error::internal(format!("Schema lookup failed: {}", e)))?;

    Ok(match schema_name {
        Some(schema_name) => format!(
            "{}.{}",
            quote_identifier(&schema_name),
            quote_identifier(table_name)
        ),
        None => quote_identifier(table_name),
    })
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

pub(crate) fn qualified_table_name(schema_name: &str, table_name: &str) -> String {
    format!(
        "{}.{}",
        quote_identifier(schema_name),
        quote_identifier(table_name)
    )
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

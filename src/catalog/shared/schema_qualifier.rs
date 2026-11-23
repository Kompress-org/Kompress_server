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
    let resolved = crate::catalog::repo::tables::find_visible(executor, profile_name, table_name)
        .await
        .map_err(|e| crate::error::internal(format!("Schema lookup failed: {}", e)))?;

    Ok(match resolved {
        Some(table) => format!(
            "{}.{}",
            quote_identifier(&table.schema_name),
            quote_identifier(&table.table_name)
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
    Ok(super::link_paths::load_named(executor, profile_name, table_name).await?.read_sql())
}

pub(crate) fn qualified_table_name(schema_name: &str, table_name: &str) -> String {
    format!(
        "{}.{}",
        quote_identifier(schema_name),
        quote_identifier(table_name)
    )
}

/// A PostgreSQL identifier in double quotes, with embedded quotes doubled.
/// It quotes one name; use [`qualified_table_name`] for a schema and table.
pub(crate) fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

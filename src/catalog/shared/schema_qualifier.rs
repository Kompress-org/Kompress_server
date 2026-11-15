// src/catalog/schema_qualifier.rs
use sqlx::{Executor, Postgres, Row};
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
    let resolved = sqlx::query_as::<_, (String, String)>(
        r#"SELECT schema_meta.name, definition.table_name
           FROM table_definitions definition
           JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
           WHERE definition.canonical_table_name = $2
             AND definition.deleted = FALSE
             AND (schema_meta.name = $1 OR definition.is_global = TRUE)
           ORDER BY definition.is_global ASC
           LIMIT 1"#,
    )
    .bind(profile_name)
    .bind(common::alias::canonical_table_name(table_name))
    .fetch_optional(executor)
    .await
    .map_err(|e| crate::error::internal(format!("Schema lookup failed: {}", e)))?;

    Ok(match resolved {
        Some((schema_name, stored_table_name)) => format!(
            "{}.{}",
            quote_identifier(&schema_name),
            quote_identifier(&stored_table_name)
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
    let row = sqlx::query(
        "SELECT definition.schema_id, owner.name AS schema_name, definition.table_name, binding.storage, definition.id,
                EXISTS (SELECT 1 FROM table_definition_link_projections p JOIN table_definition_columns c ON c.id = p.output_column_id WHERE c.table_definition_id = definition.id AND p.kind = 1) AS lookup
         FROM table_definitions definition
         JOIN schemas owner ON owner.id = definition.schema_id
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.canonical_table_name = $2 AND definition.deleted = FALSE
           AND (owner.name = $1 OR definition.is_global = TRUE)
         ORDER BY definition.is_global ASC LIMIT 1",
    ).bind(profile_name).bind(common::alias::canonical_table_name(table_name))
        .fetch_optional(executor).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    let mut source = super::table_source::from_metadata(
        row.try_get("schema_id").map_err(crate::error::internal)?,
        row.try_get("schema_name").map_err(crate::error::internal)?,
        row.try_get("table_name").map_err(crate::error::internal)?,
        row.try_get("storage").map_err(crate::error::internal)?,
    )?;
    source.lookup = row.try_get::<bool, _>("lookup").map_err(crate::error::internal)?
        .then(|| crate::table_definition::operations::link_lookup::view_name(row.get("id")));
    Ok(source.read_sql())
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

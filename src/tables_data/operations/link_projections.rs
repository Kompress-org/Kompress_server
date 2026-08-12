use prost_types::Value as ProtoValue;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

#[derive(Debug)]
pub(crate) struct ProjectionWrite {
    pub(crate) output_physical_name: String,
    pub(crate) target_schema: String,
    pub(crate) target_table: String,
    pub(crate) source_physical_name: String,
    pub(crate) row_id: Option<i64>,
}

pub(crate) struct ProjectionWriteGroup {
    pub(crate) target_schema: String,
    pub(crate) target_table: String,
    pub(crate) row_id: Option<i64>,
    pub(crate) writes: Vec<ProjectionWrite>,
}

pub(crate) fn group_writes(writes: Vec<ProjectionWrite>) -> Vec<ProjectionWriteGroup> {
    let mut groups: Vec<ProjectionWriteGroup> = Vec::new();
    for write in writes {
        if let Some(group) = groups.iter_mut().find(|group| {
            group.target_schema == write.target_schema
                && group.target_table == write.target_table
                && group.row_id == write.row_id
        }) {
            group.writes.push(write);
        } else {
            groups.push(ProjectionWriteGroup {
                target_schema: write.target_schema.clone(),
                target_table: write.target_table.clone(),
                row_id: write.row_id,
                writes: vec![write],
            });
        }
    }
    groups
}

pub(crate) async fn output_names<'e, E>(executor: E, table_definition_id: i64) -> Result<HashSet<String>, Status>
where
    E: sqlx::PgExecutor<'e>,
{
    sqlx::query_scalar::<_, String>(
        r#"SELECT output.display_name
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           WHERE output.table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(executor)
    .await
    .map(|names| names.into_iter().collect())
    .map_err(|error| crate::error::internal(format!("Failed to load projection columns: {error}")))
}

pub(crate) async fn writes_for_input(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &HashMap<String, ProtoValue>,
    current_values: Option<&HashMap<String, String>>,
) -> Result<Vec<ProjectionWrite>, Status> {
    let rows = sqlx::query(
        r#"SELECT output.physical_name AS output_physical,
                  link_column.display_name AS link_name,
                  target.table_name AS target_table,
                  target_schema.name AS target_schema,
                  source_column.physical_name AS source_physical
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definition_links link ON link.column_id = projection.link_column_id
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
           WHERE output.table_definition_id = $1
           ORDER BY output.ordinal"#,
    )
    .bind(table_definition_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load projection writes: {error}")))?;
    let mut writes = Vec::new();
    for row in rows {
        let link_name: String = row.try_get("link_name").map_err(row_error)?;
        let Some(value) = data.get(&link_name) else { continue };
        let row_id = super::row_versioning::proto_i64(value, &link_name)?;
        if row_id.is_some_and(|id| {
            current_values
                .and_then(|values| values.get(&link_name))
                .and_then(|value| value.parse::<i64>().ok())
                == Some(id)
        }) {
            continue;
        }
        writes.push(ProjectionWrite {
            output_physical_name: row.try_get("output_physical").map_err(row_error)?,
            target_schema: row.try_get("target_schema").map_err(row_error)?,
            target_table: row.try_get("target_table").map_err(row_error)?,
            source_physical_name: row.try_get("source_physical").map_err(row_error)?,
            row_id,
        });
    }
    Ok(writes)
}

pub(crate) fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid projection metadata: {error}"))
}

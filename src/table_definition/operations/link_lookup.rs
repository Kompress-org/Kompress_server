use crate::catalog::shared::schema_qualifier::{qualified_table_name, quote_identifier as quote};
use sqlx::{Postgres, Row, Transaction};
use std::collections::BTreeSet;
use tonic::Status;

pub(crate) fn view_name(table_id: i64) -> String {
    format!("__linked_values_{table_id}")
}

pub(crate) async fn virtual_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<std::collections::HashSet<String>, Status> {
    let rows = sqlx::query_as::<_, (String, Option<String>)>(
        "SELECT output.physical_name, link.version_column_name
         FROM table_definition_link_projections p
         JOIN table_definition_columns output ON output.id = p.output_column_id
         LEFT JOIN table_definition_links link ON link.column_id = output.id
         WHERE output.table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(rows
        .into_iter()
        .flat_map(|(output, version)| std::iter::once(output).chain(version))
        .collect())
}

async fn dependencies(tx: &mut Transaction<'_, Postgres>) -> Result<Vec<(i64, i64)>, Status> {
    sqlx::query_as(
        "SELECT DISTINCT output.table_definition_id, source.table_definition_id
         FROM table_definition_link_projections p
         JOIN table_definition_columns output ON output.id = p.output_column_id
         JOIN table_definition_columns source ON source.id = p.source_column_id
         JOIN table_definitions owner ON owner.id = output.table_definition_id
         WHERE owner.deleted = FALSE",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)
}

fn dependents(edges: &[(i64, i64)], table_id: i64) -> BTreeSet<i64> {
    let mut tables = BTreeSet::from([table_id]);
    loop {
        let before = tables.len();
        for &(owner, source) in edges {
            if tables.contains(&source) {
                tables.insert(owner);
            }
        }
        if tables.len() == before {
            return tables;
        }
    }
}

// Include prerequisites so imports can finish tables in any order.
fn dependency_order(edges: &[(i64, i64)], mut tables: BTreeSet<i64>) -> Result<Vec<i64>, Status> {
    loop {
        let before = tables.len();
        for &(owner, source) in edges {
            if tables.contains(&owner) {
                tables.insert(source);
            }
        }
        if tables.len() == before {
            break;
        }
    }
    let mut ordered = Vec::new();
    while !tables.is_empty() {
        let ready = tables.iter().copied().find(|owner| {
            !edges.iter().any(|(dependent, source)| dependent == owner && tables.contains(source))
        }).ok_or_else(|| Status::invalid_argument("Linked value dependency cycle"))?;
        tables.remove(&ready);
        ordered.push(ready);
    }
    Ok(ordered)
}

pub(crate) async fn drop_view(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let edges = dependencies(tx).await?;
    let affected = dependents(&edges, table_id);
    for id in dependency_order(&edges, affected.clone())?.into_iter().rev() {
        if affected.contains(&id) {
            drop_one(tx, id).await?;
        }
    }
    Ok(())
}

async fn drop_one(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP FUNCTION IF EXISTS {}(JSONB)",
        qualified_table_name(&source.schema, &view_name(table_id)),
    )))
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP VIEW IF EXISTS {}",
        qualified_table_name(&source.schema, &view_name(table_id)),
    )))
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

pub(crate) async fn finish(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let edges = dependencies(tx).await?;
    let affected = dependents(&edges, table_id);
    let ordered = dependency_order(&edges, affected.clone())?;
    for &id in ordered.iter().rev() {
        if affected.contains(&id) {
            drop_one(tx, id).await?;
        }
    }
    for id in ordered {
        if !affected.contains(&id) {
            let source = crate::catalog::shared::table_source::load(&mut **tx, id).await?;
            if source.lookup.is_none() {
                continue;
            }
            let exists = sqlx::query_scalar::<_, bool>("SELECT to_regclass($1) IS NOT NULL")
                .bind(qualified_table_name(&source.schema, &view_name(id)))
                .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if exists {
                continue;
            }
        }
        finish_one(tx, id).await?;
    }
    Ok(())
}

async fn finish_one(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let rows = sqlx::query(
        "SELECT output.physical_name AS output, output.field_type, link_column.physical_name AS link,
                link.version_column_name, source_column.physical_name AS source,
                source_column.table_definition_id AS target_id,
                source_link.version_column_name AS source_version,
                output_link.version_column_name AS output_version
         FROM table_definition_link_projections projection
         JOIN table_definition_columns output ON output.id = projection.output_column_id
         JOIN table_definition_links link ON link.column_id = projection.link_column_id
         JOIN table_definition_columns link_column ON link_column.id = link.column_id
         JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
         LEFT JOIN table_definition_links source_link ON source_link.column_id = source_column.id
         LEFT JOIN table_definition_links output_link ON output_link.column_id = output.id
         WHERE output.table_definition_id = $1
         ORDER BY output.ordinal",
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if rows.is_empty() {
        return Ok(());
    }
    let owner = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    let physical = owner.physical_relation();
    let mut pending = Vec::new();
    for row in rows {
        let output: String = row.try_get("output").map_err(crate::error::internal)?;
        let output_version: Option<String> = row
            .try_get("output_version")
            .map_err(crate::error::internal)?;
        pending.push((output, output_version, row));
    }
    let mut select = format!("SELECT * FROM {physical}");
    let mut snapshot_select = format!("SELECT * FROM jsonb_populate_record(NULL::{physical}, $1)");
    while !pending.is_empty() {
        let ready = pending
            .iter()
            .position(|(_, _, row)| {
                let link: String = row.get("link");
                !pending.iter().any(|(output, _, _)| output == &link)
            })
            .ok_or_else(|| Status::invalid_argument("Linked value dependency cycle"))?;
        let (output, output_version, row) = pending.remove(ready);
        let target_id: i64 = row.try_get("target_id").map_err(crate::error::internal)?;
        let target = crate::catalog::shared::table_source::load(&mut **tx, target_id).await?;
        let link: String = row.try_get("link").map_err(crate::error::internal)?;
        let version: String = row
            .try_get("version_column_name")
            .map_err(crate::error::internal)?;
        let source: String = row.try_get("source").map_err(crate::error::internal)?;
        let field_type = crate::table_definition::models::read_field_type(&row, "field_type")
            .map_err(crate::error::internal)?;
        let sql_type = crate::table_definition::models::field_type_sql(&field_type)
            .ok_or_else(|| crate::error::internal("Linked value has no scalar SQL type"))?;
        let lookup = |column: &str, sql_type: &str| {
            if target.history() != crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions {
                return format!(
                    "(SELECT current_row.{column}::{sql_type} FROM {target} current_row WHERE current_row.id = owner.{link} AND owner.{version} = 1)",
                    column = quote(column), target = target.read_sql(),
                    link = quote(&link), version = quote(&version),
                );
            }
            format!(
                "(SELECT CASE WHEN owner.{version} = current_row.version THEN current_row.{column}::{sql_type} ELSE archived_row.{column}::{sql_type} END \
             FROM {target} current_row \
             LEFT JOIN table_row_archives archive ON archive.table_definition_id = {target_id} \
               AND archive.source_row_id = current_row.id AND archive.version_number = owner.{version} \
             LEFT JOIN LATERAL {snapshot} archived_row ON archive.id IS NOT NULL \
             WHERE current_row.id = owner.{link})",
                version = quote(&version),
                column = quote(column),
                target = target.read_sql(),
                snapshot = target.snapshot_sql("archive.snapshot"),
                link = quote(&link),
            )
        };
        let mut columns = format!("{} AS {}", lookup(&source, &sql_type), quote(&output));
        if let Some(output_version) = output_version {
            let source_version: String = row
                .try_get("source_version")
                .map_err(crate::error::internal)?;
            columns.push_str(&format!(
                ", {} AS {}",
                lookup(&source_version, "BIGINT"),
                quote(&output_version)
            ));
        }
        select = format!("SELECT owner.*, {columns} FROM ({select}) owner");
        snapshot_select = format!("SELECT owner.*, {columns} FROM ({snapshot_select}) owner");
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE VIEW {} AS {select}",
        qualified_table_name(&owner.schema, &view_name(table_id)),
    )))
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let view = qualified_table_name(&owner.schema, &view_name(table_id));
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {view}(JSONB) RETURNS SETOF {view} LANGUAGE SQL STABLE AS '{}'",
        snapshot_select.replace('\'', "''"),
    )))
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

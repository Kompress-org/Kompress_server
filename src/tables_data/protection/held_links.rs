//! A held row keeps the values it read through its links. While its record is unlocked,
//! single links are let go or held anew, and the others keep what they hold.
use super::*;
use crate::tables_data::row_locks::lookup::{Link, Read, links, read_rows};
use common::proto::kompress::table_definition::LinkMode;
use serde_json::Value;
use std::collections::BTreeMap;

/// Whether a lock that covers this row is in force, on the row or on what owns it.
pub(in crate::tables_data) async fn covering_lock(
    db: &mut PgConnection,
    schema: i64,
    table: i64,
    row: i64,
) -> Result<Option<bool>, Status> {
    let mut found = None;
    for (table, row) in ancestors(db, (table, row)).await? {
        for lock in row_locks::stored_row_locks(db, schema, table, row).await? {
            if lock.covers_lines() {
                found = Some(found == Some(true) || lock.unlock_id.is_none());
            }
        }
    }
    Ok(found)
}

/// What a line takes from its own order is a relation inside the record. While the record is
/// unlocked, its rows read each other live. The order still holds what it reads elsewhere.
pub(super) async fn let_go(
    db: &mut PgConnection,
    source: &TableSource,
    table: i64,
    rows: &[i64],
    record: &BTreeMap<i64, Vec<i64>>,
) -> Result<(), Status> {
    for link in links(db, table).await? {
        let Some(targets) = record.get(&link.target) else {
            continue;
        };
        let inside: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT live.id FROM {} live WHERE live.id = ANY($1) AND live.{} = ANY($2)",
            source.read_sql(),
            quote(&link.column),
        )))
        .bind(rows)
        .bind(targets)
        .fetch_all(&mut *db)
        .await
        .map_err(internal)?;
        drop_links(db, source, table, &inside, &[link.column]).await?;
    }
    Ok(())
}

/// A lock is back or new. Held rows hold the links again that were let go.
pub(in crate::tables_data) async fn hold_again(
    db: &mut PgConnection,
    source: &TableSource,
    table: i64,
    rows: &[i64],
    links: &[Link],
) -> Result<(), Status> {
    if links.is_empty() {
        return Ok(());
    }
    let text = |value: &str| value.replace('\'', "''");
    let columns = links
        .iter()
        .map(|link| {
            format!(
                "CASE WHEN live.{} IS NOT NULL AND NOT COALESCE(held.lookup_values -> '$link_positions' ? '{}', FALSE) THEN '{}' END",
                quote(&link.column), text(&link.version), text(&link.column),
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let found: Vec<(i64, Vec<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT live.id, array_remove(ARRAY[{columns}]::text[], NULL) FROM {} live
         JOIN table_row_lookup_suspensions held
           ON held.schema_id = $1 AND held.table_definition_id = $2 AND held.row_id = live.id
         WHERE live.id = ANY($3) ORDER BY live.id",
        source.read_sql(),
    )))
    .bind(source.schema_id)
    .bind(table)
    .bind(rows)
    .fetch_all(&mut *db)
    .await
    .map_err(internal)?;
    for (row, columns) in found {
        hold_links(db, source, table, row, &columns).await?;
    }
    Ok(())
}

/// A held row that points to another record now keeps the values of that one.
pub(in crate::tables_data) async fn recapture(
    db: &mut PgConnection,
    source: &TableSource,
    table: i64,
    row: i64,
    changed: &[String],
) -> Result<(), Status> {
    let held: Option<Option<Value>> = sqlx::query_scalar(
        "SELECT lookup_values -> '$link_positions' FROM table_row_lookup_suspensions
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3 FOR UPDATE",
    )
    .bind(source.schema_id)
    .bind(table)
    .bind(row)
    .fetch_optional(&mut *db)
    .await
    .map_err(internal)?;
    let Some(held) = held else { return Ok(()) };
    let mut moved = Vec::new();
    let mut outside = Vec::new();
    for link in links(db, table).await? {
        if !changed.contains(&link.column) {
            continue;
        }
        let target: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT live.{} FROM {} live WHERE live.id = $1",
            quote(&link.column),
            source.read_sql(),
        )))
        .bind(row)
        .fetch_one(&mut *db)
        .await
        .map_err(internal)?;
        if held
            .as_ref()
            .and_then(|pins| pins[&link.version]["id"].as_i64())
            == target
        {
            continue;
        }
        if let Some(id) = target
            && !same_record(db, (table, row), (link.target, id)).await?
        {
            outside.push(link.column.clone());
        }
        moved.push(link.column);
    }
    drop_links(db, source, table, &[row], &moved).await?;
    hold_links(db, source, table, row, &outside).await
}

/// The values read through these links, and the links among them.
async fn branch(
    db: &mut PgConnection,
    table: i64,
    columns: &[String],
) -> Result<(Vec<String>, Vec<Link>), Status> {
    let outputs: Vec<(String, Option<String>)> = sqlx::query_as(
        "WITH RECURSIVE affected AS (
             SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = ANY($2)
             UNION
             SELECT p.output_column_id FROM table_definition_link_projections p JOIN affected a ON p.link_column_id = a.id
         )
         SELECT c.physical_name, l.version_column_name FROM affected a
         JOIN table_definition_columns c ON c.id = a.id
         JOIN table_definition_link_projections p ON p.output_column_id = a.id AND p.mode = $3
         LEFT JOIN table_definition_links l ON l.column_id = a.id",
    )
    .bind(table)
    .bind(columns)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(&mut *db)
    .await
    .map_err(internal)?;
    let fields = outputs
        .into_iter()
        .flat_map(|(name, version)| std::iter::once(name).chain(version))
        .collect::<Vec<_>>();
    let mut links = links(db, table).await?;
    links.retain(|link| columns.contains(&link.column) || fields.contains(&link.column));
    Ok((fields, links))
}

async fn drop_links(
    db: &mut PgConnection,
    source: &TableSource,
    table: i64,
    rows: &[i64],
    columns: &[String],
) -> Result<(), Status> {
    if rows.is_empty() || columns.is_empty() {
        return Ok(());
    }
    let (fields, links) = branch(db, table, columns).await?;
    let versions = links
        .into_iter()
        .map(|link| link.version)
        .collect::<Vec<_>>();
    sqlx::query(
        "UPDATE table_row_lookup_suspensions SET lookup_values = (lookup_values - $4::text[]) || jsonb_build_object(
             '$labels', (lookup_values -> '$labels') - $5::text[],
             '$link_positions', COALESCE(lookup_values -> '$link_positions', '{}'::jsonb) - $5::text[])
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = ANY($3)",
    )
    .bind(source.schema_id)
    .bind(table)
    .bind(rows)
    .bind(fields)
    .bind(versions)
    .execute(db)
    .await
    .map_err(internal)?;
    Ok(())
}

/// Other links of the row keep what they hold.
async fn hold_links(
    db: &mut PgConnection,
    source: &TableSource,
    table: i64,
    row: i64,
    columns: &[String],
) -> Result<(), Status> {
    if columns.is_empty() {
        return Ok(());
    }
    let (fields, links) = branch(db, table, columns).await?;
    let mut values = read_rows(db, table, source, &[row], &fields, &links, Read::Again).await?;
    let fresh = values
        .remove(&row)
        .ok_or_else(|| internal("Missing LOOKUP row"))?;
    sqlx::query(
        "UPDATE table_row_lookup_suspensions SET lookup_values = lookup_values
             || ($4::jsonb - '$labels' - '$link_positions') || jsonb_build_object(
             '$labels', (lookup_values -> '$labels') || ($4 -> '$labels'),
             '$link_positions', COALESCE(lookup_values -> '$link_positions', '{}'::jsonb)
                 || COALESCE($4 -> '$link_positions', '{}'::jsonb))
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3",
    )
    .bind(source.schema_id)
    .bind(table)
    .bind(row)
    .bind(fresh)
    .execute(db)
    .await
    .map_err(internal)?;
    Ok(())
}

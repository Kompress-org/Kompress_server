//! Suspended LOOKUPs belong to the referencing record. The original link
//! baselines remain available to COPIED projections on the very same link.
use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::table_definition::LinkMode;
use serde_json::{Value, json};
use sqlx::{PgConnection, Row};
use tonic::{Code, Status};

use crate::catalog::shared::{link_paths, table_source::{self, TableSource, quote}};
use crate::column_types::temporal::InstantText;
use crate::error::internal;

/// Lock all live children of these owners in a stable order. Both suspension
/// and release walk this same set of explicit ownership edges.
pub(crate) async fn lock_owned_children(
    tx: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    row_ids: &[i64],
) -> Result<Vec<(i64, Vec<i64>)>, Status> {
    children(tx, schema_id, table_id, row_ids, false, " FOR UPDATE").await
}

/// No whole lock is stored on the row, not even one that is switched off for a while.
pub(super) fn unlocked_sql(table: i64, id: &str) -> String {
    format!("NOT EXISTS (SELECT 1 FROM table_row_locks l WHERE l.table_definition_id = {table} AND l.row_id = {id} AND l.lock_level <> 'columns')")
}

pub(in crate::tables_data) async fn children(
    tx: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    row_ids: &[i64],
    open_only: bool,
    lock: &str,
) -> Result<Vec<(i64, Vec<i64>)>, Status> {
    let mut groups = Vec::new();
    for (child_id, _, column) in super::owned_child_links(tx, table_id, schema_id).await? {
        let child = table_source::load(&mut *tx, child_id).await?;
        let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} child WHERE {} = ANY($1) AND NOT deleted AND {}
               AND (NOT $2 OR (retired_at IS NULL AND {})) ORDER BY id{lock}",
            child.physical_relation(), quote(&column), child.scope_predicate(), unlocked_sql(child_id, "child.id"),
        )))
        .bind(row_ids)
        .bind(open_only)
        .fetch_all(&mut *tx)
        .await
        .map_err(internal)?;
        if !ids.is_empty() {
            groups.push((child_id, ids));
        }
    }
    Ok(groups)
}

async fn outputs(
    tx: &mut PgConnection,
    table_id: i64,
) -> Result<Vec<(String, Option<String>)>, Status> {
    sqlx::query_as(
        "SELECT output.physical_name, link.version_column_name
         FROM table_definition_link_projections projection
         JOIN table_definition_columns output ON output.id = projection.output_column_id
         LEFT JOIN table_definition_links link ON link.column_id = output.id
         WHERE output.table_definition_id = $1 AND projection.mode = $2 ORDER BY output.id",
    )
    .bind(table_id)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(tx)
    .await
    .map_err(internal)
}

/// A changed link cannot retain another target's values. Comparing the final
/// stored columns also covers link changes made by scripts and full-row saves.
pub(super) async fn guard_retarget(
    tx: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    row_id: i64,
    changed: &[String],
) -> Result<(), Status> {
    if let Some((_, column)) = locked_links(tx, schema_id, table_id, row_id).await?.into_iter()
        .find(|(name, _)| changed.contains(name))
    {
        return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-lookup-retarget", &[("column", column)]));
    }
    Ok(())
}

pub(super) async fn suspended_links(
    tx: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    row_id: i64,
) -> Result<Vec<String>, Status> {
    Ok(locked_links(tx, schema_id, table_id, row_id).await?.into_iter().map(|(name, _)| name).collect())
}

// A snapshot supplies values. Only a lock in force prevents a new selection.
async fn locked_links(
    tx: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    row_id: i64,
) -> Result<Vec<(String, String)>, Status> {
    let columns = sqlx::query_as(
        "SELECT col.physical_name, col.display_name FROM table_row_lookup_suspensions held
         JOIN table_definition_links link ON link.source_table_id = held.table_definition_id
         JOIN table_definition_columns col ON col.id = link.column_id
         WHERE held.schema_id = $1 AND held.table_definition_id = $2 AND held.row_id = $3 AND link.mode = $4
         ORDER BY col.id",
    )
    .bind(schema_id).bind(table_id).bind(row_id).bind(LinkMode::Lookup as i16)
    .fetch_all(&mut *tx).await.map_err(internal)?;
    if !columns.is_empty() {
        for (table, row) in super::protection::ancestors(tx, (table_id, row_id)).await? {
            let locks = super::list_row_locks(tx, schema_id, table, row).await?;
            if locks.iter().any(|lock| lock.lock_level != super::RowLockLevel::Columns
                || lock.owner_module == crate::modules::sales::ID)
            {
                return Ok(columns);
            }
        }
    }
    Ok(Vec::new())
}

/// Labels are keyed by the link's physical version column in storage, and
/// by the physical link column itself for callers preparing a preview.
struct Link {
    column: String,
    version: String,
    target: i64,
}

async fn links(tx: &mut PgConnection, table_id: i64) -> Result<Vec<Link>, Status> {
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT col.physical_name, link.version_column_name, link.linked_table_id
         FROM table_definition_links link
         JOIN table_definition_columns col ON col.id = link.column_id
         WHERE link.source_table_id = $1 AND link.mode = $2 ORDER BY link.linked_table_id, col.id",
    )
    .bind(table_id)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(tx)
    .await
    .map_err(internal)?;
    Ok(rows.into_iter().map(|(column, version, target)| Link { column, version, target }).collect())
}

#[derive(Default)]
pub(crate) struct LookupValues {
    pub outputs: BTreeMap<(i64, String), Value>,
    pub labels: BTreeMap<(i64, String, i64), String>,
}

/// The suspension trigger only tracks tables with live readers. The review
/// must also include standalone projections and changes to display values.
pub(crate) async fn lookup_values(
    tx: &mut PgConnection,
    table_id: i64,
    row_ids: &[i64],
) -> Result<LookupValues, Status> {
    let links = links(tx, table_id).await?;
    let outputs = outputs(tx, table_id).await?.into_iter().map(|(name, _)| name).collect::<Vec<_>>();
    let source = table_source::load(&mut *tx, table_id).await?;
    let rows = read_rows(tx, table_id, &source, row_ids, &outputs, &links, Read::Current).await?;
    let mut result = LookupValues::default();
    for (id, values) in rows {
        for name in &outputs {
            result.outputs.insert((id, name.clone()), values[name].clone());
        }
        for link in &links {
            if let Some(parts) = values["$labels"].get(&link.version) {
                let parts: Vec<String> = serde_json::from_value(parts.clone()).map_err(internal)?;
                result.labels.insert((id, link.column.clone(), link.target), parts.join(" · "));
            }
        }
    }
    Ok(result)
}

/// Independent locks can hold the same snapshot until the last release.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LookupHold {
    Manual,
    Sales { table: i64, document: i64 },
    Period(i64),
}

pub(super) async fn capture(
    tx: &mut PgConnection,
    table_id: i64,
    source: &TableSource,
    row_ids: &[i64],
    hold: LookupHold,
) -> Result<(), Status> {
    let outputs = outputs(tx, table_id).await?.into_iter()
        .flat_map(|(name, version)| std::iter::once(name).chain(version))
        .collect::<Vec<_>>();
    let links = links(tx, table_id).await?;
    if outputs.is_empty() && links.is_empty() {
        return Ok(());
    }
    // Register the additional hold before reading uncaptured rows. A
    // concurrent release then either leaves our hold or finishes first.
    let holds = json!([hold]);
    sqlx::query(
        "UPDATE table_row_lookup_suspensions
         SET lookup_values = jsonb_set(lookup_values, '{$holds}', (lookup_values -> '$holds') || $4)
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = ANY($3)
           AND NOT (lookup_values -> '$holds' @> $4)",
    )
    .bind(source.schema_id).bind(table_id).bind(row_ids).bind(&holds)
    .execute(&mut *tx).await.map_err(internal)?;
    let rows = read_rows(tx, table_id, source, row_ids, &outputs, &links, Read::Capture).await?;
    if rows.is_empty() {
        return Ok(());
    }
    let (ids, values): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    sqlx::query(
        "INSERT INTO table_row_lookup_suspensions (schema_id, table_definition_id, row_id, lookup_values)
         SELECT $1, $2, id, value || jsonb_build_object('$holds', $5::jsonb)
         FROM UNNEST($3::bigint[], $4::jsonb[]) AS batch(id, value)
         ON CONFLICT DO NOTHING",
    )
    .bind(source.schema_id)
    .bind(table_id)
    .bind(ids)
    .bind(values)
    .bind(holds)
    .execute(tx)
    .await
    .map_err(internal)?;
    Ok(())
}

pub(crate) async fn release_lookups(
    tx: &mut PgConnection,
    schema_id: i64,
    release: &[LookupHold],
) -> Result<Vec<(i64, Vec<i64>)>, Status> {
    if release.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_as(
        "WITH released AS (
             UPDATE table_row_lookup_suspensions
             SET lookup_values = jsonb_set(lookup_values, '{$holds}', (
                 SELECT COALESCE(jsonb_agg(item), '[]'::jsonb)
                 FROM jsonb_array_elements(lookup_values -> '$holds') item
                 WHERE NOT ($2::jsonb @> jsonb_build_array(item))
             ))
             WHERE schema_id = $1 AND EXISTS (
                 SELECT 1 FROM jsonb_array_elements(lookup_values -> '$holds') item
                 WHERE $2::jsonb @> jsonb_build_array(item)
             )
             RETURNING table_definition_id, row_id
         )
         SELECT table_definition_id, array_agg(row_id ORDER BY row_id)
         FROM released
         GROUP BY table_definition_id ORDER BY table_definition_id",
    )
    .bind(schema_id).bind(json!(release))
    .fetch_all(tx).await.map_err(internal)
}

/// Read reconnected outputs in the same representation used for the hold.
pub(crate) async fn live_lookup_values(
    tx: &mut PgConnection,
    table_id: i64,
    row_ids: &[i64],
    outputs: &[String],
) -> Result<BTreeMap<i64, Value>, Status> {
    let source = table_source::load(&mut *tx, table_id).await?;
    read_rows(tx, table_id, &source, row_ids, outputs, &[], Read::Current).await
}

#[derive(PartialEq)]
enum Read { Current, Capture, Retarget }

/// Filtering held rows before resolving targets preserves the first capture across re-locks.
async fn read_rows(
    tx: &mut PgConnection,
    table_id: i64,
    source: &TableSource,
    row_ids: &[i64],
    outputs: &[String],
    links: &[Link],
    mode: Read,
) -> Result<BTreeMap<i64, Value>, Status> {
    let selection = links.iter().map(|link| format!(", live.{}", quote(&link.column))).collect::<String>();
    let projected = if outputs.is_empty() {
        "'{}'::jsonb".to_string()
    } else {
        let fields = outputs.iter().map(|name| format!("live.{}", quote(name))).collect::<Vec<_>>().join(", ");
        table_source::exact_row_json(&format!(
            "(SELECT to_jsonb(projected) FROM (SELECT {fields}) projected)"
        ))
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT live.id, held.lookup_values, {projected} AS outputs{selection}
         FROM {} live
         LEFT JOIN table_row_lookup_suspensions held
            ON held.schema_id = $1 AND held.table_definition_id = $2 AND held.row_id = live.id
         WHERE live.id = ANY($3) AND ($4 = FALSE OR held.row_id IS NULL) ORDER BY live.id",
        source.read_sql(),
    )))
    .bind(source.schema_id)
    .bind(table_id)
    .bind(row_ids)
    .bind(mode == Read::Capture)
    .fetch_all(&mut *tx)
    .await
    .map_err(internal)?;
    let mut values = BTreeMap::new();
    let mut targets = BTreeMap::<i64, Vec<(i64, usize, i64)>>::new();
    for row in rows {
        let id: i64 = row.try_get("id").map_err(internal)?;
        if mode == Read::Current && let Some(held) = row.try_get::<Option<Value>, _>("lookup_values").map_err(internal)? {
            values.insert(id, held);
            continue;
        }
        let mut fields = row.try_get::<Option<Value>, _>("outputs").map_err(internal)?.unwrap_or_else(|| json!({}));
        for (index, link) in links.iter().enumerate() {
            if let Some(target_id) = row.try_get::<Option<i64>, _>(index + 3).map_err(internal)? {
                targets.entry(link.target).or_default().push((id, index, target_id));
            }
        }
        fields["$labels"] = json!({});
        values.insert(id, fields);
    }
    for (target, references) in targets {
        if mode != Read::Current {
            for (row, index, id) in references {
                let position = crate::tables_data::operations::link_positions::latest(tx, table_id, row, target, id)
                    .await?.ok_or_else(|| crate::error::data_loss("Missing held LOOKUP target"))?;
                let fields = values.get_mut(&row).expect("selected lookup owner");
                let key = links[index].version.as_str();
                fields["$labels"][key] = json!(position.label.as_deref().unwrap_or_default());
                fields["$link_positions"][key] = crate::tables_data::operations::link_positions::anchor(tx, &position).await?;
            }
            continue;
        }
        let ids = references.iter().map(|(_, _, id)| *id).collect::<BTreeSet<_>>();
        let requested = ids.into_iter().map(|id| (id, 0)).collect::<Vec<_>>();
        let labels = link_paths::label_rows(
            tx, target, &requested, None, link_paths::MAX_DEPTH - 1, InstantText::Canonical,
        ).await?;
        for (row, index, id) in references {
            let fields = values.get_mut(&row).expect("selected lookup owner");
            let key = links[index].version.as_str();
            fields["$labels"][key] = json!(labels.get(&(id, 0)).cloned().unwrap_or_default());
        }
    }
    Ok(values)
}

pub(crate) async fn recapture(
    tx: &mut PgConnection,
    source: &TableSource,
    table: i64,
    row: i64,
    changed: &[String],
) -> Result<(), Status> {
    let Some(mut held) = sqlx::query_scalar::<_, Value>(
        "SELECT lookup_values FROM table_row_lookup_suspensions
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3 FOR UPDATE",
    ).bind(source.schema_id).bind(table).bind(row).fetch_optional(&mut *tx).await.map_err(internal)?
    else { return Ok(()) };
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
    ).bind(table).bind(changed).bind(LinkMode::Lookup as i16)
        .fetch_all(&mut *tx).await.map_err(internal)?;
    let fields = outputs.into_iter().flat_map(|(name, version)| std::iter::once(name).chain(version)).collect::<Vec<_>>();
    let mut links = links(tx, table).await?;
    links.retain(|link| changed.contains(&link.column) || fields.contains(&link.column));
    if fields.is_empty() && links.is_empty() { return Ok(()) }
    // Only the selected branch reads live again. Other keys still mask their sources.
    sqlx::query(
        "UPDATE table_row_lookup_suspensions SET lookup_values = lookup_values - $4::text[]
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3",
    ).bind(source.schema_id).bind(table).bind(row).bind(&fields)
        .execute(&mut *tx).await.map_err(internal)?;
    let values = read_rows(tx, table, source, &[row], &fields, &links, Read::Retarget).await?;
    let fresh = values.get(&row).ok_or_else(|| internal("Missing LOOKUP row"))?;
    for field in fields {
        held[&field] = fresh[&field].clone();
    }
    for link in links {
        for bucket in ["$labels", "$link_positions"] {
            if let Some(value) = fresh[bucket].get(&link.version) {
                held[bucket][&link.version] = value.clone();
            } else if let Some(map) = held[bucket].as_object_mut() {
                map.remove(&link.version);
            }
        }
    }
    sqlx::query(
        "UPDATE table_row_lookup_suspensions SET lookup_values = $4
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3",
    ).bind(source.schema_id).bind(table).bind(row).bind(held)
        .execute(tx).await.map_err(internal)?;
    Ok(())
}

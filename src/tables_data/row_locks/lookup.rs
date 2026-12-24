//! Suspended LOOKUPs belong to the referencing record. The original link
//! versions remain available to COPIED projections on the very same link.
use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::table_definition::LinkMode;
use serde_json::{Value, json};
use sqlx::{Connection, PgConnection, Row};
use tonic::{Code, Status};

use crate::catalog::shared::{link_paths, table_source::{self, TableSource, quote}};
use crate::column_types::temporal::InstantText;
use crate::error::internal;
use crate::tables_data::operations::link_positions::LinkPosition;

type Labels = BTreeMap<String, Vec<String>>;

/// Lock all live children of these owners in a stable order. Both suspension
/// and restoration walk this same set of explicit ownership edges.
pub(crate) async fn lock_owned_children(
    tx: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    row_ids: &[i64],
) -> Result<Vec<(i64, Vec<i64>)>, Status> {
    children(tx, schema_id, table_id, row_ids, false).await
}

pub(super) async fn children(
    tx: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    row_ids: &[i64],
    open_only: bool,
) -> Result<Vec<(i64, Vec<i64>)>, Status> {
    let mut groups = Vec::new();
    for (child_id, _, column) in super::owned_child_links(tx, table_id, schema_id).await? {
        let child = table_source::load(&mut *tx, child_id).await?;
        let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE {} = ANY($1) AND NOT deleted AND {}
               AND (NOT $2 OR (freeze_state = 'open' AND retired_at IS NULL)) ORDER BY id FOR UPDATE",
            child.physical_relation(), quote(&column), child.scope_predicate(),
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

pub(crate) async fn lookup_columns(tx: &mut PgConnection, table_id: i64) -> Result<Vec<String>, Status> {
    Ok(outputs(tx, table_id).await?.into_iter().map(|(output, _)| output).collect())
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
    let column: Option<String> = sqlx::query_scalar(
        "SELECT col.display_name FROM table_row_lookup_suspensions held
         JOIN table_definition_links link ON link.source_table_id = held.table_definition_id
         JOIN table_definition_columns col ON col.id = link.column_id
         WHERE held.schema_id = $1 AND held.table_definition_id = $2 AND held.row_id = $3
           AND link.mode = $4 AND col.physical_name = ANY($5)
         ORDER BY col.id LIMIT 1",
    )
    .bind(schema_id)
    .bind(table_id)
    .bind(row_id)
    .bind(LinkMode::Lookup as i16)
    .bind(changed)
    .fetch_optional(tx)
    .await
    .map_err(internal)?;
    if let Some(column) = column {
        return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-lookup-retarget", &[("column", column)]));
    }
    Ok(())
}

/// The LOOKUP links of a row whose lookups wait to be restored, the ones
/// [`guard_retarget`] refuses to change.
pub(super) async fn suspended_links(
    tx: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    row_id: i64,
) -> Result<Vec<String>, Status> {
    sqlx::query_scalar(
        "SELECT col.physical_name FROM table_row_lookup_suspensions held
         JOIN table_definition_links link ON link.source_table_id = held.table_definition_id
         JOIN table_definition_columns col ON col.id = link.column_id
         WHERE held.schema_id = $1 AND held.table_definition_id = $2 AND held.row_id = $3 AND link.mode = $4",
    )
    .bind(schema_id)
    .bind(table_id)
    .bind(row_id)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(tx)
    .await
    .map_err(internal)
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

pub(crate) async fn lookup_labels(
    tx: &mut PgConnection,
    table_id: i64,
    row_ids: &[i64],
) -> Result<BTreeMap<i64, Labels>, Status> {
    let links = links(tx, table_id).await?;
    if links.is_empty() || row_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let source = table_source::load(&mut *tx, table_id).await?;
    let rows = read_rows(tx, table_id, &source, row_ids, &[], &links, Read::Current).await?;
    let mut labels = BTreeMap::new();
    for (id, values) in rows {
        let mut row = Labels::new();
        for link in &links {
            if let Some(parts) = values["$labels"].get(&link.version) {
                row.insert(link.column.clone(), serde_json::from_value(parts.clone()).map_err(internal)?);
            }
        }
        labels.insert(id, row);
    }
    Ok(labels)
}

/// The last module hold becomes manual so changed LOOKUPs wait for review.
#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LookupHold {
    Manual,
    Sales { table: i64, document: i64 },
    Period(i64),
}

async fn captured_outputs(tx: &mut PgConnection, table_id: i64) -> Result<Vec<String>, Status> {
    Ok(outputs(tx, table_id).await?.into_iter()
        .flat_map(|(name, version)| std::iter::once(name).chain(version))
        .collect())
}

pub(super) async fn capture(
    tx: &mut PgConnection,
    table_id: i64,
    source: &TableSource,
    row_ids: &[i64],
    hold: LookupHold,
) -> Result<(), Status> {
    let outputs = captured_outputs(tx, table_id).await?;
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
                 SELECT COALESCE(jsonb_agg(item), $3::jsonb)
                 FROM jsonb_array_elements(lookup_values -> '$holds') item
                 WHERE NOT ($2::jsonb @> jsonb_build_array(item))
             ))
             WHERE schema_id = $1 AND EXISTS (
                 SELECT 1 FROM jsonb_array_elements(lookup_values -> '$holds') item
                 WHERE $2::jsonb @> jsonb_build_array(item)
             )
             RETURNING table_definition_id, row_id, lookup_values
         )
         SELECT table_definition_id, array_agg(row_id ORDER BY row_id)
         FROM released WHERE lookup_values -> '$holds' = $3
         GROUP BY table_definition_id ORDER BY table_definition_id",
    )
    .bind(schema_id).bind(json!(release)).bind(json!([LookupHold::Manual]))
    .fetch_all(tx).await.map_err(internal)
}

/// Probe without a suspension so the normal resolver reads live values.
/// Roll back even the deletion triggers for rows that must stay suspended.
pub(super) async fn resume_unchanged(
    tx: &mut PgConnection,
    schema: i64,
    released: &super::TreeRows,
) -> Result<(), Status> {
    let mut tables = BTreeMap::<i64, BTreeSet<i64>>::new();
    for (table, ids) in released {
        tables.entry(*table).or_default().extend(ids);
    }
    for (table, ids) in tables {
        type Positions = sqlx::types::Json<BTreeMap<String, LinkPosition>>;
        let held: Vec<(i64, Value, Option<Positions>)> = sqlx::query_as(
            "SELECT row_id, lookup_values - '$holds' - '$pins' - '$link_positions',
                    lookup_values -> '$link_positions'
             FROM table_row_lookup_suspensions
             WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = ANY($3)
               AND lookup_values -> '$holds' = $4
               AND EXISTS (SELECT 1 FROM active_table_definitions WHERE id = $2)
               AND NOT EXISTS (SELECT 1 FROM table_row_locks l
                               WHERE l.schema_id = $1 AND l.table_definition_id = $2
                                 AND l.row_id = table_row_lookup_suspensions.row_id)
             ORDER BY row_id FOR UPDATE",
        )
        .bind(schema).bind(table).bind(ids.into_iter().collect::<Vec<_>>()).bind(json!([LookupHold::Manual]))
        .fetch_all(&mut *tx).await.map_err(internal)?;
        if held.is_empty() {
            continue;
        }
        let source = table_source::load(&mut *tx, table).await?;
        let ids = held.iter().map(|(id, ..)| *id).collect::<Vec<_>>();
        let ids = super::open_rows(tx, &source, table, &ids).await?;
        if ids.is_empty() {
            continue;
        }
        let mut probe = tx.begin().await.map_err(internal)?;
        let remove = "DELETE FROM table_row_lookup_suspensions
                      WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = ANY($3)";
        sqlx::query(remove).bind(schema).bind(table).bind(&ids)
            .execute(&mut *probe).await.map_err(internal)?;
        let outputs = captured_outputs(&mut probe, table).await?;
        let links = links(&mut probe, table).await?;
        let live = read_rows(&mut probe, table, &source, &ids, &outputs, &links, Read::Compare).await?;
        let mut unchanged = BTreeSet::new();
        let mut targets = BTreeMap::<i64, Vec<(i64, LinkPosition)>>::new();
        for (id, values, positions) in held {
            if live.get(&id) != Some(&values) {
                continue;
            }
            unchanged.insert(id);
            if let Some(positions) = positions {
                for pin in positions.0.into_values().filter(|pin| !pin.cells.is_empty()) {
                    targets.entry(pin.table).or_default().push((id, pin));
                }
            }
        }
        for (target, pins) in targets {
            compare_inputs(&mut probe, target, pins, &mut unchanged).await?;
        }
        probe.rollback().await.map_err(internal)?;
        if !unchanged.is_empty() {
            sqlx::query(remove).bind(schema).bind(table).bind(unchanged.into_iter().collect::<Vec<_>>())
                .execute(&mut *tx).await.map_err(internal)?;
        }
    }
    Ok(())
}

/// A formula can read a linked balance or result that changed without
/// advancing the linked row's version.
async fn compare_inputs(
    tx: &mut PgConnection,
    table: i64,
    pins: Vec<(i64, LinkPosition)>,
    unchanged: &mut BTreeSet<i64>,
) -> Result<(), Status> {
    use crate::catalog::shared::{
        column_mapping::load_table_column_mappings, row_data::{read_stored_row, stored_row_select},
    };
    let source = table_source::load(&mut *tx, table).await?;
    let columns = load_table_column_mappings(&mut *tx, table, &[]).await.map_err(internal)?;
    let names = pins.iter().flat_map(|(_, pin)| pin.cells.keys()).collect::<BTreeSet<_>>();
    let types = columns.iter().filter(|c| names.contains(&c.physical_name))
        .map(|c| (c.physical_name.clone(), c.field_type.clone())).collect::<std::collections::HashMap<_, _>>();
    let required = types.keys().cloned().collect();
    let mut live = BTreeMap::new();
    if !types.is_empty() {
        let select = stored_row_select(tx, table, &required, &types, &columns, "src.").await?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT src.id, {select} FROM {} src WHERE src.id = ANY($1)", source.read_sql(),
        )))
        .bind(pins.iter().map(|(_, pin)| pin.id).collect::<Vec<_>>())
        .fetch_all(tx).await.map_err(internal)?;
        for row in rows {
            let id: i64 = row.try_get("id").map_err(internal)?;
            live.insert(id, read_stored_row(&row, &required, &types, &columns)?);
        }
    }
    for (row, pin) in pins {
        if pin.cells.iter().any(|(name, saved)| {
            live.get(&pin.id).and_then(|cells| cells.get(name)).is_none_or(|cell| cell.to_proto() != saved.value)
        }) {
            unchanged.remove(&row);
        }
    }
    Ok(())
}

pub(super) async fn holds(
    tx: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    row_id: i64,
) -> Result<Vec<LookupHold>, Status> {
    let holds: Option<sqlx::types::Json<Vec<LookupHold>>> = sqlx::query_scalar(
        "SELECT lookup_values -> '$holds' FROM table_row_lookup_suspensions
         WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3",
    )
    .bind(schema_id).bind(table_id).bind(row_id)
    .fetch_optional(tx).await.map_err(internal)?;
    Ok(holds.map(|holds| holds.0).unwrap_or_default())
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Read {
    Current,
    Capture,
    Compare,
}

/// Batch per table, then per linked column, never per row. Filtering held
/// rows before resolving targets preserves the first capture across re-locks.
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
        if let Some(held) = row.try_get::<Option<Value>, _>("lookup_values").map_err(internal)? {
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
        fields["$links"] = json!({});
        if mode == Read::Capture {
            fields["$pins"] = json!([]);
        }
        values.insert(id, fields);
    }
    for (target, references) in targets {
        let ids = references.iter().map(|(_, _, id)| *id).collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>();
        let mut versions = BTreeMap::new();
        if mode != Read::Current {
            let target_source = table_source::load(&mut *tx, target).await?;
            // Register the version actually visible at lock time, which
            // can differ from the original COPIED-through-LOOKUP pin.
            let pinned: Vec<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT id, version FROM {} src WHERE id = ANY($1) AND NOT deleted ORDER BY id FOR SHARE OF src",
                target_source.read_sql(),
            )))
            .bind(&ids)
            .fetch_all(&mut *tx)
            .await
            .map_err(internal)?;
            versions.extend(pinned);
        }
        let requested = ids.into_iter().map(|id| (id, 0)).collect::<Vec<_>>();
        let labels = link_paths::label_rows(
            tx, target, &requested, None, link_paths::MAX_DEPTH - 1, InstantText::Canonical,
        ).await?;
        for (row, index, id) in references {
            let fields = values.get_mut(&row).expect("selected lookup owner");
            let key = links[index].version.as_str();
            fields["$labels"][key] = json!(labels.get(&(id, 0)).cloned().unwrap_or_default());
            if let Some(version) = versions.get(&id) {
                fields["$links"][key] = json!(version);
                if mode == Read::Compare {
                    continue;
                }
                fields["$pins"].as_array_mut().expect("lookup pins").push(json!({"table": target, "id": id, "version": version}));
                crate::tables_data::operations::link_positions::suspend(
                    tx, table_id, row, key, target, id, *version, fields,
                ).await?;
            }
        }
    }
    Ok(values)
}

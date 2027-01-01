//! COPIED reads its accepted position. A live LOOKUP remembers its displayed
//! position on selection and version creation, independently of copied terms.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::table_definition::LinkMode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;

use crate::catalog::shared::{
    column_mapping::load_table_column_mappings,
    stored_cell::{StoredCell, StoredOverride, StoredRounding},
    table_source::{self, TableSource, quote},
};
use crate::error::internal;

pub(crate) type Positions = BTreeMap<String, LinkPosition>;

// Both recursion depth and breadth matter for graphs with shared targets.
// Refuse an oversized capture atomically instead of saving a partial result.
struct Traversal {
    ancestors: BTreeSet<(i64, i64)>,
    remaining: usize,
    live_lookup: bool,
    display_only: bool,
    frozen_outputs: Vec<String>,
}

impl Traversal {
    fn new(table: i64, row: i64) -> Self {
        Self { ancestors: BTreeSet::from([(table, row)]), remaining: 4096, live_lookup: false, display_only: false, frozen_outputs: Vec::new() }
    }

    fn visit(&mut self) -> Result<(), Status> {
        if self.ancestors.len() > 32 || self.remaining == 0 {
            return Err(crate::i18n::status(tonic::Code::ResourceExhausted, "server-link-history-limit"));
        }
        self.remaining -= 1;
        Ok(())
    }
}

// A single saved value supplies SQL projections, linked records, document
// bindings and history. Only a NULL amount needs separate currency metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct CapturedCell {
    pub id: i64,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rounding: Option<StoredRounding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manual: Option<StoredOverride>,
    pub field_type: common::field_type::FieldType,
    pub value: StoredCell,
    #[serde(skip_serializing_if = "Option::is_none")]
    empty_currency: Option<String>,
}

impl CapturedCell {
    pub(crate) fn read(
        &self, column: &crate::catalog::shared::column_mapping::TableColumnMapping,
    ) -> Result<crate::catalog::shared::cell::Cell, Status> {
        if column.id != self.id { return Ok(crate::catalog::shared::cell::Cell::Empty) }
        if super::record_fields::public_type(&column.field_type)
            != super::record_fields::public_type(&self.field_type)
        {
            return Err(crate::error::data_loss("Captured field identity or kind has changed"));
        }
        crate::catalog::shared::cell::Cell::from_stored(
            &self.value, &self.field_type, column.currency.as_deref().or_else(|| self.currency()),
            &column.display_name,
        )
    }

    pub(crate) fn currency(&self) -> Option<&str> {
        if self.value.is_empty() { self.empty_currency.as_deref() } else { self.value.currency() }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct LinkPosition {
    pub table: i64,
    pub table_name: String,
    pub id: i64,
    pub revision: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub captured_at: Option<jiff::Timestamp>,
    pub ledger_entry_ids: BTreeMap<String, Option<i64>>,
    pub cells: BTreeMap<String, CapturedCell>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<Vec<String>>,
    pub links: Positions,
}

impl LinkPosition {
    // A previous capture can refer back to a newly captured row. Stop at
    // the same boundary as a live traversal, retaining its identifying edge.
    fn trim_cycles(&mut self, path: &mut Traversal) -> Result<(), Status> {
        path.visit()?;
        let key = (self.table, self.id);
        if !path.ancestors.insert(key) {
            self.links.clear();
            return Ok(());
        }
        for child in self.links.values_mut() {
            child.trim_cycles(path)?;
        }
        path.ancestors.remove(&key);
        Ok(())
    }
}

pub(super) struct Edge {
    pub(super) column: String,
    pub(super) key: String,
    pub(super) target: i64,
    pub(super) mode: LinkMode,
    copied_values: bool,
    projected_from: Option<String>,
    source_key: Option<String>,
    displayed: bool,
    frozen_outputs: Vec<String>,
}

pub(super) async fn edges(conn: &mut PgConnection, table: i64) -> Result<Vec<Edge>, Status> {
    let rows: Vec<(String, String, i64, i16, bool, Option<String>, Option<String>, bool, Vec<String>)> = sqlx::query_as(
        "SELECT col.physical_name, link.version_column_name, link.linked_table_id, link.mode,
                EXISTS (SELECT 1 FROM table_definition_link_projections p
                        WHERE p.link_column_id = link.column_id AND p.mode = $2),
                parent.physical_name, origin.version_column_name, col.display_name = ANY(src.row_display_columns),
                ARRAY(SELECT nested.version_column_name FROM table_definition_link_projections p
                      JOIN table_definition_links nested ON nested.column_id = p.source_column_id
                      WHERE p.link_column_id = link.column_id AND p.mode = $2)
         FROM table_definition_links link
         JOIN table_definition_columns col ON col.id = link.column_id
         JOIN table_definitions src ON src.id = link.source_table_id
         LEFT JOIN table_definition_link_projections projected ON projected.output_column_id = link.column_id
         LEFT JOIN table_definition_columns parent ON parent.id = projected.link_column_id
         LEFT JOIN table_definition_links origin ON origin.column_id = projected.source_column_id
         WHERE link.source_table_id = $1 ORDER BY link.linked_table_id, col.id",
    )
    .bind(table)
    .bind(LinkMode::Copied as i16)
    .fetch_all(conn)
    .await
    .map_err(internal)?;
    rows.into_iter().map(|(column, key, target, mode, copied_values, projected_from, source_key, displayed, frozen_outputs)| Ok(Edge {
        column, key, target, mode: crate::table_definition::models::parse_link_mode(mode)?, copied_values, projected_from, source_key, displayed, frozen_outputs,
    })).collect()
}

/// Before the owner is written, follow the selected parent's own copies.
/// A row id and version alone cannot identify the result it saw.
pub(crate) async fn projected_position(
    conn: &mut PgConnection,
    table: i64,
    column: &str,
    data: &crate::catalog::shared::row_data::PhysicalRow<crate::catalog::shared::cell::Cell>,
    only_new: bool,
) -> Result<Option<LinkPosition>, Status> {
    use crate::catalog::shared::cell::Cell;
    let edges = edges(conn, table).await?;
    let mut path = Vec::new();
    let mut name = column;
    while let Some(edge) = edges.iter().find(|edge| edge.column == name) {
        let (Some(parent), Some(key)) = (&edge.projected_from, &edge.source_key) else { break };
        let parent = edges.iter().find(|edge| edge.column == *parent)
            .ok_or_else(|| internal("Missing parent link"))?;
        path.push((parent, key));
        if path.len() > edges.len() { return Err(internal("Circular link projection")) }
        name = &parent.column;
    }
    let mut position: Option<LinkPosition> = None;
    for (parent, key) in path.into_iter().rev() {
        let Some(cell) = data.get(&parent.column) else { return Ok(None) };
        let Some(id) = cell.link_id() else { return Ok(None) };
        if let Some(mut pin) = position {
            position = pin.links.remove(key);
        } else {
            if only_new && !data.contains_key(&parent.key)
                && !matches!(cell, Cell::Link { revision: Some(_), .. })
            {
                return Ok(None);
            }
            position = referenced_position(conn, parent.target, id, key).await?;
        }
    }
    Ok(position)
}

/// What a record state saves, and the digest that finds it again.
fn state_content(pin: &LinkPosition) -> Result<(Value, [u8; 32]), Status> {
    let mut content = json!({ "cells": pin.cells, "ledger_entry_ids": pin.ledger_entry_ids });
    if let Some(label) = &pin.label {
        content["label"] = json!(label);
    }
    let digest = Sha256::digest(serde_json::to_vec(&content).map_err(internal)?);
    Ok((content, digest.into()))
}

/// The same record state backs ordinary references, holds and named versions.
/// Only typed content determines equality. Revisions and navigation may differ.
pub(crate) async fn intern(conn: &mut PgConnection, pin: &LinkPosition) -> Result<i64, Status> {
    let (content, digest) = state_content(pin)?;
    let read = "SELECT id, content = $4 AS same FROM record_states
                WHERE table_definition_id = $1 AND row_id = $2 AND fingerprint = $3";
    let existing = || sqlx::query_as::<_, (i64, bool)>(read)
        .bind(pin.table).bind(pin.id).bind(&digest[..]).bind(&content);
    let found = existing().fetch_optional(&mut *conn).await.map_err(internal)?;
    let (id, same) = if let Some(found) = found {
        found
    } else {
        if let Some(id) = sqlx::query_scalar(
            "INSERT INTO record_states (table_definition_id, row_id, fingerprint, content)
             VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING id",
        ).bind(pin.table).bind(pin.id).bind(&digest[..]).bind(&content)
            .fetch_optional(&mut *conn).await.map_err(internal)?
        {
            return Ok(id);
        }
        existing().fetch_optional(conn).await.map_err(internal)?
            .ok_or_else(|| Status::aborted("Concurrent record capture"))?
    };
    if !same { return Err(crate::error::data_loss("Record state fingerprint collision")) }
    Ok(id)
}

pub(crate) fn decode_state(table: i64, row: i64, mut content: Value) -> Result<LinkPosition, Status> {
    content["table"] = json!(table);
    content["id"] = json!(row);
    content["table_name"] = json!("");
    content["revision"] = json!(0);
    content["links"] = json!({});
    serde_json::from_value(content).map_err(crate::error::data_loss)
}

async fn intern_path(conn: &mut PgConnection, links: &Value) -> Result<i64, Status> {
    let digest = Sha256::digest(serde_json::to_vec(links).map_err(internal)?);
    let existing = || sqlx::query_as::<_, (i64, bool)>(
        "SELECT id, links = $2 FROM record_paths WHERE fingerprint = $1",
    ).bind(&digest[..]).bind(links);
    let found = existing().fetch_optional(&mut *conn).await.map_err(internal)?;
    let (id, same) = if let Some(found) = found {
        found
    } else {
        if let Some(id) = sqlx::query_scalar(
            "INSERT INTO record_paths (fingerprint, links) VALUES ($1, $2)
             ON CONFLICT DO NOTHING RETURNING id",
        ).bind(&digest[..]).bind(links).fetch_optional(&mut *conn).await.map_err(internal)? {
            return Ok(id);
        }
        existing().fetch_optional(conn).await.map_err(internal)?
            .ok_or_else(|| Status::aborted("Concurrent reference capture"))?
    };
    if !same { return Err(crate::error::data_loss("Record path fingerprint collision")) }
    Ok(id)
}

/// Only a direct edge is written into the working row. Nested maps are
/// immutable and shared, including when a later acceptance reuses a path.
pub(crate) async fn anchor(conn: &mut PgConnection, pin: &LinkPosition) -> Result<Value, Status> {
    let mut value = json!({
        "state": intern(conn, pin).await?,
        "id": pin.id, "table_name": pin.table_name, "revision": pin.revision,
        "captured_at": pin.captured_at,
    });
    if !pin.links.is_empty() {
        let mut children = json!({});
        for (key, child) in &pin.links {
            children[key] = Box::pin(anchor(conn, child)).await?;
        }
        value["path"] = json!(intern_path(conn, &children).await?);
    }
    Ok(value)
}

/// Only actual COPIED links participate in frozen row navigation. A live
/// LOOKUP may separately carry a COPIED output, without freezing that link.
pub(crate) async fn referenced_position(
    conn: &mut PgConnection,
    source_table: i64,
    source_row: i64,
    version_column: &str,
) -> Result<Option<LinkPosition>, Status> {
    let position: Option<Value> = sqlx::query_scalar(
        "SELECT public.read_link_positions(jsonb_build_object($3::text, COALESCE((
             SELECT lookup_values -> '$link_positions' -> $3::text FROM table_row_lookup_suspensions
             WHERE table_definition_id = $1 AND row_id = $2
         ), (
             SELECT positions -> $3::text FROM table_row_link_positions p
             JOIN table_definition_links l ON l.source_table_id = p.table_definition_id
             WHERE p.table_definition_id = $1 AND p.row_id = $2
               AND l.version_column_name = $3 AND l.mode = $4
         )))) -> $3::text",
    )
    .bind(source_table).bind(source_row).bind(version_column)
    .bind(LinkMode::Copied as i16)
    .fetch_one(conn).await.map_err(internal)?;
    position.map(serde_json::from_value).transpose().map_err(internal)
}

pub(crate) async fn held(conn: &mut PgConnection, table: i64, row: i64) -> Result<Positions, Status> {
    let positions = sqlx::query_scalar::<_, Option<sqlx::types::Json<Positions>>>(
        "SELECT public.read_link_positions(lookup_values -> '$link_positions') FROM table_row_lookup_suspensions
         WHERE table_definition_id = $1 AND row_id = $2",
    )
    .bind(table).bind(row).fetch_optional(conn).await.map_err(internal)?;
    Ok(positions.flatten().map(|v| v.0).unwrap_or_default())
}

pub(crate) async fn stored(conn: &mut PgConnection, table: i64, row: i64) -> Result<Positions, Status> {
    let positions = sqlx::query_scalar::<_, sqlx::types::Json<Positions>>(
        "SELECT public.read_link_positions(positions) FROM table_row_link_positions
         WHERE table_definition_id = $1 AND row_id = $2",
    )
    .bind(table).bind(row).fetch_optional(conn).await.map_err(internal)?;
    Ok(positions.map(|v| v.0).unwrap_or_default())
}

/// Live LOOKUPs will be traversed from their actual targets. Avoid
/// materializing their previous frozen paths just to discard them.
pub(super) async fn frozen(conn: &mut PgConnection, table: i64, row: i64) -> Result<Positions, Status> {
    let pins = sqlx::query_scalar::<_, Option<sqlx::types::Json<Positions>>>(
        "SELECT public.read_link_positions(jsonb_object_agg(pin.key,
                 CASE WHEN link.mode = $3 THEN pin.value - 'path' ELSE pin.value END))
         FROM table_row_link_positions p
         CROSS JOIN LATERAL jsonb_each(p.positions) pin
         LEFT JOIN table_definition_links link
           ON link.source_table_id = p.table_definition_id AND link.version_column_name = pin.key
         WHERE p.table_definition_id = $1 AND p.row_id = $2",
    ).bind(table).bind(row).bind(LinkMode::Lookup as i16)
        .fetch_one(conn).await.map_err(internal)?;
    Ok(pins.map(|v| v.0).unwrap_or_default())
}

async fn save_anchors(conn: &mut PgConnection, table: i64, row: i64, pins: Value) -> Result<(), Status> {
    if pins.as_object().is_some_and(|map| map.is_empty()) {
        sqlx::query("DELETE FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = $2")
            .bind(table).bind(row).execute(conn).await.map_err(internal)?;
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO table_row_link_positions (table_definition_id, row_id, positions)
         VALUES ($1, $2, $3)
         ON CONFLICT (table_definition_id, row_id) DO UPDATE SET positions = EXCLUDED.positions
         WHERE table_row_link_positions.positions IS DISTINCT FROM EXCLUDED.positions",
    )
    .bind(table).bind(row).bind(pins)
    .execute(conn).await.map_err(internal)?;
    Ok(())
}

pub(super) async fn set_fields(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
    changes: &BTreeMap<String, Option<LinkPosition>>,
) -> Result<(), Status> {
    let mut pins = anchors(conn, table, row).await?;
    let now = jiff::Timestamp::now();
    for (key, selected) in changes {
        if let Some(position) = selected {
            let mut value = anchor(conn, position).await?;
            value["captured_at"] = json!(now);
            pins.insert(key.clone(), value);
        } else {
            pins.remove(key);
        }
    }
    save_anchors(conn, table, row, Value::Object(pins)).await
}

pub(super) async fn store(conn: &mut PgConnection, table: i64, row: i64, positions: Positions) -> Result<(), Status> {
    let now = jiff::Timestamp::now();
    let mut pins = json!({});
    for (key, mut pin) in positions {
        pin.captured_at.get_or_insert(now);
        pins[&key] = anchor(conn, &pin).await?;
    }
    save_anchors(conn, table, row, pins).await
}

async fn targets(
    conn: &mut PgConnection,
    source: &TableSource,
    row: i64,
    edges: &[Edge],
) -> Result<Vec<(Option<i64>, Option<i64>)>, Status> {
    if edges.is_empty() {
        return Ok(Vec::new());
    }
    let columns = edges.iter().map(|edge| format!(
        "src.{}, src.{}", quote(&edge.column), quote(&edge.key),
    )).collect::<Vec<_>>().join(", ");
    let result = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {columns} FROM {} src WHERE src.id = $1", source.read_sql(),
    )))
    .bind(row).fetch_one(conn).await.map_err(internal)?;
    (0..edges.len()).map(|i| Ok((
        result.try_get(i * 2).map_err(internal)?,
        result.try_get(i * 2 + 1).map_err(internal)?,
    ))).collect()
}

/// An explicit whole-link refresh can advance its ledger or replace a
/// per-field pin even when neither the target id nor its version changed.
pub(super) async fn include_refreshed_links(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
    before: &crate::catalog::shared::row_data::PhysicalRow<crate::catalog::shared::cell::Cell>,
    accepted_link_ids: &std::collections::HashMap<&str, i64>,
    changed: &mut Vec<String>,
) -> Result<(), Status> {
    if accepted_link_ids.is_empty() { return Ok(()) }
    let positions = stored(conn, table, row).await?;
    for edge in edges(conn, table).await? {
        let Some(&id) = accepted_link_ids.get(edge.column.as_str()) else { continue };
        if changed.contains(&edge.column) || changed.contains(&edge.key) {
            continue;
        }
        if before.get(&edge.column).and_then(|cell| cell.link_id()) != Some(id) { continue }
        let prefix = crate::catalog::shared::link_paths::field_position_key(&edge.key, "");
        let previous = positions.get(&edge.key);
        let mut path = Traversal::new(table, row);
        path.display_only = edge.mode == LinkMode::Lookup;
        path.frozen_outputs = edge.frozen_outputs;
        let mut current = capture(conn, edge.target, id, None, &mut path).await?;
        if let Some(position) = &mut current {
            position.captured_at = previous.and_then(|old| old.captured_at);
        }
        if positions.keys().any(|key| key.starts_with(&prefix)) || previous != current.as_ref() {
            changed.push(edge.column);
        }
    }
    Ok(())
}

/// Module setup and blueprint imports can write the physical row directly.
/// Give these rows the same accepted links as ordinary inserts.
pub(crate) async fn after_module_insert(
    conn: &mut PgConnection,
    schema: i64,
    name: &str,
    row: i64,
) -> Result<(), Status> {
    let table = crate::catalog::repo::tables::id_in_schema(&mut *conn, schema, name)
        .await.and_then(crate::catalog::repo::required).map_err(internal)?;
    let source = table_source::load(&mut *conn, table).await?;
    after_write(conn, table, &source, row, None).await
}

/// Run while the new/edited row is locked, before its ledger effects are
/// posted. A full save of the same link must not silently refresh its price.
pub(crate) async fn after_write(
    conn: &mut PgConnection,
    table: i64,
    source: &TableSource,
    row: i64,
    changed: Option<&[String]>,
) -> Result<(), Status> {
    let mut edges = edges(conn, table).await?;
    if let Some(changed) = changed {
        // A projected link can itself have copied outputs. Refresh the
        // descendants of a new selection, leaving unrelated links intact.
        let mut affected = changed.iter().cloned().collect::<BTreeSet<_>>();
        loop {
            let count = affected.len();
            for edge in &edges {
                if affected.contains(&edge.key)
                    || edge.projected_from.as_ref().is_some_and(|name| affected.contains(name))
                {
                    affected.insert(edge.column.clone());
                }
            }
            if affected.len() == count { break }
        }
        edges.retain(|edge| affected.contains(&edge.column));
    }
    let parent_keys = edges.iter().map(|edge| (edge.column.clone(), edge.key.clone()))
        .collect::<BTreeMap<_, _>>();
    if edges.is_empty() { return Ok(()) }
    let mut saved = anchors(conn, table, row).await?;
    let mut positions = Positions::new();
    for edge in &edges {
        let prefix = crate::catalog::shared::link_paths::field_position_key(&edge.key, "");
        saved.retain(|name, _| !name.starts_with(&prefix) && *name != edge.key);
    }
    if changed.is_some() && edges.iter().any(|edge| edge.projected_from.is_some()) {
        // Re-evaluate virtual target ids without the old source's pins.
        save_anchors(conn, table, row, Value::Object(saved.clone())).await?;
    }
    let mut ids = targets(conn, source, row, &edges).await?;
    let mut path = Traversal::new(table, row);
    while !edges.is_empty() {
        let ready = edges.iter().position(|edge| !edges.iter().any(|parent| {
            edge.projected_from.as_ref() == Some(&parent.column)
        })).ok_or_else(|| internal("Circular link projection"))?;
        let edge = edges.remove(ready);
        let (id, version) = ids.remove(ready);
        let inherited = edge.projected_from.as_ref().and_then(|name| parent_keys.get(name))
            .and_then(|key| positions.get(key))
            .and_then(|parent| parent.links.get(edge.source_key.as_ref()?));
        if let Some(mut pin) = inherited.cloned() {
            pin.trim_cycles(&mut path)?;
            pin.captured_at = None;
            positions.insert(edge.key, pin);
        } else if let Some(id) = id {
            path.live_lookup = edge.mode == LinkMode::Lookup && !edge.copied_values;
            path.display_only = edge.mode == LinkMode::Lookup;
            path.frozen_outputs = edge.frozen_outputs;
            let requested = (edge.mode == LinkMode::Copied).then_some(version).flatten();
            if let Some(position) = capture(conn, edge.target, id, requested, &mut path).await? {
                positions.insert(edge.key, position);
            }
        }
    }
    let now = jiff::Timestamp::now();
    for (key, mut pin) in positions {
        pin.captured_at = Some(now);
        saved.insert(key, anchor(conn, &pin).await?);
    }
    save_anchors(conn, table, row, Value::Object(saved)).await
}

async fn anchors(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
) -> Result<serde_json::Map<String, Value>, Status> {
    let saved = sqlx::query_scalar::<_, sqlx::types::Json<serde_json::Map<String, Value>>>(
        "SELECT positions FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = $2 FOR UPDATE",
    ).bind(table).bind(row).fetch_optional(conn).await.map_err(internal)?;
    Ok(saved.map(|v| v.0).unwrap_or_default())
}

/// Scoped to a single settled capture. The path starts at the displayed
/// target itself, so all rows pointing to it can reuse the same result.
#[derive(Default)]
pub(super) struct LookupCache(BTreeMap<(i64, i64), Value>);

/// Called only in the transaction creating a named version, after a retry
/// has been ruled out. A live link can have COPIED terms. Preserve their
/// exact old pointers before replacing the default, even under an override.
pub(super) async fn remember_lookup(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
    edge: &Edge,
    target: &LinkPosition,
    now: jiff::Timestamp,
    cache: &mut LookupCache,
) -> Result<(), Status> {
    if edge.mode != LinkMode::Lookup || target.table != edge.target {
        return Err(crate::error::data_loss("Invalid live reference"));
    }
    let mut pins = anchors(conn, table, row).await?;
    let key = (target.table, target.id);
    let next = if let Some(value) = cache.0.get(&key) {
        value.clone()
    } else {
        let mut live = target.clone();
        live.captured_at = Some(now);
        let mut path = Traversal::new(live.table, live.id);
        path.live_lookup = true;
        let outgoing = edges(conn, live.table).await?;
        if !outgoing.is_empty() {
            let source = table_source::load(&mut *conn, live.table).await?;
            live.links = capture_links(conn, live.table, &source, live.id, &mut path, outgoing, &live.cells).await?;
        }
        let value = anchor(conn, &live).await?;
        cache.0.insert(key, value.clone());
        value
    };
    if let Some(old) = pins.get(&edge.key)
        && old["state"] == next["state"] && old["path"] == next["path"] && old["revision"] == next["revision"]
    {
        return Ok(());
    }
    if edge.copied_values {
        let outputs = sqlx::query_scalar::<_, String>(
            "SELECT output.physical_name FROM table_definition_links link
             JOIN table_definition_link_projections p ON p.link_column_id = link.column_id
             JOIN table_definition_columns output ON output.id = p.output_column_id
             WHERE link.source_table_id = $1 AND link.version_column_name = $2 AND p.mode = $3",
        ).bind(table).bind(&edge.key).bind(LinkMode::Copied as i16)
            .fetch_all(&mut *conn).await.map_err(internal)?;
        for output in outputs {
            let key = crate::catalog::shared::link_paths::field_position_key(&edge.key, &output);
            if !pins.contains_key(&key) {
                let old = pins.get(&edge.key)
                    .ok_or_else(|| crate::error::data_loss("Missing accepted COPIED term"))?;
                pins.insert(key, old.clone());
            }
        }
    }
    pins.insert(edge.key.clone(), next);
    save_anchors(conn, table, row, Value::Object(pins)).await
}

/// A newly exposed link through an existing copy inherits the nested
/// acceptance, even when the target has since changed or disappeared.
/// Projections are registered in dependency order, so this also handles
/// a chain of links added in one definition change.
pub(crate) async fn backfill_projected_link(
    conn: &mut PgConnection,
    table: i64,
    output: &str,
) -> Result<(), Status> {
    sqlx::query(
        "UPDATE table_row_link_positions AS saved
         SET positions = jsonb_set(saved.positions, ARRAY[child.version_column_name],
             path.links -> origin.version_column_name)
         FROM table_definition_columns col
         JOIN table_definition_link_projections p ON p.output_column_id = col.id
         JOIN table_definition_links child ON child.column_id = col.id
         JOIN table_definition_links parent ON parent.column_id = p.link_column_id
         JOIN table_definition_links origin ON origin.column_id = p.source_column_id
         CROSS JOIN record_paths path
         WHERE saved.table_definition_id = $1 AND col.table_definition_id = $1 AND col.display_name = $2
           AND NOT (saved.positions ? child.version_column_name)
           AND path.id = (saved.positions -> parent.version_column_name ->> 'path')::bigint
           AND path.links ? origin.version_column_name",
    )
    .bind(table).bind(output).execute(conn).await.map_err(internal)?;
    Ok(())
}

/// A duplicate may retain a previous price and position. Never attach a
/// previous owner's balance to a remapped owner in the new tree.
pub(crate) async fn copy_unchanged(
    tx: &mut Transaction<'_, Postgres>,
    source_table: i64,
    old_id: i64,
    new_id: i64,
) -> Result<(), Status> {
    let old = stored(tx, source_table, old_id).await?;
    if old.is_empty() {
        return Ok(());
    }
    let mut new = stored(tx, source_table, new_id).await?;
    let source = table_source::load(&mut **tx, source_table).await?;
    let edges = edges(tx, source_table).await?;
    // The duplicate keeps the original saved positions for unchanged links.
    // Re-evaluate projected ids only after their parent has been restored.
    for projected in [false, true] {
        if !edges.iter().any(|edge| edge.projected_from.is_some() == projected) { continue }
        if projected {
            store(tx, source_table, new_id, new.clone()).await?;
        }
        let selected = targets(tx, &source, new_id, &edges).await?;
        for (edge, (id, version)) in edges.iter().zip(selected) {
            if edge.projected_from.is_some() != projected { continue }
            let key = &edge.key;
            let Some(previous) = old.get(key) else { continue };
            if (previous.table, Some(previous.id), Some(previous.revision)) == (edge.target, id, version) {
                new.insert(key.clone(), previous.clone());
                let prefix = crate::catalog::shared::link_paths::field_position_key(key, "");
                new.extend(old.iter().filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(k, p)| (k.clone(), p.clone())));
            }
        }
    }
    store(tx, source_table, new_id, new).await
}

pub(super) async fn latest_terms(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
    target: i64,
    id: i64,
    frozen_outputs: Vec<String>,
) -> Result<Option<LinkPosition>, Status> {
    let mut path = Traversal::new(table, row);
    path.display_only = true;
    path.frozen_outputs = frozen_outputs;
    capture(conn, target, id, None, &mut path).await
}

pub(crate) async fn latest(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
    target: i64,
    id: i64,
) -> Result<Option<LinkPosition>, Status> {
    capture(conn, target, id, None, &mut Traversal::new(table, row)).await
}

/// A child and its owner may each reference the other. Only visit a given
/// row once along a path. Saved links keep their own already-captured path.
async fn capture(
    conn: &mut PgConnection,
    table: i64,
    id: i64,
    requested: Option<i64>,
    path: &mut Traversal,
) -> Result<Option<LinkPosition>, Status> {
    path.visit()?;
    let source = table_source::load(&mut *conn, table).await?;
    // Lock the physical record independently of its public read view. A
    // module can expose a synthetic revision or combine multiple relations.
    // A live LOOKUP reads the transaction snapshot without blocking postings.
    let lock = if path.live_lookup { "FOR KEY SHARE" } else { "FOR SHARE" };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {} WHERE id = $1 AND {} {lock}",
        source.physical_relation(), source.scope_predicate(),
    )))
    .bind(id).execute(&mut *conn).await.map_err(internal)?;
    let edges = edges(conn, table).await?;
    let Some(mut position) = read_record(conn, table, id, &source, &edges).await? else { return Ok(None) };
    // Duplication restores the original accepted position in copy_unchanged.
    if requested.is_some_and(|expected| expected != position.revision) { return Ok(None) }
    if path.ancestors.insert((table, id)) {
        position.links = Box::pin(capture_links(conn, table, &source, id, path, edges, &position.cells)).await?;
        path.ancestors.remove(&(table, id));
    }
    Ok(Some(position))
}

pub(crate) async fn record(conn: &mut PgConnection, table: i64, row: i64) -> Result<LinkPosition, Status> {
    let source = table_source::load(&mut *conn, table).await?;
    let edges = edges(conn, table).await?;
    read_record(conn, table, row, &source, &edges).await?.ok_or_else(super::record_fields::missing)
}

async fn read_record(
    conn: &mut PgConnection,
    table: i64,
    id: i64,
    source: &TableSource,
    edges: &[Edge],
) -> Result<Option<LinkPosition>, Status> {
    let mut position = LinkPosition {
        table, table_name: source.relation.clone(), id, revision: 0, captured_at: None, ledger_entry_ids: BTreeMap::new(), label: None,
        cells: BTreeMap::new(), links: BTreeMap::new(),
    };
    let aliases = crate::catalog::shared::option_aliases::load_output_aliases(&mut *conn, table).await?;
    let mut overrides = super::value_overrides::records(conn, table, &[id]).await?
        .remove(&id).unwrap_or_default().into_iter()
        .map(|entry| (entry.column_id, entry.warning.into())).collect::<BTreeMap<_, StoredOverride>>();
    let mappings = load_table_column_mappings(&mut *conn, table, &[]).await.map_err(internal)?;
    {
        use crate::catalog::shared::{
            cell::Cell, row_data::{read_stored_row, stored_row_select},
        };
        let types = mappings.iter()
            .filter(|column| !common::system_column::is_internal_column(&column.physical_name))
            .map(|column| (column.physical_name.clone(), column.field_type.clone()))
            .collect::<std::collections::HashMap<_, _>>();
        let required = types.keys().cloned().collect();
        let selection = if types.is_empty() {
            "src.id".to_owned()
        } else {
            stored_row_select(conn, table, &required, &types, &mappings, "src.").await?
        };
        let Some(row) = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT src.row_revision, {selection} FROM {} src WHERE src.id = $1 AND NOT src.deleted", source.read_sql(),
        )))
        .bind(id).fetch_optional(&mut *conn).await.map_err(internal)? else { return Ok(None) };
        position.revision = row.try_get("row_revision").map_err(internal)?;
        let mut balances = read_stored_row(&row, &required, &types, &mappings)?;
        for column in &mappings {
            let name = &column.physical_name;
            let Some(cell) = balances.get(name) else { continue };
            let empty_currency = if matches!(cell, Cell::Empty) && column.field_type.is_money() {
                crate::column_types::row_currency::currency_on_row(
                    &row, &column.field_type, column.currency.as_deref(), &column.row_currency,
                )?
            } else {
                None
            };
            let label = match cell {
                Cell::Text(text) => aliases.get(&column.display_name).and_then(|options| options.get(text)).cloned(),
                _ => None,
            };
            position.cells.insert(name.clone(), CapturedCell {
                id: column.id, name: column.display_name.clone(), label,
                rounding: column.field_type.is_money().then(|| column.rounding.into()),
                link_key: edges.iter().find(|edge| &edge.column == name).map(|edge| edge.key.clone()),
                manual: overrides.remove(&column.id),
                field_type: column.field_type.clone(), value: cell.into(), empty_currency,
            });
        }
        let ledger_columns = crate::tables_data::ledger_position::ledger_column_names(conn, table, &mappings).await?;
        balances.retain(|name, _| ledger_columns.contains(name));
        if !balances.is_empty() {
            position.ledger_entry_ids = crate::ledgers::numeric::ledger::column_entry_ids(
                conn, source.schema_id, table, id, &balances,
            ).await?;
        }
    }
    use crate::catalog::shared::link_paths::{MAX_DEPTH, label_rows};
    let label_key = (id, 0);
    position.label = label_rows(
        conn, table, &[label_key], None, MAX_DEPTH - 1, crate::column_types::temporal::InstantText::Canonical,
    ).await?.remove(&label_key);
    Ok(Some(position))
}

async fn capture_links(
    conn: &mut PgConnection,
    table: i64,
    source: &TableSource,
    row: i64,
    path: &mut Traversal,
    edges: Vec<Edge>,
    cells: &BTreeMap<String, CapturedCell>,
) -> Result<Positions, Status> {
    // A live selection remembers the displayed source, without walking
    // through every order, customer and product reachable by its links.
    // Only its displayed labels and any copied link-valued terms need
    // frozen paths. A COPIED selection and holds retain complete paths.
    let mut edges = edges;
    let frozen_outputs = std::mem::take(&mut path.frozen_outputs);
    if path.display_only {
        edges.retain(|edge| edge.displayed || frozen_outputs.contains(&edge.key));
    }
    if edges.is_empty() { return Ok(Positions::new()) }
    let mut copied = frozen(conn, table, row).await?;
    let mut suspended = held(conn, table, row).await?;
    let ids = targets(conn, source, row, &edges).await?;
    let mut result = Positions::new();
    for (edge, (id, version)) in edges.iter().zip(ids) {
        let accepted = copied.remove(&edge.key);
        let Some(id) = id else { continue };
        let held = match edge.mode {
            LinkMode::Copied => accepted,
            LinkMode::Lookup => suspended.remove(&edge.key),
        };
        let position = if let Some(mut p) = held {
            if p.table != edge.target || p.id != id || (edge.mode == LinkMode::Copied && version != Some(p.revision)) {
                return Err(crate::error::data_loss("Mismatched frozen link"));
            }
            p.trim_cycles(path)?;
            p
        } else if edge.mode == LinkMode::Copied {
            return Err(crate::error::data_loss("Missing accepted COPIED source"));
        } else {
            let display_only = path.display_only;
            path.display_only &= !frozen_outputs.contains(&edge.key);
            let captured = capture(conn, edge.target, id, None, path).await?
                .ok_or_else(|| crate::error::data_loss("Missing live LOOKUP target"))?;
            path.display_only = display_only;
            captured
        };
        result.insert(edge.key.clone(), position);
    }
    // A refreshed output may have a different position from its parent.
    // Carry it with the copied row, using only outputs present at acceptance.
    for (key, mut pin) in copied {
        if edges.iter().any(|edge| {
            key.strip_prefix(&crate::catalog::shared::link_paths::field_position_key(&edge.key, ""))
                .is_some_and(|output| cells.contains_key(output))
        }) {
            pin.trim_cycles(path)?;
            result.insert(key, pin);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The content and digest the released server saved for this record.
    #[test]
    fn a_captured_record_keeps_its_saved_content_and_digest() {
        use crate::catalog::shared::cell::Cell;
        use common::{field_type::FieldType, money::MoneyRounding, proto::kompress::tables_data::ValueOverride};
        let cell = |id, name: &str, field_type, value: Cell| CapturedCell {
            id, name: name.into(), label: None, rounding: None, link_key: None, manual: None,
            field_type, value: (&value).into(), empty_currency: None,
        };
        let customers = || FieldType::Link("customers".into());
        let price = common::iso_money::money_from_strings("EUR", "10.5").unwrap();
        let record = LinkPosition {
            table: 1, table_name: "orders".into(), id: 5, revision: 9, captured_at: None,
            ledger_entry_ids: BTreeMap::from([("9".into(), Some(41))]),
            cells: BTreeMap::from([
                ("7".into(), CapturedCell {
                    link_key: Some("7_version".into()),
                    ..cell(70, "Buyer", customers(), Cell::Link { id: 7, revision: Some(3) })
                }),
                ("8".into(), cell(80, "Seller", customers(), Cell::Link { id: 8, revision: None })),
                ("9".into(), CapturedCell {
                    rounding: Some(MoneyRounding::HalfUp.into()),
                    manual: Some(ValueOverride {
                        column: "Price".into(), expected_value: "10.00".into(), actual_value: "10.50".into(),
                        overridden_at: "2026-12-31T08:00:00Z".into(), source: 1, overridden_by: None,
                    }.into()),
                    ..cell(90, "Price", FieldType::Money, Cell::Money(price))
                }),
            ]),
            label: Some(vec!["Order 5".into()]), links: Positions::new(),
        };
        let (content, digest) = state_content(&record).unwrap();
        assert_eq!(content.to_string(), concat!(
            r#"{"cells":{"7":{"field_type":"link(customers)","id":70,"link_key":"7_version","name":"Buyer","#,
            r#""value":{"kind":{"Link":{"id":7,"version":3}}}},"8":{"field_type":"link(customers)","id":80,"#,
            r#""name":"Seller","value":{"kind":{"Link":{"id":8,"version":null}}}},"9":{"field_type":"money","#,
            r#""id":90,"manual":{"actual_value":"10.50","column":"Price","expected_value":"10.00","#,
            r#""overridden_at":"2026-12-31T08:00:00Z","overridden_by":null,"source":1},"name":"Price","#,
            r#""rounding":"HalfUp","value":{"kind":{"Money":{"amount":"10.50","currency":"EUR"}}}}},"#,
            r#""label":["Order 5"],"ledger_entry_ids":{"9":41}}"#,
        ));
        assert_eq!(
            data_encoding::HEXLOWER.encode(&digest),
            "4051a34f1f08e494694a266a3a39a93320f08644db39668febb1818935ed46d5",
        );
        let read = decode_state(1, 5, content).unwrap();
        assert_eq!(read.cells, record.cells);
        assert_eq!((read.label, read.ledger_entry_ids), (record.label, record.ledger_entry_ids));
    }
}

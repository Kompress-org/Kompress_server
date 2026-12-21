//! A record generation and a ledger movement are independent coordinates.
//! Keep the movement at the edge that copied it, so two references to the
//! same generation can resolve to different balances. Row history embeds the
//! edge data, including any LOOKUPs suspended when that history was captured.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::table_definition::LinkMode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;

use crate::catalog::module_tables::table_spec::HistoryPolicy;
use crate::catalog::shared::{
    column_mapping::load_table_column_mappings,
    table_source::{self, TableSource, quote},
};
use crate::error::internal;
use crate::table_definition::lifecycle_policy::declared_ledger_projection_columns_in_tx;

pub(crate) type Positions = BTreeMap<String, LinkPosition>;

// Both recursion depth and breadth matter for graphs with shared targets.
// Refuse an oversized capture atomically instead of saving a partial result.
struct Traversal {
    ancestors: BTreeSet<(i64, i64)>,
    remaining: usize,
}

impl Traversal {
    fn new(table: i64, row: i64) -> Self {
        Self { ancestors: BTreeSet::from([(table, row)]), remaining: 4096 }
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
    pub field_type: common::field_type::FieldType,
    pub value: common::proto::kompress::common::CellValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<common::proto::kompress::tables_data::FieldState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    empty_currency: Option<String>,
}

impl CapturedCell {
    pub(crate) fn read(
        &self, column: &crate::catalog::shared::column_mapping::TableColumnMapping,
    ) -> Result<crate::catalog::shared::cell::Cell, Status> {
        if column.id != self.id || super::row_history::public_type(&column.field_type)
            != super::row_history::public_type(&self.field_type)
        {
            return Err(crate::error::data_loss("Captured field identity or kind has changed"));
        }
        crate::catalog::shared::cell::Cell::from_stored(
            self.value.clone(), &self.field_type, column.currency.as_deref().or_else(|| self.currency()),
            &column.display_name,
        )
    }

    pub(crate) fn currency(&self) -> Option<&str> {
        use common::proto::kompress::common::cell_value::Kind;
        match self.value.kind.as_ref()? {
            Kind::Money(amount) => Some(&amount.currency),
            Kind::Empty(_) => self.empty_currency.as_deref(),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct LinkPosition {
    pub table: i64,
    pub id: i64,
    pub version: i64,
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

    fn pins(&self, out: &mut BTreeSet<(i64, i64, i64)>) {
        out.insert((self.table, self.id, self.version));
        for position in self.links.values() {
            position.pins(out);
        }
    }
}

fn pins<'a>(positions: impl IntoIterator<Item = &'a LinkPosition>) -> Value {
    let mut keys = BTreeSet::new();
    for position in positions {
        position.pins(&mut keys);
    }
    Value::Array(keys.into_iter().map(|(table, id, version)| json!({
        "table": table, "id": id, "version": version,
    })).collect())
}

pub(super) struct Edge {
    pub(super) column: String,
    pub(super) key: String,
    pub(super) target: i64,
    pub(super) mode: LinkMode,
    pub(super) copied_values: bool,
    projected_from: Option<String>,
}

pub(super) async fn edges(conn: &mut PgConnection, table: i64) -> Result<Vec<Edge>, Status> {
    let rows: Vec<(String, String, i64, i16, bool, Option<String>)> = sqlx::query_as(
        "SELECT col.physical_name, link.version_column_name, link.linked_table_id, link.mode,
                EXISTS (SELECT 1 FROM table_definition_link_projections p
                        WHERE p.link_column_id = link.column_id AND p.mode = $2),
                parent.physical_name
         FROM table_definition_links link
         JOIN table_definition_columns col ON col.id = link.column_id
         LEFT JOIN table_definition_link_projections projected ON projected.output_column_id = link.column_id
         LEFT JOIN table_definition_columns parent ON parent.id = projected.link_column_id
         WHERE link.source_table_id = $1 ORDER BY link.linked_table_id, col.id",
    )
    .bind(table)
    .bind(LinkMode::Copied as i16)
    .fetch_all(conn)
    .await
    .map_err(internal)?;
    rows.into_iter().map(|(column, key, target, mode, copied_values, projected_from)| Ok(Edge {
        column, key, target, mode: crate::table_definition::models::parse_link_mode(mode)?, copied_values, projected_from,
    })).collect()
}

/// Only actual COPIED links participate in frozen row navigation. A live
/// LOOKUP may separately carry a COPIED output, without freezing that link.
pub(crate) async fn referenced_position(
    conn: &mut PgConnection,
    source_table: i64,
    source_row: i64,
    source_version: i64,
    version_column: &str,
) -> Result<Option<LinkPosition>, Status> {
    let position: Option<Value> = sqlx::query_scalar(
        "SELECT CASE WHEN $3::bigint > 0 THEN (
             SELECT snapshot -> '$link_positions' -> $4::text FROM table_row_versions
             WHERE table_definition_id = $1 AND source_row_id = $2 AND version_number = $3
         ) ELSE COALESCE((
             SELECT lookup_values -> '$link_positions' -> $4::text FROM table_row_lookup_suspensions
             WHERE table_definition_id = $1 AND row_id = $2
         ), (
             SELECT positions -> $4::text FROM table_row_link_positions p
             JOIN table_definition_links l ON l.source_table_id = p.table_definition_id
             WHERE p.table_definition_id = $1 AND p.row_id = $2
               AND l.version_column_name = $4 AND l.mode = $5
         )) END",
    )
    .bind(source_table).bind(source_row).bind(source_version).bind(version_column)
    .bind(LinkMode::Copied as i16)
    .fetch_one(conn).await.map_err(internal)?;
    position.map(serde_json::from_value).transpose().map_err(internal)
}

pub(crate) async fn stored(conn: &mut PgConnection, table: i64, row: i64) -> Result<Positions, Status> {
    let positions = sqlx::query_scalar::<_, sqlx::types::Json<Positions>>(
        "SELECT positions FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = $2",
    )
    .bind(table).bind(row).fetch_optional(conn).await.map_err(internal)?;
    Ok(positions.map(|v| v.0).unwrap_or_default())
}

pub(super) async fn store(conn: &mut PgConnection, table: i64, row: i64, positions: Positions) -> Result<(), Status> {
    if positions.is_empty() {
        sqlx::query("DELETE FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = $2")
            .bind(table).bind(row).execute(conn).await.map_err(internal)?;
        return Ok(());
    }
    // Ordinary direct references are already indexed by their link column.
    let nested = pins(positions.values().flat_map(|p| p.links.values()));
    sqlx::query(
        "INSERT INTO table_row_link_positions (table_definition_id, row_id, positions, nested_pins)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (table_definition_id, row_id) DO UPDATE
         SET positions = EXCLUDED.positions, nested_pins = EXCLUDED.nested_pins",
    )
    .bind(table).bind(row).bind(sqlx::types::Json(positions)).bind(nested)
    .execute(conn).await.map_err(internal)?;
    Ok(())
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
    reviewed_link_ids: &std::collections::HashMap<&str, i64>,
    changed: &mut Vec<String>,
) -> Result<(), Status> {
    let positions = stored(conn, table, row).await?;
    for edge in edges(conn, table).await? {
        let Some(&id) = reviewed_link_ids.get(edge.column.as_str()) else { continue };
        if changed.contains(&edge.column) || changed.contains(&edge.key)
            || !(edge.mode == LinkMode::Copied || edge.copied_values)
        {
            continue;
        }
        if before.get(&edge.column).and_then(|cell| cell.link_id()) != Some(id) { continue }
        let prefix = crate::catalog::shared::link_paths::field_position_key(&edge.key, "");
        if positions.keys().any(|key| key.starts_with(&prefix))
            || positions.get(&edge.key) != latest(conn, table, row, edge.target, id).await?.as_ref()
        {
            changed.push(edge.column);
        }
    }
    Ok(())
}

/// Run while the new/edited row is locked, before its ledger effects are
/// posted. A full save of the same link must not silently refresh its price.
pub(super) async fn after_write(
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
    edges.retain(|edge| edge.mode == LinkMode::Copied || edge.copied_values);
    if edges.is_empty() { return Ok(()) }
    let mut positions = stored(conn, table, row).await?;
    for edge in &edges {
        let prefix = crate::catalog::shared::link_paths::field_position_key(&edge.key, "");
        positions.retain(|name, _| !name.starts_with(&prefix));
        positions.remove(&edge.key);
    }
    if changed.is_some() && edges.iter().any(|edge| edge.projected_from.is_some()) {
        // Re-evaluate virtual target ids without the old source's pins.
        store(conn, table, row, positions.clone()).await?;
    }
    let ids = targets(conn, source, row, &edges).await?;
    let mut path = Traversal::new(table, row);
    for (edge, (id, version)) in edges.into_iter().zip(ids) {
        if let Some(id) = id
            && let Some(position) = capture(conn, edge.target, id, version, &mut path).await?
        {
            positions.insert(edge.key, position);
        }
    }
    store(conn, table, row, positions).await
}

/// A duplicate may retain a previous price and position. Never attach a
/// previous owner's balance to a remapped owner in the new tree.
pub(crate) async fn copy_unchanged(
    tx: &mut Transaction<'_, Postgres>,
    source_table: i64,
    old_id: i64,
    old_version: i64,
    new_id: i64,
) -> Result<(), Status> {
    let old = if old_version == 0 {
        stored(tx, source_table, old_id).await?
    } else {
        sqlx::query_scalar::<_, Option<sqlx::types::Json<Positions>>>(
            "SELECT COALESCE(snapshot -> '$link_positions', '{}'::jsonb)
                 || COALESCE(snapshot -> '$copied_positions', '{}'::jsonb) FROM table_row_versions
             WHERE table_definition_id = $1 AND source_row_id = $2 AND version_number = $3",
        )
        .bind(source_table).bind(old_id).bind(old_version)
        .fetch_one(&mut **tx).await.map_err(internal)?.map(|v| v.0).unwrap_or_default()
    };
    if old.is_empty() {
        return Ok(());
    }
    let mut new = stored(tx, source_table, new_id).await?;
    for (key, previous) in &old {
        if let Some(current) = new.get_mut(key)
            && (previous.table, previous.id, previous.version) == (current.table, current.id, current.version)
        {
            *current = previous.clone();
            let prefix = crate::catalog::shared::link_paths::field_position_key(key, "");
            new.extend(old.iter().filter(|(k, _)| k.starts_with(&prefix))
                .map(|(k, p)| (k.clone(), p.clone())));
        }
    }
    store(tx, source_table, new_id, new).await
}

pub(super) async fn latest(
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
    if source.history() != HistoryPolicy::ManagedVersions {
        return Ok(None);
    }
    let version = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT version FROM {} WHERE id = $1 AND NOT deleted AND {} FOR SHARE",
        source.physical_relation(), source.scope_predicate(),
    )))
    .bind(id).fetch_optional(&mut *conn).await.map_err(internal)?;
    if let Some(requested) = requested.filter(|v| Some(*v) != version) {
        // A duplicate or an inherited projection can name a saved version.
        // Never capture the live balance of a different generation.
        let saved = sqlx::query_scalar::<_, Value>(
            "SELECT snapshot FROM table_row_versions
             WHERE table_definition_id = $1 AND source_row_id = $2 AND version_number = $3",
        )
        .bind(table).bind(id).bind(requested).fetch_optional(conn).await.map_err(internal)?;
        let Some(saved) = saved else { return Ok(None) };
        let ledger_entry_ids = saved.get("$ledger_entry_ids").cloned()
            .map(serde_json::from_value).transpose().map_err(internal)?.unwrap_or_default();
        let links = saved.get("$link_positions").cloned()
            .map(serde_json::from_value).transpose().map_err(internal)?.unwrap_or_default();
        return Ok(Some(LinkPosition {
            table, id, version: requested, ledger_entry_ids, links, label: None,
            cells: BTreeMap::new(),
        }));
    }
    let Some(version) = version else { return Ok(None) };
    let mut position = LinkPosition {
        table, id, version, ledger_entry_ids: BTreeMap::new(), label: None,
        cells: BTreeMap::new(), links: BTreeMap::new(),
    };
    if !path.ancestors.insert((table, id)) {
        return Ok(Some(position));
    }
    // A ledger update can affect computed columns too. A nested LOOKUP
    // projection can also drift while its owner stays on the same version.
    let mut fields = declared_ledger_projection_columns_in_tx(conn, table).await?;
    let projections: Vec<String> = sqlx::query_scalar(
        "SELECT col.physical_name FROM table_definition_link_projections p
         JOIN table_definition_columns col ON col.id = p.output_column_id
         WHERE col.table_definition_id = $1",
    )
    .bind(table).fetch_all(&mut *conn).await.map_err(internal)?;
    fields.extend(projections);
    // A linked payment can change a live total without changing the source
    // generation. Freeze the value and state on this edge at acceptance.
    let calculated = if crate::table_script::live::is_live(conn, table, None).await? {
        let mut nested = sqlx::Connection::begin(&mut *conn).await.map_err(internal)?;
        let read = crate::table_script::live::current(&mut nested, table, id).await?;
        nested.commit().await.map_err(internal)?;
        fields.extend(read.values.keys().cloned());
        read
    } else {
        crate::table_script::live::Read {
            values: crate::catalog::shared::row_data::PhysicalRow::from_storage(Default::default()),
            states: crate::table_script::waiting::load(conn, table, id).await?,
        }
    };
    fields.extend(calculated.states.keys().cloned());
    if !fields.is_empty() {
        let mappings = load_table_column_mappings(&mut *conn, table, &[]).await.map_err(internal)?;
        use crate::catalog::shared::{
            cell::Cell, row_data::{read_stored_row, stored_row_select},
        };
        let types = mappings.iter().filter(|column| fields.contains(&column.physical_name))
            .map(|column| (column.physical_name.clone(), column.field_type.clone()))
            .collect::<std::collections::HashMap<_, _>>();
        let required = types.keys().cloned().collect();
        let (selection, _) = stored_row_select(conn, table, &required, &types, &mappings, "src.").await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {selection} FROM {} src WHERE src.id = $1", source.read_sql(),
        )))
        .bind(id).fetch_one(&mut *conn).await.map_err(internal)?;
        let mut balances = read_stored_row(&row, &required, &types, &mappings)?;
        for column in &mappings {
            let name = &column.physical_name;
            let Some(cell) = calculated.values.get(name).or_else(|| balances.get(name)) else { continue };
            let state = calculated.states.get(name).cloned();
            if let Some(state) = state.as_ref()
                && state.state == common::proto::kompress::tables_data::ValueState::Invalid as i32
            {
                return Err(crate::table_script::waiting::blocked(state));
            }
            let cell = if state.is_some() { &Cell::Empty } else { cell };
            let empty_currency = if matches!(cell, Cell::Empty) && column.row_currency.is_row_money() {
                crate::column_types::row_currency::currency_on_row(
                    &row, &column.field_type, column.currency.as_deref(), &column.row_currency,
                )?
            } else {
                None
            };
            position.cells.insert(name.clone(), CapturedCell {
                id: column.id, field_type: column.field_type.clone(), value: cell.to_proto(), state, empty_currency,
            });
        }
        let ledger_columns = super::row_versioning::ledger_column_names(conn, table, &mappings).await?;
        balances.retain(|name, _| ledger_columns.contains(name));
        if !balances.is_empty() {
            position.ledger_entry_ids = crate::ledgers::numeric::ledger::column_entry_ids(
                conn, source.schema_id, table, id, &balances,
            ).await?;
        }
    }
    position.links = Box::pin(capture_links(conn, table, &source, id, path)).await?;
    if !position.links.is_empty() || !position.cells.is_empty() {
        use crate::catalog::shared::link_paths::{MAX_DEPTH, label_rows};
        position.label = label_rows(
            conn, table, &[(id, 0)], None, MAX_DEPTH - 1, crate::column_types::temporal::InstantText::Canonical,
        ).await?.remove(&(id, 0));
    }
    path.ancestors.remove(&(table, id));
    Ok(Some(position))
}

async fn capture_links(
    conn: &mut PgConnection,
    table: i64,
    source: &TableSource,
    row: i64,
    path: &mut Traversal,
) -> Result<Positions, Status> {
    let edges = edges(conn, table).await?;
    if edges.is_empty() {
        return Ok(Positions::new());
    }
    let mut copied = stored(conn, table, row).await?;
    let mut suspended = sqlx::query_scalar::<_, Option<sqlx::types::Json<Positions>>>(
        "SELECT lookup_values -> '$link_positions' FROM table_row_lookup_suspensions
         WHERE table_definition_id = $1 AND row_id = $2",
    )
    .bind(table).bind(row).fetch_optional(&mut *conn).await.map_err(internal)?
    .flatten().map(|v| v.0).unwrap_or_default();
    let ids = targets(conn, source, row, &edges).await?;
    let mut result = Positions::new();
    for (edge, (id, version)) in edges.into_iter().zip(ids) {
        let Some(id) = id else { continue };
        let held = match edge.mode {
            LinkMode::Copied => copied.remove(&edge.key),
            LinkMode::Lookup => suspended.remove(&edge.key),
        };
        let position = if let Some(mut p) = held.filter(|p| p.table == edge.target && p.id == id) {
            p.trim_cycles(path)?;
            Some(p)
        } else {
            let at = if edge.mode == LinkMode::Copied { version } else { None };
            capture(conn, edge.target, id, at, path).await?
        };
        if let Some(position) = position {
            result.insert(edge.key, position);
        }
    }
    Ok(result)
}

/// Resolve each LOOKUP at snapshot time. Its physical version column may
/// still name the generation at insertion for a separate COPIED projection.
pub(super) async fn snapshot(
    conn: &mut PgConnection,
    table: i64,
    source: &TableSource,
    row: i64,
    snapshot: &mut Value,
) -> Result<(), Status> {
    let mut path = Traversal::new(table, row);
    let links = capture_links(conn, table, source, row, &mut path).await?;
    if !links.is_empty() {
        for (key, position) in &links {
            snapshot[key] = json!(position.version);
        }
        // Store a second coordinate only for a mixed LOOKUP with an
        // earlier COPIED term. Ordinary COPIED links already match links.
        let mut copied = stored(conn, table, row).await?;
        copied.retain(|key, position| links.get(key) != Some(&*position));
        if !copied.is_empty() {
            snapshot["$copied_positions"] = serde_json::to_value(&copied).map_err(internal)?;
        }
        snapshot["$link_positions"] = serde_json::to_value(&links).map_err(internal)?;
        snapshot["$link_pins"] = pins(links.values().chain(copied.values()));
    }
    Ok(())
}

pub(crate) async fn suspend(
    conn: &mut PgConnection,
    owner_table: i64,
    owner_row: i64,
    version_column: &str,
    target: i64,
    id: i64,
    version: i64,
    fields: &mut Value,
) -> Result<(), Status> {
    let mut path = Traversal::new(owner_table, owner_row);
    if let Some(position) = capture(conn, target, id, Some(version), &mut path).await? {
        fields["$link_positions"][version_column] = serde_json::to_value(&position).map_err(internal)?;
        let nested = pins(position.links.values());
        if let Value::Array(values) = nested {
            fields["$pins"].as_array_mut().expect("lookup pins").extend(values);
        }
    }
    Ok(())
}

/// Saving an owner advances its generation even when only a sibling was
/// edited. In that case the same child can still be reused. Compare the
/// whole child (including recursively captured pins), then verify the owner
/// has exactly the same data. Never rewrite a saved edge.
pub(super) async fn unchanged_owned_child(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
    version: i64,
    snapshot: &Value,
) -> Result<bool, Status> {
    if version <= 1 || snapshot.get("$link_positions").is_none() {
        return Ok(false);
    }
    let previous: Option<(String, Value)> = sqlx::query_as(
        "SELECT link.version_column_name, saved.snapshot
         FROM table_row_versions saved
         JOIN table_definitions child ON child.id = saved.table_definition_id
         JOIN table_definition_columns col ON col.table_definition_id = child.id
             AND col.physical_name = child.lifecycle_policy ->> 'owner_link_column'
         JOIN table_definition_links link ON link.column_id = col.id
         WHERE saved.table_definition_id = $1 AND saved.source_row_id = $2
           AND saved.version_number = $3 AND link.mode = $4",
    )
    .bind(table).bind(row).bind(version - 1).bind(LinkMode::Lookup as i16)
    .fetch_optional(&mut *conn).await.map_err(internal)?;
    let Some((key, prior)) = previous else { return Ok(false) };
    let mut comparable = snapshot.clone();
    comparable["version"] = prior["version"].clone();
    comparable["row_revision"] = prior["row_revision"].clone();
    comparable[&key] = prior[&key].clone();
    // Pins are an index derived from the two position maps, both of which
    // are compared in their entirety.
    comparable["$link_pins"] = prior["$link_pins"].clone();
    let mut current = &mut comparable["$link_positions"][&key];
    let mut saved = &prior["$link_positions"][&key];
    loop {
        let (Some(owner), Some(id), Some(previous), Some(now)) = (
            saved["table"].as_i64(), saved["id"].as_i64(), saved["version"].as_i64(), current["version"].as_i64(),
        ) else { return Ok(false) };
        if previous != now {
            let source = table_source::load(&mut *conn, owner).await?;
            let relation = source.physical_relation();
            // Compare actual catalog fields only. System fields, such as a
            // row's lock state, are intentionally absent in saved records.
            let equal: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT EXISTS (
                    SELECT 1 FROM table_row_versions saved
                    JOIN {relation} live ON live.id = saved.source_row_id
                    WHERE saved.table_definition_id = $1 AND saved.source_row_id = $2
                      AND saved.version_number = $3 AND live.version = $4
                      AND NOT EXISTS (
                          SELECT 1 FROM table_definition_columns col
                          WHERE col.table_definition_id = $1 AND col.child_link_column_id IS NULL
                            AND (to_jsonb(live) -> col.physical_name IS DISTINCT FROM
                                 to_jsonb(jsonb_populate_record(NULL::{relation}, saved.snapshot)) -> col.physical_name
                              OR COALESCE((saved.snapshot -> '$manual' ->> col.physical_name)::boolean, FALSE)
                                 IS DISTINCT FROM EXISTS (
                                     SELECT 1 FROM table_row_value_overrides entry
                                     WHERE entry.table_definition_id = $1 AND entry.row_id = $2
                                       AND entry.target_column = col.physical_name
                                 ))
                      )
                 )",
            )))
            .bind(owner).bind(id).bind(previous).bind(now)
            .fetch_one(&mut *conn).await.map_err(internal)?;
            if !equal {
                return Ok(false);
            }
            current["version"] = json!(previous);
        }
        let parent: Option<String> = sqlx::query_scalar(
            "SELECT link.version_column_name FROM table_definitions child
             JOIN table_definition_columns col ON col.table_definition_id = child.id
                 AND col.physical_name = child.lifecycle_policy ->> 'owner_link_column'
             JOIN table_definition_links link ON link.column_id = col.id
             WHERE child.id = $1 AND link.mode = $2",
        )
        .bind(owner).bind(LinkMode::Lookup as i16)
        .fetch_optional(&mut *conn).await.map_err(internal)?;
        let Some(parent) = parent else { break };
        let Some(next) = current["links"].get_mut(&parent) else { break };
        current = next;
        saved = &saved["links"][&parent];
    }
    Ok(comparable == prior)
}

/// Pre-change preservation may advance the destination owner after the
/// original field values have been validated. Resolve the generation in the
/// INSERT/UPDATE itself, using the owner already locked by guard_write_owners.
pub(super) struct OwnerVersion {
    key: String,
    generation: i64,
    current: String,
}

pub(super) async fn owner_version(
    conn: &mut PgConnection,
    table: i64,
    owner: Option<&str>,
    owners: Option<&crate::tables_data::row_locks::OwnerChain>,
    values: &crate::catalog::shared::row_data::PhysicalRow<crate::catalog::shared::cell::Cell>,
    previous: Option<&crate::catalog::shared::row_data::PhysicalRow<crate::catalog::shared::cell::Cell>>,
) -> Result<Option<OwnerVersion>, Status> {
    let (Some(column), Some(level)) = (owner, owners.and_then(|chain| chain.levels.first())) else {
        return Ok(None);
    };
    let Some(id) = values.get(column).and_then(crate::tables_data::row_locks::linked_row_id) else { return Ok(None) };
    if previous.and_then(|row| row.get(column)).and_then(crate::tables_data::row_locks::linked_row_id) == Some(id) {
        return Ok(None);
    }
    let target = level.rows.iter().find(|row| row.id == id)
        .ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?;
    let key: String = sqlx::query_scalar(
        "SELECT l.version_column_name FROM table_definition_links l
         JOIN table_definition_columns col ON col.id = l.column_id
         WHERE l.source_table_id = $1 AND col.physical_name = $2",
    )
    .bind(table).bind(column).fetch_one(conn).await.map_err(internal)?;
    Ok(Some(OwnerVersion {
        key,
        generation: target.version,
        current: format!("(SELECT version FROM {} WHERE id = {id} AND {})",
            level.source.physical_relation(), level.source.scope_predicate()),
    }))
}

pub(super) fn version_parameter(
    owner: Option<&OwnerVersion>,
    key: &str,
    version: Option<i64>,
    parameter: usize,
) -> String {
    if let Some(owner) = owner.filter(|v| v.key == key && Some(v.generation) == version) {
        return format!("COALESCE({}, ${parameter}::bigint)", owner.current);
    }
    format!("${parameter}")
}

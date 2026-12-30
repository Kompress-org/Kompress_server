//! Every saved link carries a baseline. COPIED reads it, LOOKUP reads live
//! values until suspended. An explicit history capture resolves live LOOKUPs
//! without replacing the accepted baselines on the working row.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::table_definition::LinkMode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;

use crate::catalog::shared::{
    column_mapping::load_table_column_mappings,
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
}

impl Traversal {
    fn new(table: i64, row: i64) -> Self {
        Self { ancestors: BTreeSet::from([(table, row)]), remaining: 4096, live_lookup: false }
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
    pub rounding: Option<common::money::MoneyRounding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manual: Option<common::proto::kompress::tables_data::ValueOverride>,
    pub field_type: common::field_type::FieldType,
    pub value: common::proto::kompress::common::CellValue,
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
    pub(super) copied_values: bool,
    pub(super) is_owner: bool,
    projected_from: Option<String>,
    source_key: Option<String>,
}

pub(super) async fn edges(conn: &mut PgConnection, table: i64) -> Result<Vec<Edge>, Status> {
    let rows: Vec<(String, String, i64, i16, bool, bool, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT col.physical_name, link.version_column_name, link.linked_table_id, link.mode,
                EXISTS (SELECT 1 FROM table_definition_link_projections p
                        WHERE p.link_column_id = link.column_id AND p.mode = $2),
                col.physical_name IS NOT DISTINCT FROM src.lifecycle_policy ->> 'owner_link_column',
                parent.physical_name, origin.version_column_name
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
    rows.into_iter().map(|(column, key, target, mode, copied_values, is_owner, projected_from, source_key)| Ok(Edge {
        column, key, target, mode: crate::table_definition::models::parse_link_mode(mode)?, copied_values, is_owner, projected_from, source_key,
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
                && !matches!(cell, Cell::Link { version: Some(_), .. })
            {
                return Ok(None);
            }
            position = referenced_position(conn, parent.target, id, key).await?;
        }
    }
    Ok(position)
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
        "SELECT COALESCE((
             SELECT lookup_values -> '$link_positions' -> $3::text FROM table_row_lookup_suspensions
             WHERE table_definition_id = $1 AND row_id = $2
         ), (
             SELECT positions -> $3::text FROM table_row_link_positions p
             JOIN table_definition_links l ON l.source_table_id = p.table_definition_id
             WHERE p.table_definition_id = $1 AND p.row_id = $2
               AND l.version_column_name = $3 AND l.mode = $4
         ))",
    )
    .bind(source_table).bind(source_row).bind(version_column)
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

pub(super) async fn store(conn: &mut PgConnection, table: i64, row: i64, mut positions: Positions) -> Result<(), Status> {
    if positions.is_empty() {
        sqlx::query("DELETE FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = $2")
            .bind(table).bind(row).execute(conn).await.map_err(internal)?;
        return Ok(());
    }
    // Stamp only the newly accepted positions. A nested live position was
    // resolved at the same instant, while nested copies keep their own time.
    let now = jiff::Timestamp::now();
    for position in positions.values_mut() {
        position.captured_at.get_or_insert(now);
    }
    sqlx::query(
        "INSERT INTO table_row_link_positions (table_definition_id, row_id, positions)
         VALUES ($1, $2, $3)
         ON CONFLICT (table_definition_id, row_id) DO UPDATE SET positions = EXCLUDED.positions",
    )
    .bind(table).bind(row).bind(sqlx::types::Json(positions))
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
    accepted_link_ids: &std::collections::HashMap<&str, i64>,
    changed: &mut Vec<String>,
) -> Result<(), Status> {
    let positions = stored(conn, table, row).await?;
    for edge in edges(conn, table).await? {
        let Some(&id) = accepted_link_ids.get(edge.column.as_str()) else { continue };
        if changed.contains(&edge.column) || changed.contains(&edge.key) {
            continue;
        }
        if before.get(&edge.column).and_then(|cell| cell.link_id()) != Some(id) { continue }
        let prefix = crate::catalog::shared::link_paths::field_position_key(&edge.key, "");
        let previous = positions.get(&edge.key);
        let mut current = if edge.is_owner && edge.mode == LinkMode::Lookup {
            if !edge.copied_values { continue }
            let mut current = latest(conn, table, row, edge.target, id).await?;
            if let Some(position) = &mut current {
                owner_fields(conn, table, &edge, position).await?;
            }
            current
        } else {
            latest(conn, table, row, edge.target, id).await?
        };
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
            if edge.is_owner && edge.mode == LinkMode::Lookup && !edge.copied_values {
                continue;
            }
            path.live_lookup = edge.mode == LinkMode::Lookup && !edge.copied_values;
            if let Some(mut position) = capture(conn, edge.target, id, version, &mut path).await? {
                if edge.is_owner && edge.mode == LinkMode::Lookup {
                    owner_fields(conn, table, &edge, &mut position).await?;
                }
                positions.insert(edge.key, position);
            }
        }
    }
    store(conn, table, row, positions).await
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
             saved.positions #> ARRAY[parent.version_column_name, 'links', origin.version_column_name])
         FROM table_definition_columns col
         JOIN table_definition_link_projections p ON p.output_column_id = col.id
         JOIN table_definition_links child ON child.column_id = col.id
         JOIN table_definition_links parent ON parent.column_id = p.link_column_id
         JOIN table_definition_links origin ON origin.column_id = p.source_column_id
         WHERE saved.table_definition_id = $1 AND col.table_definition_id = $1 AND col.display_name = $2
           AND NOT (saved.positions ? child.version_column_name)
           AND saved.positions #> ARRAY[parent.version_column_name, 'links', origin.version_column_name] IS NOT NULL",
    )
    .bind(table).bind(output).execute(conn).await.map_err(internal)?;
    Ok(())
}

// A live owner is already reached by its id. Only materialize the terms
// the line actually copies, so adding lines never replicates the header.
async fn owner_fields(
    conn: &mut PgConnection,
    table: i64,
    edge: &Edge,
    position: &mut LinkPosition,
) -> Result<(), Status> {
    let columns: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT src.physical_name, nested.version_column_name
         FROM table_definition_links l
         JOIN table_definition_link_projections p ON p.link_column_id = l.column_id
         JOIN table_definition_columns src ON src.id = p.source_column_id
         LEFT JOIN table_definition_links nested ON nested.column_id = src.id
         WHERE l.source_table_id = $1 AND l.version_column_name = $2 AND p.mode = $3",
    )
    .bind(table).bind(&edge.key).bind(LinkMode::Copied as i16)
    .fetch_all(conn).await.map_err(internal)?;
    position.label = None;
    position.cells.retain(|name, _| columns.iter().any(|(column, _)| column == name));
    position.ledger_entry_ids.retain(|name, _| position.cells.contains_key(name));
    position.links.retain(|name, _| columns.iter().any(|(_, key)| key.as_ref() == Some(name)));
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
    let Some(revision) = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} src WHERE id = $1 AND NOT deleted", source.read_sql(),
    )))
    .bind(id).fetch_optional(&mut *conn).await.map_err(internal)? else { return Ok(None) };
    // Duplication restores the original accepted position from the source
    // record in copy_unchanged. Never substitute a later revision for it.
    if requested.is_some_and(|expected| expected != revision) { return Ok(None) }
    let mut position = LinkPosition {
        table, table_name: source.relation.clone(), id, revision, captured_at: None, ledger_entry_ids: BTreeMap::new(), label: None,
        cells: BTreeMap::new(), links: BTreeMap::new(),
    };
    let recurse = path.ancestors.insert((table, id));
    let edges = edges(conn, table).await?;
    let aliases = crate::catalog::shared::option_aliases::load_output_aliases(&mut *conn, table).await?;
    let mut overrides = super::value_overrides::records(conn, table, &[id]).await?
        .remove(&id).unwrap_or_default().into_iter()
        .map(|entry| (entry.column_id, entry.warning)).collect::<BTreeMap<_, _>>();
    let mappings = load_table_column_mappings(&mut *conn, table, &[]).await.map_err(internal)?;
    {
        use crate::catalog::shared::{
            cell::Cell, row_data::{read_stored_row, stored_row_select},
        };
        let types = mappings.iter()
            .map(|column| (column.physical_name.clone(), column.field_type.clone()))
            .collect::<std::collections::HashMap<_, _>>();
        let required = types.keys().cloned().collect();
        let selection = if types.is_empty() {
            "src.id".to_owned()
        } else {
            stored_row_select(conn, table, &required, &types, &mappings, "src.").await?
        };
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {selection} FROM {} src WHERE src.id = $1", source.read_sql(),
        )))
        .bind(id).fetch_one(&mut *conn).await.map_err(internal)?;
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
                rounding: column.field_type.is_money().then_some(column.rounding),
                link_key: edges.iter().find(|edge| &edge.column == name).map(|edge| edge.key.clone()),
                manual: overrides.remove(&column.id),
                field_type: column.field_type.clone(), value: cell.to_proto(), empty_currency,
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
    if recurse {
        position.links = Box::pin(capture_links(conn, table, &source, id, path, edges, &position.cells)).await?;
        path.ancestors.remove(&(table, id));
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
    for (edge, (id, version)) in edges.iter().zip(ids) {
        let accepted = copied.remove(&edge.key);
        let Some(id) = id else { continue };
        let held = match edge.mode {
            LinkMode::Copied => accepted,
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
            result.insert(edge.key.clone(), position);
        }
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

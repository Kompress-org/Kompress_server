//! A COPIED term defaults to its link's position. A selective refresh stores
//! an exception for that physical output only. The client can select actions,
//! never supply the underlying values, version numbers or ledger coordinates.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::{
    CopiedField, CopiedFieldAction, CopiedFieldsRequest, CopiedFieldsResponse,
    DuplicateValueChange, PutTableDataRequest, RefreshedSource, RestoreCopy,
};
use prost::Message;
use serde_json::Value;
use sqlx::{PgConnection, PgPool};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use super::link_positions::{self, LinkPosition, Positions};
use super::link_projections::{self, LinkWrites, ProjectionWrite, StoredCopy};
use super::{ledger_review, put_table_data, row_history};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::link_paths::field_position_key;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::table_resolution::{require_data_scope, resolve_visible_table};
use crate::catalog::shared::table_source::TableSource;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::tables_data::grpc::UserTablePreferences;
use crate::tables_data::write_transaction;

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-copied-fields-stale")
}

fn unsupported() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-copied-fields-unsupported")
}

#[derive(sqlx::FromRow)]
pub(super) struct Term {
    output: String,
    pub(super) output_id: i64,
    source_column: String,
    pub(super) link: String,
    key: String,
    target: i64,
    target_name: String,
    overridable: bool,
    nested_key: Option<String>,
}

impl Term {
    fn pin(&self) -> String {
        field_position_key(&self.key, &self.output)
    }

    fn position<'a>(&self, positions: &'a Positions) -> Option<&'a LinkPosition> {
        positions.get(&self.pin()).or_else(|| positions.get(&self.key))
    }

    // One refreshed price must not pin the stock, address or unrelated
    // nested links that happen to be present on the same product.
    fn own_position(&self, position: &LinkPosition) -> LinkPosition {
        let mut own = position.clone();
        let name = &self.source_column;
        own.ledger_entry_ids.retain(|key, _| key == name);
        own.cells.retain(|key, _| key == name);
        own.links.retain(|key, _| Some(key) == self.nested_key.as_ref());
        own.label = None;
        own.captured_at = None;
        own
    }
}

pub(super) async fn terms(conn: &mut PgConnection, table: i64) -> Result<Vec<Term>, Status> {
    sqlx::query_as(
        "SELECT output.physical_name AS output, output.id AS output_id,
                src.physical_name AS source_column, parent.physical_name AS link,
                l.version_column_name AS key, l.linked_table_id AS target,
                target.table_name AS target_name, p.overridable,
                nested.version_column_name AS nested_key
         FROM table_definition_link_projections p
         JOIN table_definition_columns output ON output.id = p.output_column_id
         JOIN table_definition_columns src ON src.id = p.source_column_id
         JOIN table_definition_columns parent ON parent.id = p.link_column_id
         JOIN table_definition_links l ON l.column_id = parent.id
         JOIN table_definitions target ON target.id = l.linked_table_id AND NOT target.deleted
         LEFT JOIN table_definition_links nested ON nested.column_id = src.id
         WHERE output.table_definition_id = $1 AND p.mode = $2
         ORDER BY output.ordinal, output.id",
    ).bind(table).bind(LinkMode::Copied as i16).fetch_all(conn).await.map_err(internal)
}

pub(crate) struct SourcePosition {
    pub target: crate::catalog::shared::table_resolution::ResolvedTable,
    pub column: String,
    pub position: LinkPosition,
}

/// Read the same independently refreshed position as the copied-fields preview.
/// Public aliases and the receipt revision are the only client input. The
/// receipt's saved target, generation and movement come from its own pin.
pub(crate) async fn source_position(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    role: &str,
    origin: &common::proto::kompress::tables_data::GetTableDataVersionRequest,
    copied: &common::proto::kompress::tables_data::CopiedFieldOrigin,
) -> Result<SourcePosition, Status> {
    let table = super::ledger_correction::Table::for_review(
        tx, role, &origin.profile_name, &origin.table_name,
    ).await?;
    let names = ColumnNames::from_mappings(&table.columns)?;
    let output = names.physical(&copied.column)?;
    let term = terms(tx, table.id).await?.into_iter()
        .find(|term| term.output == output).ok_or_else(unsupported)?;
    let before = table.read(tx, origin.id).await?;
    if before.revision != copied.expected_revision { return Err(stale()) }
    let id = before.values.get(&term.link).and_then(Cell::link_id).ok_or_else(stale)?;
    let positions = link_positions::stored(tx, table.id, origin.id).await?;
    let position = term.position(&positions).filter(|p| {
        p.table == term.target && p.id == id && p.version > 0
    }).ok_or_else(stale)?;
    let target = resolve_visible_table(&mut **tx, &origin.profile_name, &term.target_name).await?;
    if target.table_definition_id != position.table { return Err(stale()) }
    rbac::authorize_catalogue_on(tx, role, position.table, action::READ).await?;
    Ok(SourcePosition {
        target, position: term.own_position(position), column: term.source_column,
    })
}

struct Replacement {
    target: Option<i64>,
    copied: Cell,
    overridable: bool,
    manual: Option<Cell>,
}

pub(super) type RestoreSources = BTreeMap<String, (Option<RestoreCopy>, Option<RestoreCopy>)>;

fn source_details(
    position: &LinkPosition,
    column: &str,
    output: &TableColumnMapping,
    override_value: Option<&Cell>,
    copied: Option<&Cell>,
) -> RestoreCopy {
    let overridden = override_value.is_some();
    RestoreCopy {
        id: position.id,
        version: position.revision,
        entry_id: position.ledger_entry_ids.get(column).copied().flatten(),
        overridden,
        underlying_value: if overridden { copied.map(|value| output.preview_value(value)) } else { None },
        from_recreated_owner: false,
    }
}

#[derive(Default)]
pub(super) struct Plan {
    pub(super) sources: RestoreSources,
    pub(super) changed: BTreeSet<String>,
    replacements: BTreeMap<String, Replacement>,
    retained: BTreeMap<String, Option<StoredCopy>>,
    // Physical link versions only change on restore, never on a field refresh.
    roots: BTreeMap<String, (String, Option<i64>, Option<i64>)>,
    pub(super) positions: BTreeMap<String, Option<LinkPosition>>,
    remapped_outputs: BTreeSet<String>,
    remapped_owner: Option<(String, i64)>,
}

impl Plan {
    /// A newly recreated parent has its own identity and generation. Let the
    /// insert resolve that edge, while retaining the historical manual values.
    pub(super) fn remap_owner(&mut self, owner: &str, id: i64, fields: &[Term]) {
        if let Some((key, _, _)) = self.roots.remove(owner) {
            self.positions.remove(&key);
            self.remapped_owner = Some((key, id));
            self.sources.remove(owner);
        }
        for field in fields.iter().filter(|term| term.link == owner) {
            self.positions.remove(&field.pin());
            if let Some((_, Some(source))) = self.sources.get_mut(&field.output) {
                source.from_recreated_owner = true;
            }
            if let Some(replacement) = self.replacements.get_mut(&field.output) {
                replacement.target = Some(id);
                self.remapped_outputs.insert(field.output.clone());
            }
        }
    }

    pub(super) fn prepare(
        &self,
        writes: &mut LinkWrites,
        data: &PhysicalRow<Cell>,
        current: &PhysicalRow<Cell>,
    ) -> Result<(), Status> {
        for (link, (key, id, version)) in &self.roots {
            // In particular, never attach the saved owner's terms to a
            // different owner or undo a move through record restoration.
            if data.get(link).or_else(|| current.get(link)).and_then(Cell::link_id) != *id {
                return Err(unsupported());
            }
            writes.versions.retain(|(name, _)| name != key);
            writes.versions.push((key.clone(), *version));
        }
        // A changed ancestor can produce writes for a whole chain. Keep
        // retained outputs out of the recalculation context as well.
        writes.projections.retain(|write| !self.retained.contains_key(&write.output_physical_name));
        for (output, replacement) in &self.replacements {
            if self.remapped_outputs.contains(output) {
                // Never claim that a new source supplied a different old value.
                if !writes.projections.iter().any(|write| &write.output_physical_name == output
                    && write.target_row_id == replacement.target && same_copy(&write.cell, &replacement.copied))
                {
                    return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-restore-incomplete"));
                }
                continue;
            }
            writes.projections.retain(|write| &write.output_physical_name != output);
            writes.projections.push(ProjectionWrite {
                target_row_id: replacement.target,
                output_physical_name: output.clone(),
                cell: replacement.copied.clone(),
                overridable: replacement.overridable,
            });
        }
        Ok(())
    }

    /// A reset through selective refresh is the same command as in a form.
    /// Restore supplies typed manual inputs through the regular writer. A
    /// refresh that retains a manual cell never re-enters it as user input.
    pub(super) fn supply_overrides(
        &self,
        data: &mut PhysicalRow<Cell>,
        modes: &mut HashMap<String, super::value_overrides::OverrideWrite>,
    ) {
        use super::value_overrides::OverrideWrite;
        for (output, replacement) in &self.replacements {
            if replacement.overridable && replacement.manual.is_none() {
                modes.insert(output.clone(), OverrideWrite::Automatic);
                data.remove(output);
            }
        }
    }

    pub(super) async fn save(
        &self,
        conn: &mut PgConnection,
        table: i64,
        row: i64,
    ) -> Result<(), Status> {
        if self.positions.is_empty() { return Ok(()) }
        let mut positions = link_positions::stored(conn, table, row).await?;
        for (key, value) in &self.positions {
            if let Some(value) = value {
                positions.insert(key.clone(), value.clone());
            } else {
                positions.remove(key);
            }
        }
        link_positions::store(conn, table, row, positions).await
    }
}

/// Use the same typed SQL path as forms, scripts and history. A candidate
/// snapshot with the manual columns removed exposes the underlying copies,
/// including true nulls, currencies and movement-specific balances.
async fn read(
    conn: &mut PgConnection,
    table: i64,
    source: &TableSource,
    columns: &[TableColumnMapping],
    required: &HashSet<String>,
    snapshot: &Value,
) -> Result<PhysicalRow<Cell>, Status> {
    let types = columns.iter().map(|c| (c.physical_name.clone(), c.field_type.clone())).collect();
    let select = stored_row_select(conn, table, required, &types, columns, "record.").await?;
    let relation = source.snapshot_sql("$1::jsonb");
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT {select} FROM {relation} record")))
        .bind(snapshot).fetch_one(conn).await.map_err(internal)?;
    read_stored_row(&row, required, &types, columns)
}

fn without_manual(mut snapshot: Value, terms: &[Term]) -> Result<Value, Status> {
    let fields = snapshot.as_object_mut().ok_or_else(unsupported)?;
    fields.remove("$manual");
    for term in terms.iter().filter(|term| term.overridable) {
        fields.remove(&term.output);
    }
    Ok(snapshot)
}

pub(super) async fn overrides(
    conn: &mut PgConnection,
    table: i64,
    row: i64,
) -> Result<HashMap<String, StoredCopy>, Status> {
    let values = link_projections::overridable_values(conn, table).await?;
    Ok(link_projections::stored_copies(conn, table, &values, &[row]).await?
        .remove(&row).unwrap_or_default())
}

/// Report the actual positions the writer resolved, including independently
/// refreshed fields that did not start at the link's original version.
pub(super) async fn refreshed_sources(
    conn: &mut PgConnection,
    table: i64,
    columns: &[TableColumnMapping],
    before: &Positions,
    after: &Positions,
) -> Result<Vec<RefreshedSource>, Status> {
    if before == after { return Ok(Vec::new()) }
    let mut changes = Vec::new();
    let mut compare = |name: &str, old: &LinkPosition, new: &LinkPosition, source: Option<&String>| {
        if old.id != new.id || old.table != new.table { return }
        let Some(column) = columns.iter().find(|c| c.physical_name == name) else { return };
        let entry = |position: &LinkPosition| source.and_then(|key| position.ledger_entry_ids.get(key).copied().flatten());
        let (before_entry_id, after_entry_id) = (entry(old), entry(new));
        let same_cells = match source {
            Some(key) => old.cells.get(key) == new.cells.get(key),
            // Ledger movements are reported for the field with its entry ids.
            None => old.cells.keys().chain(new.cells.keys()).all(|key| {
                old.ledger_entry_ids.contains_key(key) || new.ledger_entry_ids.contains_key(key)
                    || old.cells.get(key) == new.cells.get(key)
            }),
        };
        if old.revision == new.revision && before_entry_id == after_entry_id && same_cells { return }
        changes.push(RefreshedSource {
            column: column.display_name.clone(), source_id: new.id,
            before_version: old.revision, after_version: new.revision,
            before_entry_id, after_entry_id,
        });
    };
    for edge in link_positions::edges(conn, table).await? {
        if let (Some(old), Some(new)) = (before.get(&edge.key), after.get(&edge.key)) {
            compare(&edge.column, old, new, None);
        }
    }
    for field in terms(conn, table).await? {
        if let (Some(old), Some(new)) = (field.position(before), field.position(after)) {
            compare(&field.output, old, new, Some(&field.source_column));
        }
    }
    Ok(changes)
}

/// Effective-value diffs cannot show a new price hidden by a negotiated
/// price. Use the same typed, permission-filtered column list as the review.
pub(super) fn underlying_changes(
    columns: &[TableColumnMapping],
    before: &HashMap<String, StoredCopy>,
    after: &HashMap<String, StoredCopy>,
) -> Vec<DuplicateValueChange> {
    columns.iter().filter_map(|column| {
        let old = before.get(&column.physical_name)?;
        let new = after.get(&column.physical_name)?;
        if (old.manual.is_none() && new.manual.is_none()) || old.copied.same_value(&new.copied) {
            return None;
        }
        Some(DuplicateValueChange {
            column: column.display_name.clone(),
            field_type: row_history::public_type(&column.field_type).into(),
            before: Some(column.preview_value(&old.copied)),
            after: Some(column.preview_value(&new.copied)),
            // An explicitly re-entered old copy can become a new manual price
            // while the effective value stays identical.
            retained_manual: new.manual.as_ref().map(|value| column.preview_value(value)),
            ..Default::default()
        })
    }).collect()
}

fn saved_positions(snapshot: &Value) -> Result<Positions, Status> {
    let mut saved = Positions::new();
    for key in ["$link_positions", "$copied_positions"] {
        if let Some(value) = snapshot.get(key) {
            saved.extend(serde_json::from_value::<Positions>(value.clone()).map_err(crate::error::data_loss)?);
        }
    }
    Ok(saved)
}

/// A restoration that leaves the link id untouched can still change
/// historical terms. Apply the source permission check to that case too.
pub(super) async fn authorize_restore(
    conn: &mut PgConnection,
    role: &str,
    table: i64,
    changed: &BTreeSet<String>,
) -> Result<(), Status> {
    if changed.is_empty() { return Ok(()) }
    let names = changed.iter().cloned().collect::<Vec<_>>();
    let targets: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT l.linked_table_id FROM table_definition_links l
         JOIN table_definition_columns parent ON parent.id = l.column_id
         LEFT JOIN table_definition_link_projections p ON p.link_column_id = l.column_id
         LEFT JOIN table_definition_columns output ON output.id = p.output_column_id
         WHERE l.source_table_id = $1 AND (parent.physical_name = ANY($2) OR output.physical_name = ANY($2))",
    ).bind(table).bind(names).fetch_all(&mut *conn).await.map_err(internal)?;
    for target in targets {
        rbac::authorize_catalogue_on(conn, role, target, action::READ).await?;
    }
    Ok(())
}

// Link generations are checked in the position map. For scalar copies, keep
// even the distinction between an empty string and a database NULL.
pub(super) fn same_copy(a: &Cell, b: &Cell) -> bool {
    match (a, b) {
        (Cell::Link { id: left, .. }, Cell::Link { id: right, .. }) => left == right,
        _ => a == b,
    }
}

impl Plan {
    // Verify both sides of a partial restore. A matching displayed value
    // can hide a different ledger movement or a lost manual override.
    pub(super) async fn matches_restore(
        &self, conn: &mut PgConnection, table: i64, id: i64,
    ) -> Result<bool, Status> {
        if !self.changed.is_empty() || self.remapped_owner.is_some() {
            let positions = link_positions::stored(conn, table, id).await?;
            if let Some((key, owner)) = &self.remapped_owner
                && positions.get(key).map(|pos| pos.id) != Some(*owner)
            {
                return Ok(false);
            }
            if self.positions.iter().any(|(key, expected)| positions.get(key) != expected.as_ref()) {
                return Ok(false);
            }
        } else if self.retained.is_empty() {
            return Ok(true);
        }
        let actual = overrides(conn, table, id).await?;
        let matches = |name: &String, manual: &Option<Cell>, copied: &Cell| {
            actual.get(name).is_some_and(|now| &now.manual == manual && &now.copied == copied)
        };
        Ok(self.retained.iter().all(|(name, old)| {
                old.as_ref().is_none_or(|old| matches(name, &old.manual, &old.copied))
            })
            && self.replacements.iter().all(|(name, new)| {
                !new.overridable || matches(name, &new.manual, &new.copied)
            }))
    }
}

pub(super) async fn restore(
    conn: &mut PgConnection,
    table: i64,
    current_id: Option<i64>,
    snapshot: &Value,
    source: &TableSource,
    columns: &[TableColumnMapping],
    fields: &[Term],
    keep: &HashSet<i64>,
) -> Result<Plan, Status> {
    let mut plan = Plan::default();
    let mut roots = link_positions::edges(conn, table).await?;
    // A physical LOOKUP has an accepted baseline even with no COPIED
    // projections. Restore it without freezing what the working row shows.
    roots.retain(|edge| edge.copied_values || edge.mode == LinkMode::Copied
        || (!edge.is_owner && snapshot.get(&edge.column).is_some()));
    if roots.is_empty() {
        return Ok(plan);
    }
    let saved = saved_positions(snapshot)?;
    // A replacement row starts empty. A deleted row may still have stored
    // positions, but none of them are already present on its replacement.
    let (live, manual) = match current_id {
        Some(id) => (link_positions::stored(conn, table, id).await?, overrides(conn, table, id).await?),
        None => (Positions::new(), HashMap::new()),
    };
    let saved_schema: Vec<row_history::StoredField> = serde_json::from_value(
        snapshot.get("$history_fields").cloned().ok_or_else(unsupported)?,
    ).map_err(crate::error::data_loss)?;
    let saved_schema = saved_schema.into_iter().map(|field| (field.id, field)).collect::<HashMap<_, _>>();
    let restore_field = |id| !keep.contains(&id) && saved_schema.contains_key(&id);
    let required = fields.iter().filter(|field| restore_field(field.output_id))
        .map(|field| field.output.clone()).collect::<HashSet<_>>();
    let mut copied = PhysicalRow::from_storage(HashMap::new());
    let mut effective = PhysicalRow::from_storage(HashMap::new());
    if !required.is_empty() {
        // PostgreSQL rehydrates the entire row before projecting selected
        // cells. Never cast an incompatible old override to today's type.
        let mut candidate = snapshot.clone();
        let values = candidate.as_object_mut().ok_or_else(unsupported)?;
        for column in columns.iter().filter(|column| !restore_field(column.id)
            && !common::system_column::is_system_column(&column.physical_name))
        {
            values.remove(&column.physical_name);
        }
        effective = read(conn, table, source, columns, &required, &candidate).await?;
        let raw = without_manual(candidate, fields)?;
        copied = read(conn, table, source, columns, &required, &raw).await?;
    }
    for root in roots {
        let Some(link) = columns.iter().find(|c| c.physical_name == root.column) else {
            return Err(unsupported());
        };
        if !restore_field(link.id) {
            // A retained projection can itself be the parent of more
            // copies. An ancestor write rebuilds the entire position tree.
            if keep.contains(&link.id) {
                plan.positions.insert(root.key.clone(), live.get(&root.key).cloned());
                for term in fields.iter().filter(|term| term.key == root.key) {
                    plan.positions.insert(term.pin(), live.get(&term.pin()).cloned());
                    plan.retained.insert(term.output.clone(), manual.get(&term.output).cloned());
                }
            }
            continue;
        }
        let previous = saved.get(&root.key);
        let current = live.get(&root.key);
        let target = previous.map(|p| p.id);
        let physical = snapshot.get(&root.column);
        if previous.is_some_and(|p| p.table != root.target)
            || physical.is_some_and(|value| value.as_i64() != target)
        {
            return Err(unsupported());
        }
        let root_changed = previous != current;
        let company = crate::modules::company_directory::is_company_link(&link.field_type);
        if root_changed && (root.mode == LinkMode::Copied || physical.is_some()) {
            plan.changed.insert(root.column.clone());
            let details = |position: &LinkPosition| source_details(position, "", link, None, None);
            plan.sources.insert(root.column.clone(), (current.map(details), previous.map(details)));
        }
        let mut writes_terms = false;
        for term in fields.iter().filter(|term| term.key == root.key) {
            if !restore_field(term.output_id) {
                // A retained field may have inherited the current link's
                // default. Give it its own pin before replacing that default.
                plan.retained.insert(term.output.clone(), manual.get(&term.output).cloned());
                let retained = if root_changed && company {
                    // New fields follow the restored company as a unit.
                    // A kept incompatible field requires keeping its link too.
                    if keep.contains(&term.output_id) { return Err(unsupported()) }
                    None
                } else if root_changed {
                    if current.map(|p| p.id) != target { return Err(unsupported()) }
                    term.position(&live).map(|p| LinkPosition {
                        captured_at: p.captured_at,
                        ..term.own_position(p)
                    })
                } else {
                    live.get(&term.pin()).cloned()
                };
                plan.positions.insert(term.pin(), retained);
                continue;
            }
            let descriptor = saved_schema.get(&term.output_id).ok_or_else(unsupported)?;
            let column = columns.iter().find(|c| c.id == term.output_id).ok_or_else(unsupported)?;
            if descriptor.field_type != column.field_type
                || descriptor.physical != term.output
                || term.position(&saved).is_some_and(|p| Some(p.id) != target || p.table != term.target)
            {
                return Err(unsupported());
            }
            let original = term.position(&saved).map(|p| term.own_position(p));
            let original_manual = (term.overridable
                && snapshot["$manual"].get(&term.output).and_then(Value::as_bool) == Some(true))
                .then(|| effective[&term.output].clone());
            let manual_changed = term.overridable && !link_projections::same_override(
                manual.get(&term.output).and_then(|now| now.manual.as_ref()), original_manual.as_ref(),
            );
            if term.position(&live).map(|p| term.own_position(p)) != original || manual_changed {
                plan.changed.insert(term.output.clone());
                let now = manual.get(&term.output);
                let from = term.position(&live).map(|pos| source_details(
                    pos, &term.source_column, column, now.and_then(|v| v.manual.as_ref()), now.map(|v| &v.copied),
                ));
                let to = original.as_ref().map(|pos| source_details(
                    pos, &term.source_column, column, original_manual.as_ref(), copied.get(&term.output),
                ));
                plan.sources.insert(term.output.clone(), (from, to));
            }
            writes_terms = true;
            plan.positions.insert(term.pin(), saved.get(&term.pin()).cloned());
            plan.replacements.insert(term.output.clone(), Replacement {
                target, copied: copied[&term.output].clone(), overridable: term.overridable, manual: original_manual,
            });
        }
        if root.mode == LinkMode::Copied || writes_terms || (root_changed && physical.is_some()) {
            plan.positions.insert(root.key.clone(), previous.cloned());
            if physical.is_some() {
                plan.roots.insert(root.column, (root.key, target, previous.map(|p| p.version)));
            }
        }
    }
    Ok(plan)
}

fn selections(
    request: &CopiedFieldsRequest,
    names: &ColumnNames,
) -> Result<BTreeMap<String, CopiedFieldAction>, Status> {
    let mut selected = BTreeMap::new();
    for selection in &request.selections {
        let action = CopiedFieldAction::try_from(selection.action).map_err(|_| unsupported())?;
        let name = names.physical(&selection.column)?.to_owned();
        if action == CopiedFieldAction::Unspecified || selected.insert(name, action).is_some() {
            return Err(unsupported());
        }
    }
    Ok(selected)
}

fn selected_manual(action: CopiedFieldAction, current: Option<&Cell>) -> Result<Option<Cell>, Status> {
    let mode = match action {
        CopiedFieldAction::ResetOverride if current.is_none() => return Err(unsupported()),
        CopiedFieldAction::ResetOverride | CopiedFieldAction::RefreshReplaceOverride =>
            Some(super::value_overrides::OverrideWrite::Automatic),
        CopiedFieldAction::Refresh | CopiedFieldAction::Unspecified => None,
    };
    super::value_overrides::resolve(mode, None, current)
}

pub(crate) async fn run(
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    role: &str,
    actor: Uuid,
    preferences: &UserTablePreferences,
    request: CopiedFieldsRequest,
    apply: bool,
) -> Result<CopiedFieldsResponse, Status> {
    write_transaction::retry(|| {
        run_attempt(pool, indexer, role, actor, preferences, request.clone(), apply)
    }).await
}

async fn run_attempt(
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    role: &str,
    actor: Uuid,
    preferences: &UserTablePreferences,
    mut request: CopiedFieldsRequest,
    apply: bool,
) -> Result<CopiedFieldsResponse, Status> {
    let confirmation = std::mem::take(&mut request.preview_token);
    if request.id <= 0 || request.expected_revision <= 0 || apply == confirmation.is_empty() {
        return Err(stale());
    }
    let mut tx = write_transaction::begin(pool).await?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let table = super::ledger_correction::Table::for_review(
        &mut tx, role, &request.profile_name, &request.table_name,
    ).await?;
    // An empty preview only inspects the saved sources. Table::for_review
    // checks READ here, and each referenced table is authorized below.
    let inspect = request.selections.is_empty();
    if inspect && apply { return Err(stale()) }
    if !inspect {
        rbac::authorize_catalogue_on(&mut tx, role, table.id, action::UPDATE).await?;
    }
    let id = request.id;
    let lock = if inspect { "FOR SHARE" } else { "FOR UPDATE" };
    let (revision, raw): (i64, Value) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision, to_jsonb(live) FROM {} live
         WHERE id = $1 AND NOT deleted AND {} {lock}",
        table.source.physical_relation(), table.source.scope_predicate(),
    ))).bind(id).fetch_optional(&mut *tx).await.map_err(internal)?.ok_or_else(row_history::missing)?;
    if revision != request.expected_revision { return Err(stale()) }
    let names = ColumnNames::from_mappings(&table.columns)?;
    let mut choices = selections(&request, &names)?;
    if !inspect {
        let policy = crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(&mut *tx, table.id).await?;
        crate::tables_data::row_locks::guard_stored_owners(
            &mut tx, &table.source, table.id, &policy, id,
        ).await?;
        crate::tables_data::row_locks::guard_row_mutation(
            &mut tx, table.source.schema_id, table.id, id,
            &choices.keys().cloned().collect::<Vec<_>>(), crate::tables_data::row_locks::RowMutationKind::Update,
        ).await?;
    }
    let fields = terms(&mut tx, table.id).await?;
    let current = link_positions::stored(&mut tx, table.id, id).await?;
    let mut latest = Positions::new();
    let mut authorized = HashSet::new();
    let before = table.read(&mut tx, id).await?;
    let mut required = HashSet::new();
    for field in &fields {
        // Registry facts are accepted as one company version. Manual overrides
        // live on the referring row and can still be edited independently.
        if common::alias::canonical_table_name(&field.target_name) == common::company_registry::DIRECTORY_TABLE
            && matches!(choices.get(&field.output),
                Some(CopiedFieldAction::Refresh | CopiedFieldAction::RefreshReplaceOverride))
        {
            return Err(unsupported());
        }
        let Some(target_id) = before.values.get(&field.link).and_then(Cell::link_id) else { continue };
        if authorized.insert(field.target) {
            let target = resolve_visible_table(&mut *tx, &request.profile_name, &field.target_name).await?;
            if target.table_definition_id != field.target { return Err(unsupported()) }
            rbac::authorize_catalogue_on(&mut tx, role, field.target, action::READ).await?;
            let columns = load_table_column_mappings(&mut *tx, field.target, &[]).await.map_err(internal)?;
            let visible = crate::capabilities::for_table_on(&mut tx, field.target).await?
                .column_visibility(&field.target_name, &columns)?;
            if fields.iter().filter(|term| term.target == field.target).any(|term| {
                columns.iter().find(|c| c.physical_name == term.source_column)
                    .is_none_or(|c| !visible.is_visible(&c.display_name))
            }) {
                return Err(crate::i18n::status(Code::PermissionDenied, "server-copied-fields-unsupported"));
            }
        }
        let position = field.position(&current).ok_or_else(unsupported)?;
        if position.table != field.target || position.id != target_id { return Err(unsupported()) }
        if !latest.contains_key(&field.key) {
            let new = link_positions::latest(&mut tx, table.id, id, field.target, target_id).await?
                .ok_or_else(unsupported)?;
            latest.insert(field.key.clone(), new);
        }
        required.insert(field.output.clone());
    }
    let mut result = CopiedFieldsResponse::default();
    if required.is_empty() {
        if apply || !choices.is_empty() { return Err(unsupported()) }
        tx.rollback().await.map_err(internal)?;
        return Ok(result);
    }
    let mut candidate = without_manual(raw, &fields)?;
    candidate["$copied_positions"] = serde_json::to_value(&latest).map_err(internal)?;
    let new_values = read(
        &mut tx, table.id, &table.source, &table.columns, &required, &candidate,
    ).await?;
    let stored = &before.copies;
    let mut plan = Plan::default();
    // Generated companions (e.g. a money amount's currency) travel with
    // their user-facing field and cannot be refreshed independently.
    let mut companions = HashSet::new();
    for column in &table.columns {
        if required.contains(&column.physical_name)
            && let Some(parent) = &column.generated_from_physical_column
            && required.contains(parent)
        {
            if choices.contains_key(&column.physical_name) { return Err(unsupported()) }
            if let Some(action) = choices.get(parent).copied()
                && matches!(action, CopiedFieldAction::Refresh | CopiedFieldAction::RefreshReplaceOverride)
            {
                choices.insert(column.physical_name.clone(), CopiedFieldAction::Refresh);
            }
            companions.insert(column.physical_name.clone());
        }
    }
    let mut expected = Vec::new();
    for field in fields.iter().filter(|field| required.contains(&field.output)) {
        let name = &field.output;
        let column = table.columns.iter().find(|c| c.id == field.output_id).ok_or_else(unsupported)?;
        let position = field.position(&current).ok_or_else(unsupported)?;
        let new = &latest[&field.key];
        let (copied, manual) = match stored.get(name) {
            Some(pair) => (&pair.copied, pair.manual.as_ref()),
            None if !field.overridable => (&before.values[name], None),
            None => return Err(unsupported()),
        };
        let latest_value = &new_values[name];
        let action = choices.remove(name).unwrap_or(CopiedFieldAction::Unspecified);
        let refresh = matches!(action, CopiedFieldAction::Refresh | CopiedFieldAction::RefreshReplaceOverride);
        let next_manual = selected_manual(action, manual)?;
        let next_copy = if refresh { latest_value } else { copied };
        let after = next_manual.as_ref().unwrap_or(next_copy);
        if !companions.contains(name) {
            expected.push((name, after.clone()));
            result.fields.push(CopiedField {
                column: column.display_name.clone(),
                field_type: row_history::public_type(&column.field_type).into(),
                source_table: field.target_name.clone(),
                source_id: position.id,
                source_version: position.revision,
                latest_version: new.revision,
                copied: Some(column.preview_value(copied)),
                manual: manual.map(|value| column.preview_value(value)),
                latest: Some(column.preview_value(latest_value)),
                after: Some(column.preview_value(after)),
                source_entry_id: position.ledger_entry_ids.get(&field.source_column).copied().flatten(),
                latest_entry_id: new.ledger_entry_ids.get(&field.source_column).copied().flatten(),
            });
        }
        let pin_changed = refresh && field.own_position(position) != field.own_position(new);
        if !pin_changed && link_projections::same_override(manual, next_manual.as_ref()) && copied.same_value(next_copy) { continue }
        // A projected link can itself feed more terms. Changing its target
        // requires a whole-link selection so no old child pin is reattached.
        if field.nested_key.is_some() && !copied.same_value(next_copy)
            && fields.iter().any(|other| other.link == *name)
        {
            return Err(unsupported());
        }
        if refresh {
            let pin = field.own_position(new);
            let default = current.get(&field.key).map(|p| field.own_position(p));
            let value = (default.as_ref() != Some(&pin)).then_some(pin);
            plan.positions.insert(field.pin(), value);
            // The projected link also has its own entry for navigation and
            // Steel reads. Retain the source's nested acceptance on refresh.
            if let Some(key) = &field.nested_key {
                let output: String = sqlx::query_scalar(
                    "SELECT version_column_name FROM table_definition_links WHERE column_id = $1",
                ).bind(field.output_id).fetch_one(&mut *tx).await.map_err(internal)?;
                plan.positions.insert(output, new.links.get(key).cloned());
            }
        }
        plan.replacements.insert(name.clone(), Replacement {
            target: Some(position.id),
            copied: next_copy.clone(),
            overridable: field.overridable,
            manual: next_manual,
        });
        plan.changed.insert(name.clone());
    }
    if !choices.is_empty() { return Err(unsupported()) }
    if inspect || plan.changed.is_empty() {
        if apply { return Err(stale()) }
        tx.rollback().await.map_err(internal)?;
        return Ok(result);
    }
    let update = PutTableDataRequest {
        profile_name: request.profile_name.clone(),
        table_name: request.table_name.clone(),
        id, expected_revision: revision, data: HashMap::new(),
    };
    let mut effects = ledger_review::Effects::new(role, None);
    Box::pin(put_table_data::put_table_data_attempt_with_transaction(
        pool, update, indexer, &preferences.timezone, Some(&preferences.phone_country),
        false, &[], None, Some(actor), Some(super::row_batch::TransactionScope::Borrowed(&mut tx)),
        put_table_data::UpdatePurpose::Refresh(&plan), None, Some(&mut effects),
    )).await?;
    super::live_results::settle(&mut tx, Some(actor)).await?;
    let after = table.read(&mut tx, id).await?;
    for (name, value) in expected {
        if after.values[name] != value { return Err(unsupported()) }
        if let Some(change) = plan.replacements.get(name)
            && change.overridable
            && after.copies.get(name).is_none_or(|saved| {
                saved.manual != change.manual || !same_copy(&saved.copied, &change.copied)
            })
        {
            return Err(unsupported());
        }
    }
    result.changes = table.changes(&mut tx, id, &before, &after, false, &mut effects.conversion_proof).await?.changes;
    result.ledgers = effects.changes;
    let blocked = result.ledgers.iter().any(|target| !target.blocked_columns.is_empty());
    if !blocked {
        crate::ledgers::numeric::require_final_balances(&mut tx).await?;
    }
    // Hash both sides of the calculation, including invisible pin changes,
    // manual values, recalculated fields and the actual final balances.
    let mut proof = actor.as_bytes().to_vec();
    proof.extend_from_slice(&table.id.to_be_bytes());
    proof.extend_from_slice(&table.revision.to_be_bytes());
    request.encode_length_delimited(&mut proof).map_err(internal)?;
    result.encode_length_delimited(&mut proof).map_err(internal)?;
    serde_json::to_writer(&mut proof, &plan.positions).map_err(internal)?;
    proof.extend_from_slice(&effects.conversion_proof);
    let token = crate::digest::sha256_hex(&proof);
    if !apply {
        tx.rollback().await.map_err(internal)?;
        if !blocked { result.preview_token = token }
        return Ok(result);
    }
    if blocked || token != confirmation { return Err(stale()) }
    write_transaction::commit(tx, Some(actor)).await?;
    notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
        profile_name: request.profile_name.clone(), table_name: table.name, row_id: id,
    }));
    for target in &result.ledgers {
        notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: request.profile_name.clone(), table_name: target.table_name.clone(), row_id: target.id,
        }));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::proto::kompress::tables_data::CopiedFieldSelection;
    use serde_json::json;

    #[test]
    fn duplicate_refresh_and_restore_previews_show_register_names() {
        use common::proto::kompress::tables_data::RecordValueMode;
        let column = TableColumnMapping {
            id: 2, ordinal: 2, display_name: "Register".into(), physical_name: "2".into(),
            field_type: common::field_type::FieldType::CompanySource,
            currency: None, rounding: common::money::MoneyRounding::None, row_currency: Default::default(),
            generated_from_physical_column: Some("1".into()), generated_role: Some("source".into()),
        };
        let sk = Cell::Text("sk".into());
        let cz = Cell::Text("cz".into());
        let slovakia = Some(Cell::Text("Slovakia (RPO)".into()).to_proto());
        let czechia = Some(Cell::Text("Czechia (ARES)".into()).to_proto());
        let change = super::super::ledger_correction::value_change(
            &column, &sk, &cz, RecordValueMode::Copied, RecordValueMode::Copied,
        ).unwrap();
        assert_eq!(change.before, slovakia);
        assert_eq!(change.after, czechia);
        let copies = |copied: &Cell| HashMap::from([("2".into(), StoredCopy {
            copied: copied.clone(), manual: Some(sk.clone()),
        })]);
        let changes = underlying_changes(std::slice::from_ref(&column), &copies(&sk), &copies(&cz));
        assert_eq!(changes[0].before, slovakia);
        assert_eq!(changes[0].after, czechia);
        assert_eq!(changes[0].retained_manual, slovakia);
        let position = serde_json::from_value(json!({
            "table": 1, "id": 2, "version": 1, "revision": 1, "ledger_entry_ids": {}, "cells": {}, "links": {}
        })).unwrap();
        let restored = source_details(&position, "2", &column, Some(&sk), Some(&cz));
        assert_eq!(restored.underlying_value, czechia);
        assert_eq!(sk, Cell::Text("sk".into()));
        assert_eq!(cz, Cell::Text("cz".into()));
    }

    #[test]
    fn selections_resolve_aliases_once_and_reject_duplicate_and_unpublished_names() {
        let mut names = ColumnNames::default();
        names.insert("Purchase", "col_1").unwrap();
        names.insert("col_1", "col_2").unwrap();
        let selection = |name: &str| CopiedFieldSelection {
            column: name.into(), action: CopiedFieldAction::Refresh as i32,
        };
        let mut request = CopiedFieldsRequest {
            selections: vec![selection("COL_1")], ..Default::default()
        };
        let selected = selections(&request, &names).unwrap();
        assert_eq!(selected.get("col_2"), Some(&CopiedFieldAction::Refresh));
        request.selections = vec![selection("Purchase"), selection("PURCHASE")];
        assert!(selections(&request, &names).is_err());
        request.selections = vec![selection("col_2")];
        assert!(selections(&request, &names).is_err());
    }

    #[test]
    fn only_a_reset_or_explicit_replacement_removes_an_override() {
        for manual in [Cell::Integer(130), Cell::Empty] {
            for action in [CopiedFieldAction::Unspecified, CopiedFieldAction::Refresh] {
                assert_eq!(selected_manual(action, Some(&manual)).unwrap().as_ref(), Some(&manual));
            }
            for action in [CopiedFieldAction::ResetOverride, CopiedFieldAction::RefreshReplaceOverride] {
                assert_eq!(selected_manual(action, Some(&manual)).unwrap(), None);
            }
        }
        assert!(selected_manual(CopiedFieldAction::ResetOverride, None).is_err());
    }

    #[test]
    fn saved_field_overrides_only_its_own_link_position_and_movement() {
        let term = |output: &str, source: &str| Term {
            output: output.into(), output_id: 1, source_column: source.into(),
            link: "product".into(), key: "product_version".into(),
            target: 2, target_name: "products".into(), overridable: false, nested_key: None,
        };
        let quantity = term("available", "stock");
        let cost = term("purchase", "price");
        let root = json!({
            "table": 2, "id": 3, "version": 1, "revision": 1, "ledger_entry_ids": {"stock": 54, "price": 41},
            "cells": {
                "stock": {"id": 4, "field_type": "int", "value": Cell::Integer(115).to_proto()},
                "price": {"id": 5, "field_type": "int", "value": Cell::Integer(150).to_proto()}
            }, "links": {}
        });
        let mut latest: LinkPosition = serde_json::from_value(root.clone()).unwrap();
        latest.version = 2;
        latest.ledger_entry_ids.insert("stock".into(), Some(56));
        latest.cells.get_mut("stock").unwrap().value = Cell::Integer(70).to_proto();
        let field = quantity.own_position(&latest);
        let mut saved = json!({"$link_positions": {"product_version": root}});
        saved["$copied_positions"][quantity.pin()] = json!(field);
        let positions = saved_positions(&saved).unwrap();
        let moved = quantity.position(&positions).unwrap();
        assert_eq!(moved.version, 2);
        assert_eq!(moved.ledger_entry_ids["stock"], Some(56));
        assert!(moved.ledger_entry_ids.get("price").is_none());
        assert_eq!(moved.cells.len(), 1);
        assert_eq!(moved.cells["stock"].value, Cell::Integer(70).to_proto());
        assert_eq!(cost.position(&positions).unwrap().version, 1);
    }
}

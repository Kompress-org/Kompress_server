//! A COPIED term defaults to its link's position. A selective refresh stores
//! an exception for that physical output only. The client can select actions,
//! never supply the underlying values, version numbers or ledger coordinates.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::{
    CopiedField, CopiedFieldAction, CopiedFieldsRequest, CopiedFieldsResponse,
    DuplicateValueChange, PutTableDataRequest, RefreshedSource,
};
use prost::Message;
use sqlx::{PgConnection, PgPool};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use super::link_positions::{self, LinkPosition, Positions};
use super::link_projections::{self, LinkWrites, ProjectionWrite, StoredCopy};
use super::{ledger_review, put_table_data, record_fields};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::link_paths::field_position_key;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use crate::catalog::shared::table_resolution::{require_data_scope, resolve_visible_table};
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

struct Replacement {
    target: Option<i64>,
    copied: Cell,
    overridable: bool,
    manual: Option<Cell>,
    /// The value copied until now becomes the manual one with this write.
    keep_as_manual: bool,
}

#[derive(Default)]
pub(super) struct Plan {
    pub(super) changed: BTreeSet<String>,
    replacements: BTreeMap<String, Replacement>,
    positions: BTreeMap<String, Option<LinkPosition>>,
    /// Instants kept as manual are stored UTC, not input in the writer's zone.
    pub(super) stored_instants: HashSet<String>,
}

impl Plan {
    pub(super) fn prepare(&self, writes: &mut LinkWrites) {
        for (output, replacement) in &self.replacements {
            writes.projections.retain(|write| &write.output_physical_name != output);
            writes.projections.push(ProjectionWrite {
                target_row_id: replacement.target,
                output_physical_name: output.clone(),
                cell: replacement.copied.clone(),
                overridable: replacement.overridable,
            });
        }
    }

    /// Retaining an override never re-enters it as a new manual input. Only
    /// a copy kept as manual enters its value as a new override.
    pub(super) fn supply_overrides(
        &self,
        data: &mut PhysicalRow<Cell>,
        modes: &mut HashMap<String, super::value_overrides::OverrideWrite>,
    ) {
        use super::value_overrides::OverrideWrite;
        for (output, replacement) in &self.replacements {
            if !replacement.overridable { continue }
            match &replacement.manual {
                None => {
                    modes.insert(output.clone(), OverrideWrite::Automatic);
                    data.remove(output);
                }
                Some(value) if replacement.keep_as_manual => {
                    modes.insert(output.clone(), OverrideWrite::Manual);
                    data.insert(output.clone(), value.clone());
                }
                Some(_) => {}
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
        link_positions::set_fields(conn, table, row, &self.positions).await
    }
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
/// refreshed fields that did not start at the link's original revision.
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
            before_revision: old.revision, after_revision: new.revision,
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
            field_type: record_fields::public_type(&column.field_type).into(),
            before: Some(column.preview_value(&old.copied)),
            after: Some(column.preview_value(&new.copied)),
            // An explicitly re-entered old copy can become a new manual price
            // while the effective value stays identical.
            retained_manual: new.manual.as_ref().map(|value| column.preview_value(value)),
            ..Default::default()
        })
    }).collect()
}

// Acceptance revisions are checked in the position map. For scalar copies, keep
// even the distinction between an empty string and a database NULL.
pub(super) fn same_copy(a: &Cell, b: &Cell) -> bool {
    match (a, b) {
        (Cell::Link { id: left, .. }, Cell::Link { id: right, .. }) => left == right,
        _ => a == b,
    }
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

/// Every action but a reset takes the latest source of the field.
fn accepts_source(action: CopiedFieldAction) -> bool {
    match action {
        CopiedFieldAction::Refresh | CopiedFieldAction::RefreshReplaceOverride | CopiedFieldAction::KeepAsManual => true,
        CopiedFieldAction::ResetOverride | CopiedFieldAction::Unspecified => false,
    }
}

fn selected_manual(
    action: CopiedFieldAction,
    current: Option<&Cell>,
    copied: &Cell,
    latest: &Cell,
) -> Result<Option<Cell>, Status> {
    let mode = match action {
        CopiedFieldAction::ResetOverride if current.is_none() => return Err(unsupported()),
        // A value equal to its source is never an override. The person saw an older state.
        CopiedFieldAction::KeepAsManual if current.is_some() || copied.same_value(latest) => return Err(stale()),
        CopiedFieldAction::KeepAsManual => return Ok(Some(copied.clone())),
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
    let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} live
         WHERE id = $1 AND NOT deleted AND {} {lock}",
        table.source.physical_relation(), table.source.scope_predicate(),
    ))).bind(id).fetch_optional(&mut *tx).await.map_err(internal)?.ok_or_else(record_fields::missing)?;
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
    let mut target_columns = HashMap::new();
    let before = table.read(&mut tx, id).await?;
    let mut required = HashSet::new();
    for field in &fields {
        // Registry facts are accepted as one company revision. Manual overrides
        // live on the referring row and can still be edited independently.
        if common::alias::canonical_table_name(&field.target_name) == common::company_registry::DIRECTORY_TABLE
            && choices.get(&field.output).copied().is_some_and(accepts_source)
        {
            return Err(unsupported());
        }
        let Some(target_id) = before.values.get(&field.link).and_then(Cell::link_id) else { continue };
        if !target_columns.contains_key(&field.target) {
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
            target_columns.insert(field.target, columns);
        }
        let position = field.position(&current).ok_or_else(unsupported)?;
        if position.table != field.target || position.id != target_id { return Err(unsupported()) }
        if !latest.contains_key(&field.key) {
            let nested = fields.iter().filter(|term| term.key == field.key)
                .filter_map(|term| term.nested_key.clone()).collect();
            let new = link_positions::latest_terms(&mut tx, table.id, id, field.target, target_id, nested)
                .await?.ok_or_else(unsupported)?;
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
            if choices.get(parent).copied().is_some_and(accepts_source) {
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
        let source_column = target_columns[&field.target].iter()
            .find(|c| c.physical_name == field.source_column).ok_or_else(unsupported)?;
        let captured = new.cells.get(&field.source_column).ok_or_else(unsupported)?;
        let latest_value = if column.field_type == common::field_type::FieldType::Currency
            && source_column.field_type.is_money()
        {
            captured.currency().map_or(Cell::Empty, |code| Cell::Text(code.to_owned()))
        } else {
            captured.read(source_column)?
        };
        let latest_value = &latest_value;
        let action = choices.remove(name).unwrap_or(CopiedFieldAction::Unspecified);
        let refresh = accepts_source(action);
        let keep_as_manual = action == CopiedFieldAction::KeepAsManual;
        if keep_as_manual && !field.overridable { return Err(unsupported()) }
        let next_manual = selected_manual(action, manual, copied, latest_value)?;
        let next_copy = if refresh { latest_value } else { copied };
        let after = next_manual.as_ref().unwrap_or(next_copy);
        if !companions.contains(name) {
            expected.push((name, after.clone()));
            result.fields.push(CopiedField {
                column: column.display_name.clone(),
                field_type: record_fields::public_type(&column.field_type).into(),
                source_table: field.target_name.clone(),
                source_id: position.id,
                source_revision: position.revision,
                latest_revision: new.revision,
                copied: Some(column.preview_value(copied)),
                manual: manual.map(|value| column.preview_value(value)),
                latest: Some(column.preview_value(latest_value)),
                after: Some(column.preview_value(after)),
                source_entry_id: position.ledger_entry_ids.get(&field.source_column).copied().flatten(),
                latest_entry_id: new.ledger_entry_ids.get(&field.source_column).copied().flatten(),
                overridable: field.overridable,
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
            // The field key selects what is accepted. Keep a pointer to the
            // same full typed source as a whole-link acceptance, with only
            // this term's frozen navigation.
            let value = (default.as_ref() != Some(&pin)).then(|| {
                let mut selected = new.clone();
                selected.links = pin.links;
                selected
            });
            plan.positions.insert(field.pin(), value);
        }
        if keep_as_manual && matches!(column.field_type, common::field_type::FieldType::Instant(_)) {
            plan.stored_instants.insert(name.clone());
        }
        plan.replacements.insert(name.clone(), Replacement {
            target: Some(position.id),
            copied: next_copy.clone(),
            overridable: field.overridable,
            manual: next_manual,
            keep_as_manual,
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
        None, Some(actor), Some(super::row_batch::TransactionScope::Borrowed(&mut tx)),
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
    fn duplicate_and_refresh_previews_show_register_names() {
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
        let (copied, latest) = (Cell::Integer(150), Cell::Integer(200));
        for manual in [Cell::Integer(130), Cell::Empty] {
            for action in [CopiedFieldAction::Unspecified, CopiedFieldAction::Refresh] {
                assert_eq!(selected_manual(action, Some(&manual), &copied, &latest).unwrap().as_ref(), Some(&manual));
            }
            for action in [CopiedFieldAction::ResetOverride, CopiedFieldAction::RefreshReplaceOverride] {
                assert_eq!(selected_manual(action, Some(&manual), &copied, &latest).unwrap(), None);
            }
        }
        assert!(selected_manual(CopiedFieldAction::ResetOverride, None, &copied, &latest).is_err());
    }

    #[test]
    fn keep_as_manual_needs_an_automatic_copy_that_differs_from_its_source() {
        use rust_decimal::Decimal;
        let keep = |current: Option<&Cell>, copied: &Cell, latest: &Cell| {
            selected_manual(CopiedFieldAction::KeepAsManual, current, copied, latest)
        };
        let old = Cell::Decimal(Decimal::new(1200, 2));
        let new = Cell::Decimal(Decimal::new(1500, 2));
        assert_eq!(keep(None, &old, &new).unwrap(), Some(old.clone()));
        // A cleared source leaves the old value, and an empty copy stays deliberately empty.
        assert_eq!(keep(None, &old, &Cell::Empty).unwrap(), Some(old.clone()));
        assert_eq!(keep(None, &Cell::Empty, &new).unwrap(), Some(Cell::Empty));
        assert!(keep(None, &old, &Cell::Decimal(Decimal::new(12, 0))).is_err());
        assert!(keep(None, &Cell::Empty, &Cell::Empty).is_err());
        assert!(keep(Some(&new), &old, &new).is_err());
    }

    #[test]
    fn only_a_copy_kept_as_manual_enters_its_value_as_a_new_override() {
        use super::super::value_overrides::OverrideWrite;
        let replacement = |manual: Option<i64>, keep_as_manual| Replacement {
            target: Some(1), copied: Cell::Integer(15), overridable: true,
            manual: manual.map(Cell::Integer), keep_as_manual,
        };
        let plan = Plan {
            replacements: BTreeMap::from([
                ("kept".to_owned(), replacement(Some(12), true)),
                ("retained".to_owned(), replacement(Some(13), false)),
                ("refreshed".to_owned(), replacement(None, false)),
            ]),
            ..Default::default()
        };
        let mut data = PhysicalRow::from_storage(HashMap::new());
        let mut modes = HashMap::new();
        plan.supply_overrides(&mut data, &mut modes);
        assert_eq!(modes, HashMap::from([
            ("kept".to_owned(), OverrideWrite::Manual), ("refreshed".to_owned(), OverrideWrite::Automatic),
        ]));
        assert_eq!(data.get("kept"), Some(&Cell::Integer(12)));
        assert_eq!(data.keys().count(), 1);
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
            "table": 2, "table_name": "products", "id": 3, "revision": 1, "ledger_entry_ids": {"stock": 54, "price": 41},
            "cells": {
                "stock": {"id": 4, "name": "Stock", "field_type": "int", "value": Cell::Integer(115).to_proto()},
                "price": {"id": 5, "name": "Price", "field_type": "int", "value": Cell::Integer(150).to_proto()}
            }, "links": {}
        });
        let mut latest: LinkPosition = serde_json::from_value(root.clone()).unwrap();
        latest.revision = 2;
        latest.ledger_entry_ids.insert("stock".into(), Some(56));
        latest.cells.get_mut("stock").unwrap().value = Cell::Integer(70).to_proto();
        let field = quantity.own_position(&latest);
        let positions = Positions::from([
            ("product_version".to_owned(), serde_json::from_value(root).unwrap()),
            (quantity.pin(), field),
        ]);
        let moved = quantity.position(&positions).unwrap();
        assert_eq!(moved.revision, 2);
        assert_eq!(moved.ledger_entry_ids["stock"], Some(56));
        assert!(moved.ledger_entry_ids.get("price").is_none());
        assert_eq!(moved.cells.len(), 1);
        assert_eq!(moved.cells["stock"].value, Cell::Integer(70).to_proto());
        assert_eq!(cost.position(&positions).unwrap().revision, 1);
    }
}

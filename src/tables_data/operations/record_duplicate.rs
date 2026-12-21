//! Preview and confirm run the same inserts, including remapped owners, in
//! a serializable transaction. Only a matching confirmation may commit.
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use common::blueprint::ScriptEnforcement;
use common::field_type::{FieldType, RateMode};
use common::proto::kompress::table_definition::{ColumnDefinition, LinkMode};
use common::proto::kompress::tables_data::{
    DuplicateMovement, DuplicateOmission, DuplicateSourceRow,
    PostTableDataResponse, RecordDuplicateRequest, RecordDuplicateResponse,
};
use prost::Message;
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Row, Transaction};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::auth::rbac::{self, action};
use super::value_overrides::OverrideWrite;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::link_paths::{LinkDisplayCache, RowLink, row_links};
use crate::catalog::shared::row_data::{
    ColumnNames, PhysicalRow, physical_column_definitions, read_stored_row, stored_row_select,
};
use crate::catalog::shared::table_resolution::{require_data_scope, resolve_visible_table};
use crate::catalog::shared::table_source::{self, quote};
use crate::column_types::conversion::SavedConversion;
use crate::db::DatabaseContext;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::script_support::link_resolution::LinkResolver;
use crate::steel::builtins::functions::{QuantityLedgerOperation, ScriptLedgerAmount, ScriptLedgerEffects};
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::models::{ColumnDeclaration, is_ledger_backed, parse_link_mode};
use crate::tables_data::grpc::UserTablePreferences;
use crate::tables_data::row_locks::owned_child_links;

use super::ledger_correction::{value_change, value_mode};
use super::link_projections::{self, LinkWrites};
use super::dependents::Pending;
use super::post_table_data::{IncomingRow, TransactionalInsert, insert_row_in_transaction_with_options};

const MAX_ROWS: usize = 1_000;

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-duplicate-stale")
}

fn unsupported() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-duplicate-unsupported")
}

/// The server reads these from the original row inside the transaction.
/// Never accept an arbitrary historical pin or projected value from a caller.
#[derive(Clone, Default)]
pub(crate) struct OriginalTerms {
    // Version column -> (link column, original id, version).
    versions: HashMap<String, (String, i64, i64)>,
    // Projection column -> (root version column, original projected value).
    values: HashMap<String, (String, Cell)>,
}

impl OriginalTerms {
    pub(super) fn apply(&self, data: &PhysicalRow<Cell>, writes: &mut LinkWrites) {
        let retained = |column: &str| {
            self.versions.get(column).and_then(|(link, id, version)| {
                (data.get(link).and_then(Cell::link_id) == Some(*id)).then_some(*version)
            })
        };
        for (column, version) in &mut writes.versions {
            if let Some(original) = retained(column) {
                *version = Some(original);
            }
        }
        for projection in &mut writes.projections {
            if let Some((column, value)) = self.values.get(&projection.output_physical_name)
                && retained(column).is_some()
            {
                projection.cell = value.clone();
            }
        }
    }
}

pub(crate) struct LedgerReview<'a> {
    role: &'a str,
    owner_column: Option<String>,
    movements: &'a mut Vec<DuplicateMovement>,
    pub(super) omit_postings: bool,
}

impl LedgerReview<'_> {
    /// Only the remapped owner link is a new target. A second link to the
    /// same table can still post to a specific existing row.
    pub(super) async fn inspect<'a>(
        self,
        tx: &mut Transaction<'_, Postgres>,
        table: i64,
        row: &PhysicalRow<Cell>,
        effects: impl Iterator<Item = &'a ScriptLedgerEffects> + Send,
    ) -> Result<bool, Status> {
        let mut pending = Vec::new();
        for set in effects {
            for effect in &set.quantity {
                let subtract = effect.operation == QuantityLedgerOperation::Subtract;
                let delta = match effect.amount {
                    ScriptLedgerAmount::Quantity(value) => Cell::Decimal(if subtract { -value } else { value }),
                    ScriptLedgerAmount::Money(value) => Cell::Money(if subtract { -value } else { value }),
                };
                pending.push((&effect.target_table, &effect.target_column, delta, None));
            }
            for effect in &set.boolean {
                pending.push((&effect.target_table, &effect.target_column, Cell::Boolean(effect.value), None));
            }
            for effect in &set.enumeration {
                pending.push((&effect.target_table, &effect.target_column, Cell::Text(effect.option.clone()), Some(effect.date.into())));
            }
        }
        let mut movements = Vec::with_capacity(pending.len());
        if !pending.is_empty() {
            let resolver = LinkResolver::load(tx, table).await.map_err(Status::from)?;
            for (link, physical, mut value, effective_on) in pending {
                let target = resolver.resolve_stored(link).map_err(Status::from)?;
                let id = target.target_table_id;
                rbac::authorize_catalogue_on(tx, self.role, id, action::READ).await?;
                let columns = load_table_column_mappings(&mut **tx, id, &[]).await.map_err(internal)?;
                let column = ColumnNames::from_mappings(&columns)?.alias(physical)?.to_owned();
                let visible = crate::capabilities::for_table_on(tx, id).await?
                    .column_visibility(&target.target_table, &columns)?;
                if !visible.is_visible(&column) {
                    return Err(crate::i18n::status(Code::PermissionDenied, "server-duplicate-hidden"));
                }
                if let Cell::Text(option) = &mut value {
                    let aliases = crate::catalog::shared::option_aliases::load_output_aliases(&mut **tx, id).await?;
                    if let Some(alias) = aliases.get(&column).and_then(|values| values.get(option.as_str())) {
                        *option = alias.clone();
                    }
                }
                let target_id = if self.owner_column.as_ref() == Some(link) {
                    None
                } else {
                    Some(row.get(link).and_then(Cell::link_id).ok_or_else(stale)?)
                };
                movements.push(DuplicateMovement {
                    table_name: target.target_table, column, target_id,
                    value: Some(value.to_proto()), effective_on,
                });
            }
        }
        let omit = self.omit_postings && !movements.is_empty();
        *self.movements = movements;
        Ok(omit)
    }
}

struct PlannedRow {
    original_id: i64,
    table_name: String,
    // The inserted parent's id and the physical owner column.
    owner: Option<(i64, String)>,
    data: PhysicalRow<Cell>,
    modes: HashMap<String, OverrideWrite>,
    terms: OriginalTerms,
    stored_instants: HashSet<String>,
}

struct Writer<'a> {
    db: &'a DatabaseContext,
    request: &'a RecordDuplicateRequest,
    role: &'a str,
    actor: Uuid,
    preferences: &'a UserTablePreferences,
    indexer: &'a mpsc::Sender<IndexCommand>,
}

impl Writer<'_> {
    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        mut item: PlannedRow,
        rates: &[SavedConversion],
        movements: &mut Vec<DuplicateMovement>,
        cache: &mut LinkDisplayCache,
        pending: &mut Pending,
    ) -> Result<PostTableDataResponse, Status> {
        let omit_postings = item.owner.is_some() && !self.request.include_posting_children;
        let owner_column = item.owner.map(|(owner_id, column)| {
            item.data.insert(column.clone(), Cell::Link { id: owner_id, version: None });
            column
        });
        let row = IncomingRow::Duplicate {
            data: item.data,
            modes: item.modes,
            stored_instants: item.stored_instants,
            original: (!self.request.refresh_copied).then_some((item.original_id, item.terms)),
            rates,
            review: LedgerReview { role: self.role, owner_column, movements, omit_postings },
        };
        insert_row_in_transaction_with_options(
            self.db, tx, TransactionalInsert {
                profile_name: self.request.profile_name.clone(),
                table_name: item.table_name,
                row,
                actor: self.actor,
                user_timezone: self.preferences.timezone.clone(),
                phone_country: Some(self.preferences.phone_country.clone()),
            },
            self.indexer, cache, None, Some(pending),
        ).await
    }
}

struct InsertedRow {
    id: i64,
    new_id: i64,
    original: PhysicalRow<Cell>,
    original_rates: Vec<SavedConversion>,
    inherited: HashSet<String>,
    expected_modes: HashMap<String, OverrideWrite>,
}

/// Hold the source values stable while the scheduler completes the copy.
/// Review only after every included descendant and contribution is present.
struct ReviewTable {
    table_id: i64,
    owner_column: Option<String>,
    source: table_source::TableSource,
    columns: Vec<TableColumnMapping>,
    visible: crate::capabilities::ColumnVisibility,
    links: HashMap<i64, RowLink>,
    rates: super::rate_history::Rates,
    scripts: HashMap<String, ScriptEnforcement>,
    copied: HashMap<String, String>,
    pin_columns: BTreeMap<String, String>,
    select: String,
    required: HashSet<String>,
    types: HashMap<String, FieldType>,
    overrides: Vec<link_projections::OverridableValue>,
    stored_copies: HashMap<i64, HashMap<String, link_projections::StoredCopy>>,
    rows: Vec<InsertedRow>,
}

struct Selection {
    table_id: i64,
    // Original parent ids mapped to the new owners in this transaction.
    parent: Option<(String, BTreeMap<i64, i64>)>,
}

struct Plan {
    written: Vec<IndexCommand>,
    root: PostTableDataResponse,
    preview: RecordDuplicateResponse,
}

/// Sequence values consumed by a rolled-back preview cannot repeat on apply.
/// Use negative local IDs for the rows and movements the plan itself creates,
/// leaving every existing source ID, including nested field pins, exact.
#[derive(Default)]
struct GeneratedIds {
    rows: HashMap<(i64, i64), i64>,
    movements: HashMap<i64, i64>,
}

impl GeneratedIds {
    fn normalize(&self, positions: &mut super::link_positions::Positions) {
        for position in positions.values_mut() {
            if let Some(local) = self.rows.get(&(position.table, position.id)) {
                position.id = *local;
                // Generated labels may include the newly allocated ID.
                position.label = None;
            }
            for entry in position.ledger_entry_ids.values_mut().flatten() {
                if let Some(local) = self.movements.get(entry) {
                    *entry = *local;
                }
            }
            self.normalize(&mut position.links);
        }
    }
}

/// For a chain of projected links, the physical pin is on the first stored
/// link. Traverse columns only, so a table referencing itself is harmless.
fn copied_roots(
    projections: &HashMap<String, (String, LinkMode)>,
) -> Result<HashMap<String, String>, Status> {
    let mut roots = HashMap::new();
    for (output, (link, mode)) in projections {
        if *mode != LinkMode::Copied {
            continue;
        }
        let mut current = link;
        let mut seen = HashSet::new();
        while let Some((parent, _)) = projections.get(current) {
            if !seen.insert(current) {
                return Err(unsupported());
            }
            current = parent;
        }
        roots.insert(output.clone(), current.clone());
    }
    Ok(roots)
}

fn payload_hash(request: &RecordDuplicateRequest, actor: Uuid) -> Result<Vec<u8>, Status> {
    // Protobuf map order is unspecified. A retry or confirmation may arrive
    // with an identical draft in a different wire order.
    let fields = request.data.iter().collect::<BTreeMap<_, _>>();
    let bytes = serde_json::to_vec(&(
        "duplicate-record", actor, &request.profile_name, &request.table_name,
        request.id, request.expected_revision, fields, request.include_posting_children, request.refresh_copied,
    )).map_err(internal)?;
    Ok(Sha256::digest(bytes).to_vec())
}

async fn plan(
    tx: &mut Transaction<'_, Postgres>,
    writer: &Writer<'_>,
    root_id: i64,
    schema_id: i64,
    payload: &[u8],
) -> Result<Plan, Status> {
    let (request, role) = (writer.request, writer.role);
    let mut cache = LinkDisplayCache::default();
    let mut pending = Pending::default();
    let mut tables = Vec::new();
    let mut examined = 0;
    let mut digest = Sha256::new();
    digest.update(payload);
    let mut written = Vec::new();
    let mut generated = GeneratedIds::default();
    let mut root = None;
    let mut preview = RecordDuplicateResponse::default();
    let mut queue = VecDeque::from([Selection { table_id: root_id, parent: None }]);
    let mut visited = HashSet::new();
    while let Some(Selection { table_id, parent }) = queue.pop_front() {
        if !visited.insert(table_id) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        rbac::authorize_catalogue_on(tx, role, table_id, action::READ).await?;
        let (kind, revision, stored): (ManagedTableKind, i64, serde_json::Value) = sqlx::query_as(
            "SELECT table_kind, row_revision, columns FROM table_definitions
             WHERE id = $1 AND schema_id = $2 AND NOT deleted FOR SHARE",
        ).bind(table_id).bind(schema_id).fetch_one(&mut **tx).await.map_err(internal)?;
        let source = table_source::load(&mut **tx, table_id).await?;
        if source.storage.is_some() || kind != ManagedTableKind::Dynamic {
            return Err(unsupported());
        }
        digest.update(serde_json::to_vec(&(table_id, revision)).map_err(internal)?);
        let (selector, ids) = match &parent {
            Some((column, indices)) => (quote(column), indices.keys().copied().collect::<Vec<_>>()),
            None => ("id".to_string(), vec![request.id]),
        };
        // The parent lock serializes changes of membership, including moves.
        // Lock physical rows separately from reading their projected values.
        let mut membership: Vec<(i64, i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, row_revision, {selector} FROM {}
             WHERE {selector} = ANY($1) AND NOT deleted AND {}
             ORDER BY id LIMIT $2 FOR SHARE",
            source.physical_relation(), source.scope_predicate(),
        )))
        .bind(&ids).bind((MAX_ROWS - examined + 1) as i64)
        .fetch_all(&mut **tx).await.map_err(internal)?;
        examined += membership.len();
        if examined > MAX_ROWS {
            return Err(crate::i18n::status_args(Code::ResourceExhausted, "server-duplicate-limit",
                &[("limit", MAX_ROWS.to_string())]));
        }
        if parent.is_none() && membership.first().map(|(_, rev, _)| *rev) != Some(request.expected_revision) {
            return Err(stale());
        }
        if membership.is_empty() {
            continue;
        }
        digest.update(serde_json::to_vec(&membership).map_err(internal)?);

        let can_post = super::ledger_review::can_post(tx, table_id).await?;
        // Skip active contributions before preparing any copied inputs. An
        // omitted receipt may reference retired data or require permissions
        // that are irrelevant when creating just the card.
        let mut omitted = 0;
        if can_post && parent.is_some() && !request.include_posting_children {
            let ids = membership.iter().map(|(id, _, _)| *id).collect::<Vec<_>>();
            let posting: HashSet<i64> = sqlx::query_scalar(
                "SELECT source_row_id FROM quantity_ledger_contributions
                 WHERE source_table_definition_id = $1 AND source_row_id = ANY($2) AND signed_amount <> 0
                 UNION ALL
                 SELECT source_row_id FROM boolean_ledger_contributions
                 WHERE source_table_definition_id = $1 AND source_row_id = ANY($2)
                 UNION ALL
                 SELECT source_row_id FROM enum_ledger_contributions
                 WHERE source_table_definition_id = $1 AND source_row_id = ANY($2)",
            ).bind(table_id).bind(&ids).fetch_all(&mut **tx).await.map_err(internal)?
                .into_iter().collect();
            membership.retain(|(id, _, _)| !posting.contains(id));
            omitted = (ids.len() - membership.len()) as u32;
            if membership.is_empty() {
                preview.omitted.push(DuplicateOmission { table_name: source.relation, count: omitted });
                continue;
            }
        }
        rbac::authorize_catalogue_on(tx, role, table_id, action::INSERT).await?;

        let stored: Vec<ColumnDefinition> = serde_json::from_value(stored).map_err(internal)?;
        let columns = load_table_column_mappings(&mut **tx, table_id, &stored).await.map_err(internal)?;
        let names = ColumnNames::from_mappings(&columns)?;
        let visible = crate::capabilities::for_table_on(tx, table_id).await?
            .column_visibility(&source.relation, &columns)?;
        // An explicitly empty cell is inherited just like any other manual cell.
        let ids = membership.iter().map(|(id, _, _)| *id).collect::<Vec<_>>();
        let scripts = sqlx::query_as::<_, (String, String)>(
            "SELECT target_column, enforcement FROM table_scripts WHERE table_definitions_id = $1",
        ).bind(table_id).fetch_all(&mut **tx).await.map_err(internal)?
            .into_iter().map(|(column, enforcement)| {
                let mode = ScriptEnforcement::try_from(enforcement).map_err(internal)?;
                Ok((column, mode))
            }).collect::<Result<HashMap<_, _>, Status>>()?;
        let mut manual = HashMap::<i64, HashSet<String>>::new();
        for (row, column) in sqlx::query_as::<_, (i64, String)>(
            "SELECT row_id, target_column FROM table_row_value_overrides
             WHERE table_definition_id = $1 AND row_id = ANY($2)",
        ).bind(table_id).bind(&ids).fetch_all(&mut **tx).await.map_err(internal)? {
            manual.entry(row).or_default().insert(column);
        }
        let projection_rows: Vec<(String, String, i16)> = sqlx::query_as(
            "SELECT output.physical_name, link.physical_name, projection.mode
             FROM table_definition_link_projections projection
             JOIN table_definition_columns output ON output.id = projection.output_column_id
             JOIN table_definition_columns link ON link.id = projection.link_column_id
             WHERE output.table_definition_id = $1",
        ).bind(table_id).fetch_all(&mut **tx).await.map_err(internal)?;
        let projections = projection_rows.into_iter()
            .map(|(output, link, mode)| Ok((output, (link, parse_link_mode(mode)?))))
            .collect::<Result<HashMap<_, _>, Status>>()?;
        let copied = copied_roots(&projections)?;
        let links = row_links(tx, table_id).await?;
        let rates = super::rate_history::Rates::load(tx, table_id, &columns).await?;
        let selectors = rates.columns.iter().filter_map(|column| column.selectors.as_ref())
            .flat_map(|local| [&local.mode, &local.date, &local.rate])
            .collect::<HashSet<_>>();
        let mut editable = HashSet::new();
        let mut types = HashMap::new();
        let mut unique = HashSet::new();
        for column in physical_column_definitions(&stored, &columns)? {
            let column = ColumnDeclaration::from_request(column)?;
            let name = &column.name;
            if common::system_column::is_system_column(name)
                || scripts.get(name).is_some_and(|mode| mode.is_strict())
                || is_ledger_backed(&column) || projections.contains_key(name)
            {
                continue;
            }
            let mapping = columns.iter().find(|c| &c.physical_name == name).ok_or_else(unsupported)?;
            if rates.proof(name) { continue }
            if !mapping.accepts_record_input() && !mapping.field_type.is_currency() && !selectors.contains(name) {
                continue;
            }
            if !visible.is_visible(&mapping.display_name) {
                return Err(crate::i18n::status(Code::PermissionDenied, "server-duplicate-hidden"));
            }
            if column.unique {
                unique.insert(name.clone());
            }
            editable.insert(name.clone());
            types.insert(name.clone(), mapping.field_type.clone());
        }
        let mut pin_columns = BTreeMap::new();
        for mapping in &columns {
            let name = &mapping.physical_name;
            // Strict outputs are read for the before/after comparison only.
            // They never enter the editable inputs supplied to the writer.
            if scripts.contains_key(name) {
                types.insert(name.clone(), mapping.field_type.clone());
            }
            if copied.contains_key(name) {
                if !visible.is_visible(&mapping.display_name) {
                    return Err(crate::i18n::status(Code::PermissionDenied, "server-duplicate-hidden"));
                }
                types.insert(name.clone(), mapping.field_type.clone());
            }
            if editable.contains(name) && let Some(link) = links.get(&mapping.id)
                && (link.mode == LinkMode::Copied || copied.values().any(|root| root == name))
            {
                pin_columns.insert(name.clone(), link.version_column.clone());
                types.insert(link.version_column.clone(), FieldType::BigInt);
            }
        }
        let required = types.keys().cloned().chain(["id".to_owned()]).collect::<HashSet<_>>();
        let (select, _) = stored_row_select(tx, table_id, &required, &types, &columns, "live.").await?;
        let overrides = link_projections::overridable_values(tx, table_id).await?;
        let stored_copies = link_projections::stored_copies(tx, table_id, &overrides, &ids).await?;
        let live_rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {select} FROM {} live WHERE id = ANY($1) AND NOT deleted ORDER BY id",
            source.read_sql(),
        ))).bind(&ids).fetch_all(&mut **tx).await.map_err(internal)?;
        if live_rows.len() != membership.len() {
            return Err(stale());
        }
        let mut indices = BTreeMap::new();
        let mut rows = Vec::new();
        for (row, (id, _, parent_id)) in live_rows.into_iter().zip(membership) {
            if row.try_get::<i64, _>("id").map_err(internal)? != id {
                return Err(stale());
            }
            let owner = match &parent {
                Some((column, indices)) => Some((*indices.get(&parent_id).ok_or_else(stale)?, column.clone())),
                None => None,
            };
            let original = read_stored_row(&row, &required, &types, &columns)?;
            let original_rates = rates.read(tx, &source, id).await?;
            let mut data = original.clone();
            // Editable unique keys must come from the draft. A child's unique
            // owner key is remapped to the new parent below.
            let previous = stored_copies.get(&id);
            let inherited = manual.remove(&id).unwrap_or_default();
            data.retain(|column, _| {
                if copied.contains_key(column) {
                    inherited.contains(column)
                } else {
                    editable.contains(column) && !unique.contains(column)
                        && (!scripts.contains_key(column) || inherited.contains(column))
                }
            });
            // The applied date in automatic and saved-rate modes is an
            // output, even if the draft switches to a date selector.
            for (column, saved) in rates.columns.iter().zip(&original_rates) {
                if let Some(local) = &column.selectors && matches!(saved.rate_mode, RateMode::None | RateMode::Rate) {
                    data.remove(&local.date);
                }
            }
            let mut modes = data.keys().filter(|name| inherited.contains(*name))
                .map(|name| (name.clone(), OverrideWrite::Manual)).collect::<HashMap<_, _>>();
            let mut stored_instants = HashSet::new();
            for (name, field_type) in &types {
                if matches!(field_type, FieldType::Instant(_))
                    && let Some(Cell::Temporal(value)) = data.get(name)
                {
                    let utc = crate::column_types::temporal::stored_instant_input(value)?;
                    data.insert(name.clone(), Cell::Temporal(utc));
                    stored_instants.insert(name.clone());
                }
            }
            if parent.is_none() {
                let (supplied, choices) = super::value_overrides::write_cells(request.data.clone(), &names)?;
                crate::column_types::conversion::reject_user_writes(&columns, &supplied, &names)?;
                // Disabling a selector clears its previously copied input.
                // An explicitly supplied value still goes through validation.
                for column in rates.columns.iter().filter_map(|column| column.selectors.as_ref()) {
                    if let Some(Cell::Text(mode)) = supplied.get(&column.mode)
                        && let Ok(mode) = RateMode::parse(mode)
                    {
                        if matches!(mode, RateMode::None | RateMode::Rate) {
                            data.remove(&column.date);
                        }
                        if matches!(mode, RateMode::None | RateMode::Date) && !modes.contains_key(&column.rate) {
                            data.remove(&column.rate);
                        }
                    }
                }
                let is_copy = |name: &str| overrides.iter().any(|field| field.output == name);
                super::value_overrides::validate_modes(&choices, &supplied, &names, |name| {
                    super::value_overrides::target(name, &overrides, || {
                        scripts.get(name).is_some_and(|mode| !mode.is_strict())
                    })
                })?;
                for column in supplied.keys().chain(choices.keys()) {
                    if !editable.contains(column) && !is_copy(column) {
                        return Err(crate::i18n::status_args(Code::InvalidArgument, "server-duplicate-input",
                            &[("column", names.alias(column)?.to_owned())]));
                    }
                    stored_instants.remove(column);
                }
                for (column, mode) in choices {
                    // Explicit choices replace inherited intent even at equal values.
                    data.remove(&column);
                    modes.insert(column, mode);
                }
                data.extend(supplied.into_inner());
            }
            let mut terms = OriginalTerms::default();
            for (name, version_column) in &pin_columns {
                // A remapped parent and an explicitly changed reference both
                // have to resolve their own terms, never those of the old id.
                if owner.as_ref().is_some_and(|(_, column)| column == name) {
                    continue;
                }
                let Some(old_id) = original.get(name).and_then(Cell::link_id) else { continue };
                if data.get(name).and_then(Cell::link_id) != Some(old_id) {
                    continue;
                }
                // A custom rate is itself a COPIED link. A new basis or
                // selector must resolve the current version of that link.
                if rates.columns.iter().zip(&original_rates).any(|(column, saved)| {
                    let Some(local) = &column.selectors else { return false };
                    if &local.rate != name { return false }
                    let changed = |key: &str| data.get(key) != original.get(key);
                    column.date.as_deref().is_some_and(changed) || changed(&local.mode)
                        || (matches!(saved.rate_mode, RateMode::Date | RateMode::DateAndRate) && changed(&local.date))
                        || column.row_currency.stored_currency_column().is_some_and(changed)
                        || column.member.as_ref().is_some_and(|member| matches!(data.get(&member.amount), Some(Cell::Money(value))
                            if saved.currency.as_deref() != Some(value.currency().iso_alpha_code)))
                }) {
                    continue;
                }
                if let Some(Cell::Integer(version)) = original.get(version_column) {
                    terms.versions.insert(version_column.clone(), (name.clone(), old_id, *version));
                }
            }
            for (output, link) in &copied {
                let Some(version) = pin_columns.get(link) else { continue };
                if !terms.versions.contains_key(version) { continue }
                let old = previous.and_then(|m| m.get(output)).map(|pair| &pair.copied)
                    .unwrap_or(&original[output]);
                terms.values.insert(output.clone(), (version.clone(), old.clone()));
            }
            let can_refresh = !terms.versions.is_empty() || rates.columns.iter().zip(&original_rates)
                .any(|(column, saved)| column.selectors.is_some() && saved.currency.is_some()
                    && saved.currency.as_deref() != Some(column.target.iso_alpha_code));
            let expected_modes = modes.clone();
            let item = PlannedRow {
                original_id: id, table_name: source.relation.clone(), owner, data, modes, terms, stored_instants,
            };
            let mut movements = Vec::new();
            let inserted = writer.apply(tx, item, &original_rates, &mut movements, &mut cache, &mut pending).await?;
            if parent.is_some() && !request.include_posting_children && !movements.is_empty() {
                omitted += 1;
                continue;
            }
            let new_id = inserted.inserted_id;
            if new_id < 1 { return Err(stale()) }
            if parent.is_none() { root = Some(inserted); }
            indices.insert(id, new_id);
            written.push(IndexCommand::AddOrUpdate(IndexCommandData {
                profile_name: request.profile_name.clone(), table_name: source.relation.clone(), row_id: new_id,
            }));
            preview.can_refresh_copied |= can_refresh;
            generated.rows.insert((table_id, new_id), -id);
            rows.push(InsertedRow { id, new_id, original, original_rates, inherited, expected_modes });
        }
        if omitted > 0 {
            preview.omitted.push(DuplicateOmission { table_name: source.relation.clone(), count: omitted });
        }
        if indices.is_empty() {
            continue;
        }
        for (child, _, owner) in owned_child_links(tx, table_id, schema_id).await? {
            queue.push_back(Selection { table_id: child, parent: Some((owner, indices.clone())) });
        }
        tables.push(ReviewTable {
            table_id, owner_column: parent.map(|(column, _)| column), source, columns, visible, links,
            rates, scripts, copied, pin_columns, select, required, types, overrides, stored_copies, rows,
        });
    }

    let (_, posted) = Box::pin(pending.settle(tx, &request.profile_name, Some(writer.actor), None)).await?;
    let mut root = root.ok_or_else(stale)?;
    for ReviewTable {
        table_id, owner_column, source, columns, visible, links, rates, scripts,
        copied, pin_columns, select, required, types, overrides, stored_copies, rows,
    } in tables {
        for InsertedRow { id, new_id, original, original_rates, inherited, expected_modes } in rows {
            let previous = stored_copies.get(&id);
            let mut reviewed = DuplicateSourceRow {
                table_name: source.relation.clone(), id, ..Default::default()
            };
            if table_id == root_id {
                root.row_revision = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT row_revision FROM {} WHERE id = $1", source.physical_relation(),
                ))).bind(new_id).fetch_one(&mut **tx).await.map_err(internal)?;
            }
            if let Some(proposal) = posted.get(&(table_id, new_id)) {
                let ledger = LedgerReview {
                    role, owner_column: owner_column.clone(), movements: &mut reviewed.movements,
                    omit_postings: owner_column.is_some() && !request.include_posting_children,
                };
                if proposal.review_duplicate(tx, ledger).await? {
                    return Err(crate::i18n::status(Code::FailedPrecondition, "server-duplicate-movements-changed"));
                }
            }
            if !rates.columns.is_empty() {
                let saved = rates.read(tx, &source, new_id).await?;
                let mut proof = Vec::new();
                reviewed.conversions = rates.review(
                    tx, role, &request.profile_name, &source.relation, &visible, id,
                    crate::capabilities::RowMutation::Insert, &original_rates, &saved, &mut proof,
                ).await?;
                digest.update(proof);
                // A copied owner position can contain a nested proof link.
                // Its identity is local, just like the new owner's identity.
                for (column, saved) in rates.columns.iter().zip(saved) {
                    let proof = column.member.as_ref().and_then(|member| saved.link.map(|id| (&member.link, id)));
                    if let Some((name, receipt)) = proof {
                        let target = columns.iter().find(|mapping| &mapping.physical_name == name)
                            .and_then(|mapping| links.get(&mapping.id)).ok_or_else(unsupported)?.target;
                        let local = -(generated.rows.len() as i64) - 1;
                        generated.rows.entry((target, receipt)).or_insert(local);
                    }
                }
            }
            if !reviewed.movements.is_empty() {
                let entries = sqlx::query_scalar::<_, i64>(
                    "SELECT id FROM quantity_ledger WHERE schema_id = $1
                     AND source_table_definition_id = $2 AND source_row_id = $3 ORDER BY id",
                ).bind(schema_id).bind(table_id).bind(new_id)
                    .fetch_all(&mut **tx).await.map_err(internal)?;
                for entry in entries {
                    let local = -(generated.movements.len() as i64) - 1;
                    generated.movements.insert(entry, local);
                }
            }
            if !links.is_empty() {
                let mut positions = super::link_positions::stored(tx, table_id, new_id).await?;
                generated.normalize(&mut positions);
                digest.update(serde_json::to_vec(&positions).map_err(internal)?);
            }
            if !copied.is_empty() || !scripts.is_empty() || !pin_columns.is_empty() {
                let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "SELECT {select} FROM {} live WHERE id = $1", source.read_sql(),
                ))).bind(new_id).fetch_one(&mut **tx).await.map_err(internal)?;
                let saved = read_stored_row(&row, &required, &types, &columns)?;
                let modes = super::value_overrides::manual_modes(tx, table_id, new_id).await?;
                // Verify intent separately. The preview below binds the actual normalized
                // values to confirmation, including canonical instants and aliased options.
                if expected_modes.iter().any(|(name, mode)| {
                    modes.get(name).copied() != Some(*mode == OverrideWrite::Manual)
                }) { return Err(stale()) }
                let mut copies = link_projections::stored_copies(tx, table_id, &overrides, &[new_id]).await?;
                let updated = copies.remove(&new_id);
                for version in pin_columns.values() {
                    digest.update(serde_json::to_vec(&saved[version].to_proto()).map_err(internal)?);
                }
                for column in &columns {
                    let name = &column.physical_name;
                    if !copied.contains_key(name) && !scripts.contains_key(name) {
                        continue;
                    }
                    let (old, new) = (&original[name], &saved[name]);
                    let manual = scripts.get(name).and_then(|mode| (!mode.is_strict()).then(|| inherited.contains(name)));
                    let before = value_mode(manual, previous.and_then(|values| values.get(name)));
                    let after = value_mode(modes.get(name).copied(), updated.as_ref().and_then(|values| values.get(name)));
                    digest.update(serde_json::to_vec(&(name, old.to_proto(), new.to_proto(), before, after)).map_err(internal)?);
                    if let Some(change) = value_change(column, old, new, before, after) {
                        if !visible.is_visible(&column.display_name) {
                            return Err(crate::i18n::status(Code::PermissionDenied, "server-duplicate-hidden"));
                        }
                        reviewed.changes.push(change);
                    }
                }
                if let Some(previous) = previous {
                    let updated = updated.ok_or_else(stale)?;
                    reviewed.underlying_copies = super::copied_fields::underlying_changes(&columns, previous, &updated);
                }
            }
            preview.rows.push(reviewed);
        }
    }
    crate::ledgers::numeric::require_final_balances(tx).await?;
    digest.update(preview.encode_to_vec());
    preview.preview_token = format!("{:x}", digest.finalize());
    Ok(Plan { written, root, preview })
}

/// A retry must identify the same tree, draft and choice. Use the existing
/// insert key registry so a lost response never inserts a second order.
async fn reserve(
    tx: &mut Transaction<'_, Postgres>,
    actor: Uuid,
    key: Uuid,
    payload: &[u8],
    request: &RecordDuplicateRequest,
) -> Result<Option<i64>, Status> {
    let mut hash = Sha256::new();
    hash.update(payload);
    hash.update(request.preview_token.as_bytes());
    let hash = hash.finalize().to_vec();
    let reserved = sqlx::query(
        "INSERT INTO table_data_post_idempotency
            (actor_id, idempotency_key, profile_name, table_name, request_hash)
         VALUES ($1, $2, $3, $4, $5) ON CONFLICT (actor_id, idempotency_key) DO NOTHING",
    ).bind(actor).bind(key).bind(&request.profile_name).bind(&request.table_name).bind(&hash)
        .execute(&mut **tx).await.map_err(internal)?;
    if reserved.rows_affected() == 1 {
        return Ok(None);
    }
    let prior: (Vec<u8>, Option<i64>) = sqlx::query_as(
        "SELECT request_hash, inserted_id FROM table_data_post_idempotency
         WHERE actor_id = $1 AND idempotency_key = $2",
    ).bind(actor).bind(key).fetch_one(&mut **tx).await.map_err(internal)?;
    if prior.0 != hash {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-d186595a99cf"));
    }
    prior.1.map(Some).ok_or_else(stale)
}

pub(crate) async fn duplicate(
    db: &DatabaseContext,
    request: RecordDuplicateRequest,
    actor: Uuid,
    role: &str,
    preferences: &UserTablePreferences,
    indexer: &mpsc::Sender<IndexCommand>,
    operation: Option<Uuid>,
) -> Result<RecordDuplicateResponse, Status> {
    if request.id < 1 || request.expected_revision < 1 || operation.is_some() == request.preview_token.is_empty() {
        return Err(stale());
    }
    let _plans = crate::catalog::shared::read_plan_cache::read(db).await;
    let payload = payload_hash(&request, actor)?;
    let mut tx = db.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx).await.map_err(internal)?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let root = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    if let Some(key) = operation {
        for permission in [action::READ, action::INSERT] {
            rbac::authorize_catalogue_on(&mut tx, role, root.table_definition_id, permission).await?;
        }
        if let Some(new_id) = reserve(&mut tx, actor, key, &payload, &request).await? {
            return Ok(RecordDuplicateResponse { new_id, ..Default::default() });
        }
    }
    let writer = Writer { db, request: &request, role, actor, preferences, indexer };
    let Plan { written, root, mut preview } = plan(
        &mut tx, &writer, root.table_definition_id, root.schema_id, &payload,
    ).await?;
    let Some(key) = operation else {
        tx.rollback().await.map_err(internal)?;
        return Ok(preview);
    };
    if preview.preview_token != request.preview_token {
        return Err(stale());
    }

    preview.new_id = root.inserted_id;
    sqlx::query(
        "UPDATE table_data_post_idempotency SET inserted_id = $3, row_revision = $4
         WHERE actor_id = $1 AND idempotency_key = $2",
    ).bind(actor).bind(key).bind(root.inserted_id).bind(root.row_revision)
        .execute(&mut *tx).await.map_err(internal)?;
    tx.commit().await.map_err(crate::error::database)?;
    for command in written {
        notify_indexer(indexer, command);
    }
    Ok(preview)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copied_fields_inherit_the_first_stored_link_but_lookups_stay_live() {
        let edges = HashMap::from([
            ("address".into(), ("supplier".into(), LinkMode::Lookup)),
            ("city".into(), ("address".into(), LinkMode::Copied)),
            ("postcode".into(), ("address".into(), LinkMode::Lookup)),
        ]);
        assert_eq!(copied_roots(&edges).unwrap(), HashMap::from([("city".into(), "supplier".into())]));
        let cycle = HashMap::from([
            ("a".into(), ("b".into(), LinkMode::Copied)),
            ("b".into(), ("a".into(), LinkMode::Copied)),
        ]);
        assert!(copied_roots(&cycle).is_err());
    }

    #[test]
    fn retaining_a_link_preserves_its_version_while_a_new_selection_uses_the_new_target() {
        let mut terms = OriginalTerms::default();
        terms.versions.insert("col_1_version".into(), ("col_1".into(), 5, 2));
        for (id, expected) in [(5, 2), (6, 9)] {
            let data = PhysicalRow::from_storage(HashMap::from([
                ("col_1".into(), Cell::Link { id, version: None }),
            ]));
            let mut writes = LinkWrites {
                versions: vec![("col_1_version".into(), Some(9))],
                projections: Vec::new(),
            };
            terms.apply(&data, &mut writes);
            assert_eq!(writes.versions[0].1, Some(expected));
        }
    }
}

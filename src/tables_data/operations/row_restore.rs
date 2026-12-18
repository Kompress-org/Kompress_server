//! Restore compatible inputs and historical COPIED terms. The optional
//! ownership walk follows saved membership and never moves, deletes or
//! resurrects a child. Only the exact preview can be committed.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use common::field_type::FieldType;
use common::proto::kompress::table_definition::CatalogFeature;
use common::proto::kompress::tables_data::{
    PutTableDataRequest, RowRestoreChange, RowRestoreConflict, RowRestoreConflictKind,
    RowRestoreIssue, RowRestoreItem, RowRestoreKeepCurrent, RowRestoreRequest, RowRestoreResponse,
};
use prost::Message;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use super::{copied_fields, owned_history, put_table_data, row_history, row_versioning};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::option_aliases::{OutputAliases, load_output_aliases};
use crate::catalog::shared::table_resolution::{ResolvedTable, require_data_scope, resolve_visible_table};
use crate::catalog::shared::table_source::{self, TableSource, quote};
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::table_definition::lifecycle_policy::{
    TableLifecyclePolicy, declared_ledger_projection_columns_in_tx, load_table_lifecycle_policy,
};
use crate::tables_data::row_locks::{self, RowMutationKind};

const MAX_ITEMS: usize = 1_000;

fn incomplete() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-row-restore-incomplete")
}

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-row-restore-stale")
}

async fn excluded(conn: &mut PgConnection, table_id: i64) -> Result<HashSet<String>, Status> {
    let derived: Vec<String> = sqlx::query_scalar(
        "SELECT target_column FROM table_scripts WHERE table_definitions_id = $1
         UNION SELECT output.physical_name
               FROM table_definition_link_projections projection
               JOIN table_definition_columns output ON output.id = projection.output_column_id
               WHERE output.table_definition_id = $1",
    ).bind(table_id).fetch_all(&mut *conn).await.map_err(internal)?;
    let mut excluded = derived.into_iter().collect::<HashSet<_>>();
    excluded.extend(declared_ledger_projection_columns_in_tx(conn, table_id).await?);
    // Module bindings can store an internal identity while accepting a
    // public key on input. Never replay one as the other.
    let bindings = crate::capabilities::registry().value_bindings(conn, table_id).await?;
    excluded.extend(bindings.import_bindings().into_iter().map(|binding| binding.physical_name.to_owned()));
    Ok(excluded)
}

fn restored_value(column: &TableColumnMapping, input: &Cell) -> Result<Cell, Status> {
    // The writer binds civil input in UTC for a restore. All other values
    // retain the variant and currency read from their original snapshot.
    if let (FieldType::Instant(_), Cell::Temporal(value)) = (&column.field_type, input) {
        return Ok(Cell::Temporal(crate::column_types::temporal::stored_instant_input(value)?));
    }
    Ok(input.clone())
}

/// Bind referenced identities and revisions to the preview. COPIED terms
/// themselves come from the verified generation inside the writer.
async fn review_link(
    conn: &mut PgConnection,
    role: &str,
    column: &TableColumnMapping,
    id: i64,
    saved: &serde_json::Value,
) -> Result<(i64, i64, i64), Status> {
    let (target, key): (i64, String) = sqlx::query_as(
        "SELECT linked_table_id, version_column_name FROM table_definition_links WHERE column_id = $1",
    ).bind(column.id).fetch_optional(&mut *conn).await.map_err(internal)?.ok_or_else(stale)?;
    rbac::authorize_catalogue_on(conn, role, target, rbac::action::READ).await?;
    if let Some(position) = saved["$link_positions"].get(&key)
        && (position["table"].as_i64() != Some(target) || position["id"].as_i64() != Some(id))
    {
        return Err(stale());
    }
    let source = table_source::load(&mut *conn, target).await?;
    let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {} linked WHERE linked.id = $1 AND NOT linked.deleted",
        source.read_sql(),
    ))).bind(id).fetch_optional(&mut *conn).await.map_err(internal)?.ok_or_else(stale)?;
    Ok((target, id, revision))
}

struct Table {
    target: ResolvedTable,
    source: TableSource,
    schema_revision: i64,
    policy: TableLifecyclePolicy,
    columns: Vec<TableColumnMapping>,
    aliases: OutputAliases,
    visibility: crate::capabilities::ColumnVisibility,
    ignored: HashSet<String>,
    posting_inputs: HashSet<String>,
}

impl Table {
    async fn load(
        tx: &mut Transaction<'_, Postgres>,
        target: ResolvedTable,
        source: TableSource,
    ) -> Result<Arc<Self>, Status> {
        let id = target.table_definition_id;
        crate::catalog::shared::features::require(&mut **tx, id, CatalogFeature::SaveRowVersions).await?;
        if source.storage.is_some() {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-restore-module"));
        }
        let schema_revision: i64 = sqlx::query_scalar(
            "SELECT row_revision FROM table_definitions WHERE id = $1 AND schema_id = $2 AND NOT deleted FOR SHARE",
        ).bind(id).bind(target.schema_id).fetch_one(&mut **tx).await.map_err(internal)?;
        let policy = load_table_lifecycle_policy(&mut **tx, id).await?;
        let columns = load_table_column_mappings(&mut **tx, id, &[]).await.map_err(internal)?;
        let visibility = crate::capabilities::for_table_on(tx, id).await?
            .column_visibility(&target.table_name, &columns)?;
        let aliases = load_output_aliases(&mut **tx, id).await?;
        let mut ignored = excluded(tx, id).await?;
        ignored.extend(policy.owner_link_column.iter().cloned());
        let mut posting_inputs = HashSet::new();
        for posting in crate::ledgers::posting::load(&mut **tx, id).await? {
            posting_inputs.extend(posting.row_columns().map(str::to_owned));
        }
        Ok(Arc::new(Self {
            target, source, schema_revision, policy, columns, aliases, visibility, ignored, posting_inputs,
        }))
    }

    async fn current(&self, conn: &mut PgConnection, id: i64) -> Result<row_history::Live, Status> {
        row_history::live_fields(conn, &self.target, &self.source, id, &self.columns, &self.visibility)
            .await?.ok_or_else(row_history::missing)
    }
}

struct Member {
    table: Arc<Table>,
    id: i64,
    version: i64,
    // Root changes live directly on the response.
    slot: Option<usize>,
}

struct Edit {
    member: Member,
    before: row_history::Live,
    update: PutTableDataRequest,
    pins: HashSet<String>,
    sources: copied_fields::RestoreSources,
    manual_before: BTreeMap<String, bool>,
    manual_modes: HashMap<String, bool>,
    expected: BTreeMap<i64, Cell>,
}

impl Edit {
    fn writes(&self) -> bool {
        !self.update.data.is_empty() || !self.pins.is_empty() || !self.manual_modes.is_empty()
    }

    /// Show actual effective values, including script outputs and overrides.
    /// A change in the source alone still needs explicit approval.
    async fn actual_changes(
        &self,
        conn: &mut PgConnection,
    ) -> Result<(row_history::Live, Vec<RowRestoreChange>), Status> {
        let table = &self.member.table;
        let after = table.current(conn, self.member.id).await?;
        // Matching effective values alone does not prove that removing an
        // override later will reveal the same original copy.
        if !self.pins.is_empty() && !copied_fields::restore_changed(
            conn, table.target.table_definition_id, self.member.id, self.member.version,
        ).await?.is_empty() {
            return Err(stale());
        }
        let modes = super::script_overrides::manual_modes(
            conn, table.target.table_definition_id, self.member.id,
        ).await?;
        if self.manual_modes.iter().any(|(name, manual)| modes.get(name) != Some(manual)) {
            return Err(stale());
        }
        let fields = after.fields.iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
        let mut changes = Vec::new();
        for before in &self.before.fields {
            let now = fields.get(&before.id).ok_or_else(stale)?;
            let source_changed = self.pins.contains(&before.physical);
            if table.policy.owner_link_column.as_ref() == Some(&before.physical) && before.value != now.value {
                return Err(incomplete());
            }
            if let Some(expected) = self.expected.get(&before.id)
                && (expected != &now.value || before.currency != now.currency)
            {
                return Err(stale());
            }
            let manual_before = self.manual_before.get(&before.physical).copied();
            let manual_after = modes.get(&before.physical).copied();
            if common::system_column::is_system_column(&before.physical)
                || (!source_changed && manual_before == manual_after && before.value == now.value && before.currency == now.currency)
            {
                continue;
            }
            let (copy_before, copy_after) = self.sources.get(&before.physical).cloned().unwrap_or_default();
            changes.push(RowRestoreChange {
                copy_before, copy_after, manual_before, manual_after,
                column: before.name.clone(),
                before: Some(before.public_cell(&table.aliases, &before.name).to_proto()),
                after: Some(now.public_cell(&table.aliases, &before.name).to_proto()),
                field_type: row_history::public_type(&before.field_type).into(),
                source_changed,
            });
        }
        Ok((after, changes))
    }
}

fn limit() -> Status {
    crate::i18n::status(Code::ResourceExhausted, "server-row-restore-limit")
}

fn add_item(
    response: &mut RowRestoreResponse,
    table: &str,
    id: i64,
    version: i64,
    issue: RowRestoreIssue,
) -> Result<usize, Status> {
    let slot = response.items.len();
    if slot >= MAX_ITEMS { return Err(limit()) }
    response.items.push(RowRestoreItem {
        table_name: table.to_owned(), id, version, issue: issue.into(), ..Default::default()
    });
    Ok(slot)
}

/// Both the table and owner column must be the same physical identities.
/// A reused table name or a newly configured ownership link cannot substitute
/// for an old collection. Lock live members and previously moved rows too.
async fn children(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    member: &Member,
    snapshot: &serde_json::Value,
    response: &mut RowRestoreResponse,
    pending: &mut VecDeque<Member>,
    tables: &mut HashMap<i64, Arc<Table>>,
) -> Result<(), Status> {
    let parent = &member.table.target;
    let groups: Vec<owned_history::SavedGroup> = match snapshot.get(owned_history::CHILDREN) {
        Some(value) => serde_json::from_value(value.clone()).map_err(crate::error::data_loss)?,
        None => Vec::new(),
    };
    let mut saved = groups.into_iter()
        .map(|group| ((group.table_id, group.column_id), group.rows))
        .collect::<BTreeMap<_, _>>();
    for (table_id, column_id, owner) in row_locks::owned_child_links(
        tx, parent.table_definition_id, parent.schema_id,
    ).await? {
        let rows = saved.remove(&(table_id, column_id)).unwrap_or_default();
        if rows.len() > MAX_ITEMS - response.items.len() { return Err(limit()) }
        let ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
        let table = if let Some(table) = tables.get(&table_id) {
            table.clone()
        } else {
            // Access to a parent cannot expose its restricted child rows.
            rbac::authorize_catalogue_on(tx, role, table_id, action::READ).await?;
            let source = table_source::load(&mut **tx, table_id).await?;
            let target = owned_history::dynamic_table(&source, table_id)?;
            if target.schema_id != parent.schema_id { return Err(stale()) }
            let table = Table::load(tx, target, source).await?;
            tables.insert(table_id, table.clone());
            table
        };
        let foreign_key = quote(&owner);
        let live: Vec<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, {foreign_key} FROM {}
             WHERE NOT deleted AND {} AND ({foreign_key} = $1 OR id = ANY($2))
             ORDER BY id LIMIT $3 FOR UPDATE",
            table.source.physical_relation(), table.source.scope_predicate(),
        ))).bind(member.id).bind(&ids).bind((MAX_ITEMS - response.items.len() + 1) as i64)
            .fetch_all(&mut **tx).await.map_err(internal)?;
        let mut live = live.into_iter().collect::<BTreeMap<_, _>>();
        for row in rows {
            let issue = match live.remove(&row.id) {
                None => RowRestoreIssue::Missing,
                Some(id) if id != member.id => RowRestoreIssue::Moved,
                Some(_) => RowRestoreIssue::Unspecified,
            };
            let slot = add_item(response, &table.target.table_name, row.id, row.version, issue)?;
            if issue == RowRestoreIssue::Unspecified {
                pending.push_back(Member {
                    table: table.clone(), id: row.id, version: row.version, slot: Some(slot),
                });
            }
        }
        for id in live.into_keys() {
            add_item(response, &table.target.table_name, id, 0, RowRestoreIssue::Extra)?;
        }
    }
    // A previous collection whose table or ownership declaration disappeared.
    for ((id, _), rows) in saved {
        if rows.is_empty() { continue }
        let name: Option<String> = sqlx::query_scalar(
            "SELECT table_name FROM table_definitions WHERE id = $1 AND schema_id = $2 AND NOT deleted",
        ).bind(id).bind(parent.schema_id).fetch_optional(&mut **tx).await.map_err(internal)?;
        let name = name.ok_or_else(incomplete)?;
        rbac::authorize_catalogue_on(tx, role, id, action::READ).await?;
        for row in rows {
            add_item(response, &name, row.id, row.version, RowRestoreIssue::Unavailable)?;
        }
    }
    Ok(())
}

// Inspect only saved identities. Columns added later have no value to restore.
// Each choice is consumed once and applies to exactly one row and schema.
fn restore_conflicts(
    historic: &BTreeMap<i64, row_history::Field>,
    live: &BTreeMap<i64, &row_history::Field>,
    aliases: &OutputAliases,
    row: RowRestoreKeepCurrent,
    decisions: &mut HashSet<RowRestoreKeepCurrent>,
) -> Vec<RowRestoreConflict> {
    historic.values().filter(|old| !common::system_column::is_system_column(&old.physical))
        .filter_map(|old| {
            let current = live.get(&old.id).copied();
            let kind = match current {
                None => RowRestoreConflictKind::Removed,
                Some(now) if old.can_restore_into(now) => return None,
                Some(now) if old.field_type == now.field_type && old.currency != now.currency =>
                    RowRestoreConflictKind::CurrencyChanged,
                Some(_) => RowRestoreConflictKind::DefinitionChanged,
            };
            let keep = RowRestoreKeepCurrent { column_id: old.id, ..row };
            let saved = old.history_field(current.map(|now| now.name.clone()));
            let current = current.map(|now| {
                let mut field = now.history_field(Some(now.name.clone()));
                field.value = Some(now.public_cell(aliases, &now.name).to_proto());
                field
            });
            Some(RowRestoreConflict {
                keep: Some(keep), kind: kind.into(), saved: Some(saved), current,
                resolved: decisions.remove(&keep),
            })
        }).collect()
}

async fn prepare(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    profile: &str,
    member: Member,
    snapshot: &serde_json::Value,
    proof: &mut Vec<u8>,
    decisions: &mut HashSet<RowRestoreKeepCurrent>,
    response: &mut RowRestoreResponse,
) -> Result<Option<Edit>, Status> {
    let table = &member.table;
    let target = &table.target;
    let id = member.id;
    let table_id = target.table_definition_id;
    let before = table.current(tx, id).await?;
    if member.slot.is_none() {
        response.current_version = before.version;
        response.row_revision = before.revision;
    }
    for value in [table_id, table.schema_revision, id, member.version, before.version, before.revision] {
        proof.extend_from_slice(&value.to_be_bytes());
    }
    let historic = row_history::saved_fields(snapshot, &table.columns, &table.visibility)?
        .into_iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
    let live = before.fields.iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
    let conflicts = restore_conflicts(&historic, &live, &table.aliases, RowRestoreKeepCurrent {
        table_id, row_id: id, version: member.version, row_revision: before.revision,
        schema_revision: table.schema_revision, column_id: 0,
    }, decisions);
    let unresolved = conflicts.iter().any(|conflict| !conflict.resolved);
    if let Some(slot) = member.slot {
        response.items[slot].conflicts = conflicts;
        if unresolved { response.items[slot].issue = RowRestoreIssue::Incompatible.into() }
    } else {
        response.conflicts = conflicts;
    }
    if unresolved { return Ok(None) }
    let plan = copied_fields::restore(tx, table_id, id, member.version).await?;
    let pins: HashSet<_> = plan.changed.into_iter().collect();
    let sources = plan.sources;
    copied_fields::authorize_restore(tx, role, table_id, &pins).await?;
    let manual_before = super::script_overrides::manual_modes(tx, table_id, id).await?;
    let mut manual_modes = HashMap::new();
    let mut expected = BTreeMap::new();
    let mut data = HashMap::new();
    let mut changes = Vec::new();
    let mut physical = Vec::new();
    let mut issue = RowRestoreIssue::Unspecified;
    for column in &table.columns {
        let (Some(old), Some(now)) = (historic.get(&column.id), live.get(&column.id)) else { continue };
        let name = &column.physical_name;
        let source_changed = pins.contains(name);
        if common::system_column::is_system_column(name) { continue }
        if !old.can_restore_into(now) {
            // Even indirect changes (for example a recalculated value) must
            // respect an explicit choice to keep the current value.
            expected.insert(column.id, now.value.clone());
            continue;
        }
        // A missing marker is not evidence that an old formula was a manual
        // value. Replay only known manual inputs on still-overridable scripts.
        let current_mode = manual_before.get(name).copied();
        let saved_mode = snapshot["$script_manual"].get(&old.physical).and_then(serde_json::Value::as_bool);
        let mode_change = saved_mode.zip(current_mode).is_some_and(|(saved, current)| saved != current);
        let script_input = (mode_change || saved_mode == Some(true) && current_mode.is_some())
            && column.accepts_record_input();
        if !source_changed && !mode_change && old.value == now.value { continue }
        if table.posting_inputs.contains(name) && (mode_change || old.value != now.value) {
            // Posting inputs are deliberately excluded in a single-record
            // restore. Never present an unchanged receipt as fully restored.
            if member.slot.is_some() { issue = RowRestoreIssue::Ledger }
            if source_changed && member.slot.is_none() {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-restore-ledger"));
            }
            continue;
        }
        let editable = column.accepts_record_input() && !table.ignored.contains(name);
        if !editable && !source_changed && !script_input { continue }
        if script_input {
            manual_modes.insert(name.clone(), saved_mode.ok_or_else(incomplete)?);
        }
        let after = old.public_cell(&table.aliases, &column.display_name);
        if (editable && old.value != now.value) || (script_input && saved_mode == Some(true)) {
            let cell = restored_value(column, &after)?;
            if let Cell::Link { id, .. } = &cell {
                let (target, key, revision) = review_link(tx, role, column, *id, snapshot).await?;
                for value in [target, key, revision] { proof.extend_from_slice(&value.to_be_bytes()) }
            }
            data.insert(column.display_name.clone(), cell.to_proto());
        }
        physical.push(name.clone());
        // Returning to automatic calculation uses the current formula.
        if !script_input || saved_mode == Some(true) {
            expected.insert(column.id, old.value.clone());
        }
        let (copy_before, copy_after) = sources.get(name).cloned().unwrap_or_default();
        changes.push(RowRestoreChange {
            copy_before, copy_after, manual_before: current_mode,
            manual_after: saved_mode.filter(|_| script_input).or(current_mode),
            column: column.display_name.clone(),
            before: Some(now.public_cell(&table.aliases, &column.display_name).to_proto()),
            after: Some(after.to_proto()),
            field_type: row_history::public_type(&column.field_type).into(), source_changed,
        });
    }
    // Reject a change to an invisible or incompatible copied field. Otherwise
    // the writer could update a position absent from the review.
    if issue == RowRestoreIssue::Unspecified && !pins.iter().all(|key| physical.contains(key)) {
        return Err(incomplete());
    }
    if member.slot.is_none() || !data.is_empty() || !pins.is_empty() || !manual_modes.is_empty() {
        let allowed = async {
            rbac::authorize_catalogue_on(tx, role, table_id, action::UPDATE).await?;
            row_locks::guard_stored_owners(tx, &table.source, table_id, &table.policy, id).await?;
            row_locks::guard_row_mutation(
                tx, target.schema_id, table_id, id, &physical, RowMutationKind::Update,
            ).await
        }.await;
        match allowed {
            Err(error) if member.slot.is_some()
                && matches!(error.code(), Code::PermissionDenied | Code::FailedPrecondition) =>
            {
                issue = RowRestoreIssue::Restricted;
            }
            result => result?,
        }
    }
    match member.slot {
        Some(slot) => {
            response.items[slot].issue = issue.into();
            response.items[slot].changes = changes;
        }
        None => response.changes = changes,
    }
    let update = PutTableDataRequest {
        profile_name: profile.to_owned(),
        table_name: target.table_name.clone(),
        id, expected_revision: before.revision, data,
    };
    Ok(Some(Edit { member, before, update, pins, sources, expected, manual_before, manual_modes }))
}

pub(crate) async fn run(
    pool: &PgPool,
    mut request: RowRestoreRequest,
    authorized_table_id: i64,
    actor: Uuid,
    role: &str,
    phone_country: &str,
    indexer: &mpsc::Sender<IndexCommand>,
    apply: bool,
) -> Result<RowRestoreResponse, Status> {
    if request.id < 1 || request.version < 1 {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-b89bcb2411b4"));
    }
    let token = std::mem::take(&mut request.preview_token);
    if apply == token.is_empty() { return Err(stale()) }
    let mut decisions = request.keep_current.iter().copied().collect::<HashSet<_>>();
    if decisions.len() != request.keep_current.len() { return Err(stale()) }
    let mut tx = pool.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx).await.map_err(internal)?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let target = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    if target.table_definition_id != authorized_table_id { return Err(stale()) }
    let source = table_source::load(&mut *tx, authorized_table_id).await?;
    let table = Table::load(&mut tx, target, source).await?;
    let locked: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 AND NOT deleted AND {} FOR UPDATE",
        table.source.physical_relation(), table.source.scope_predicate(),
    ))).bind(request.id).fetch_optional(&mut *tx).await.map_err(internal)?;
    locked.ok_or_else(row_history::missing)?;
    let mut proof = actor.as_bytes().to_vec();
    request.encode_length_delimited(&mut proof).map_err(internal)?;
    let mut response = RowRestoreResponse::default();
    let mut pending = VecDeque::from([Member {
        table, id: request.id, version: request.version, slot: None,
    }]);
    let mut tables = HashMap::new();
    let mut seen = HashSet::new();
    let mut edits = Vec::new();
    while let Some(member) = pending.pop_front() {
        let table_id = member.table.target.table_definition_id;
        if !seen.insert((table_id, member.id)) { return Err(incomplete()) }
        let snapshot = row_history::snapshot(&mut tx, table_id, member.id, member.version).await?;
        let Some(snapshot) = snapshot else {
            if let Some(slot) = member.slot {
                response.items[slot].issue = RowRestoreIssue::Unavailable.into();
                continue;
            }
            return Err(row_history::missing());
        };
        if request.include_owned {
            children(&mut tx, role, &member, &snapshot, &mut response, &mut pending, &mut tables).await?;
        }
        if let Some(edit) = prepare(
            &mut tx, role, &request.profile_name, member, &snapshot, &mut proof, &mut decisions, &mut response,
        ).await? {
            edits.push(edit);
        }
    }
    // Unknown, repeated or stale choices cannot be applied to a different
    // conflict. The preview digest also covers the decisions and both values.
    if !decisions.is_empty() { return Err(stale()) }
    let blocked = response.conflicts.iter().any(|conflict| !conflict.resolved)
        || response.items.iter().any(|item| !matches!(RowRestoreIssue::try_from(item.issue), Ok(RowRestoreIssue::Unspecified)));
    if blocked || !edits.iter().any(Edit::writes) {
        if apply { return Err(stale()) }
        tx.rollback().await.map_err(internal)?;
        return Ok(response);
    }

    // Save the entire pre-edit tree before the first item changes, even when
    // only descendants differ. Normally the root writer already does this.
    let root = &edits[0];
    if !root.writes() {
        let table = &root.member.table;
        row_versioning::needs_snapshot_before_change(
            &mut tx, authorized_table_id, request.id, root.before.version, None, true,
            BTreeSet::from([owned_history::CHILDREN.to_owned()]),
        ).await?;
        row_versioning::save_before_edit(
            &mut tx, &table.target, &table.source, request.id, actor, Some(request.version),
        ).await?;
    }
    // A parent's snapshot may have advanced this child's revision during
    // this transaction. Every input revision above is bound to the review.
    for edit in edits.iter_mut().filter(|edit| edit.writes()) {
        let current = edit.member.table.current(&mut tx, edit.member.id).await?;
        let already_preserved = current.version > edit.before.version;
        edit.update.expected_revision = current.revision;
        let update = std::mem::take(&mut edit.update);
        put_table_data::restore_row_in_transaction(
            pool, &mut tx, update, actor, indexer, phone_country, edit.member.version, already_preserved, &edit.manual_modes,
        ).await?;
    }

    let mut final_revision = None;
    for edit in &edits {
        let (after, changes) = edit.actual_changes(&mut tx).await?;
        match edit.member.slot {
            Some(slot) => response.items[slot].changes = changes,
            None => {
                if after.version <= edit.before.version { return Err(stale()) }
                final_revision = Some((after.version, after.revision));
                response.changes = changes;
            }
        }
    }
    crate::ledgers::numeric::require_final_balances(&mut tx).await?;
    response.encode_length_delimited(&mut proof).map_err(internal)?;
    let digest = crate::digest::sha256_hex(&proof);
    if !apply {
        tx.rollback().await.map_err(internal)?;
        response.preview_token = digest;
        return Ok(response);
    }
    if token != digest { return Err(stale()) }
    (response.current_version, response.row_revision) = final_revision.ok_or_else(stale)?;
    tx.commit().await.map_err(crate::error::database)?;
    for edit in edits {
        notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: edit.member.table.target.table_name.clone(),
            row_id: edit.member.id,
        }));
    }
    Ok(response)
}

#[cfg(test)]
mod compatibility_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn incompatible_fields_require_decisions_specific_to_the_row_and_schema() {
        let fields = |schema: serde_json::Value| {
            row_history::saved_fields(&json!({
                "$history_fields": schema, "a": "original", "b": null, "c": null, "d": null, "e": null,
            }), &[], &crate::capabilities::ColumnVisibility::default()).unwrap()
        };
        let saved = fields(json!([
            {"id":1, "name":"Name", "physical":"a", "field_type":"text"},
            {"id":2, "name":"Price", "physical":"b", "field_type":"money", "currency":"EUR"},
            {"id":3, "name":"Count", "physical":"c", "field_type":"int"},
            {"id":4, "name":"Removed", "physical":"d", "field_type":"text"}
        ])).into_iter().map(|field| (field.id, field)).collect();
        let current = fields(json!([
            {"id":1, "name":"Renamed", "physical":"a", "field_type":"text"},
            {"id":2, "name":"Price", "physical":"b", "field_type":"money", "currency":"USD"},
            {"id":3, "name":"Count", "physical":"c", "field_type":"text"},
            {"id":5, "name":"Removed", "physical":"e", "field_type":"text"}
        ]));
        let live = current.iter().map(|field| (field.id, field)).collect();
        let identity = RowRestoreKeepCurrent {
            table_id: 83, row_id: i64::MAX, version: 1, row_revision: 10, schema_revision: 5, column_id: 0,
        };
        let aliases = OutputAliases::default();
        let review = |row, decisions: &mut HashSet<_>| restore_conflicts(&saved, &live, &aliases, row, decisions);
        let conflicts = review(identity, &mut HashSet::new());
        assert_eq!(conflicts.len(), 3);
        assert!(conflicts.iter().all(|field| !field.resolved));
        assert_eq!(conflicts[0].kind(), RowRestoreConflictKind::CurrencyChanged);
        assert_eq!(conflicts[1].kind(), RowRestoreConflictKind::DefinitionChanged);
        assert_eq!(conflicts[2].kind(), RowRestoreConflictKind::Removed);
        assert!(conflicts[2].current.is_none());
        assert_eq!(conflicts[2].saved.as_ref().unwrap().key, 4);
        let mut decisions = conflicts.iter().map(|field| field.keep.unwrap()).collect::<HashSet<_>>();
        for row in [
            RowRestoreKeepCurrent { table_id: 84, ..identity },
            RowRestoreKeepCurrent { row_id: 1, ..identity },
            RowRestoreKeepCurrent { version: 2, ..identity },
            RowRestoreKeepCurrent { row_revision: 11, ..identity },
            RowRestoreKeepCurrent { schema_revision: 6, ..identity },
        ] {
            assert!(review(row, &mut decisions).iter().all(|field| !field.resolved));
        }
        assert_eq!(decisions.len(), 3);
        assert!(review(identity, &mut decisions).iter().all(|field| field.resolved));
        assert!(decisions.is_empty());
    }
}

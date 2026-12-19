//! Restore compatible inputs and historical COPIED terms. Every difference
//! in membership requires an explicit choice and a fresh server preview.
//! Missing lines are inserted as new records. Deletion never cascades.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use common::field_type::FieldType;
use common::proto::kompress::common::{CellValue, Empty, cell_value::Kind};
use common::proto::kompress::table_definition::CatalogFeature;
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, OwnerDestination, OwnerMoveReview, RowRestoreAction,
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
use crate::column_types::conversion::SavedConversion;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::table_definition::lifecycle_policy::{
    TableLifecyclePolicy, declared_ledger_projection_columns_in_tx, load_table_lifecycle_policy,
};
use crate::tables_data::row_locks::{self, RowMutationKind};

const MAX_ITEMS: usize = 1_000;

pub(super) fn incomplete() -> Status {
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
    copies: Vec<copied_fields::Term>,
    rates: super::rate_history::Rates,
    dependencies: Vec<RestoreDependency>,
    aliases: OutputAliases,
    visibility: crate::capabilities::ColumnVisibility,
    ignored: HashSet<String>,
    posting_inputs: HashSet<String>,
    posts: bool,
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
        let copies = copied_fields::terms(tx, id).await?;
        let rates = super::rate_history::Rates::load(tx, id, &columns).await?;
        let dependencies = restore_dependencies(&columns, &copies)?;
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
            target, source, schema_revision, policy, columns, copies, rates, dependencies,
            aliases, visibility, ignored, posting_inputs,
            posts: super::ledger_review::can_post(tx, id).await?,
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
    destination: Option<(Arc<Table>, i64)>,
}

struct Edit {
    member: Member,
    snapshot: serde_json::Value,
    before: row_history::Live,
    update: PutTableDataRequest,
    copies: copied_fields::Plan,
    rates_before: Vec<SavedConversion>,
    quote_changed: bool,
    manual_before: BTreeMap<String, bool>,
    manual_modes: HashMap<String, bool>,
    expected: BTreeMap<i64, Cell>,
}

impl Edit {
    fn writes(&self) -> bool {
        self.quote_changed || !self.update.data.is_empty() || !self.copies.changed.is_empty() || !self.manual_modes.is_empty()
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
        if !self.copies.matches_restore(conn, table.target.table_definition_id, self.member.id).await? {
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
            let source_changed = self.copies.changed.contains(&before.physical);
            if table.policy.owner_link_column.as_ref() == Some(&before.physical) {
                let owner = self.member.destination.as_ref().map(|(_, owner)| *owner)
                    .or_else(|| before.value.link_id());
                if owner != now.value.link_id() { return Err(incomplete()) }
            }
            if let Some(expected) = self.expected.get(&before.id)
                && (expected != &now.value || before.currency != now.currency)
            {
                return Err(stale());
            }
            let manual_before = self.manual_before.get(&before.physical).copied();
            let manual_after = modes.get(&before.physical).copied();
            if common::system_column::is_system_column(&before.physical) || table.rates.proof(&before.physical)
                || (!source_changed && manual_before == manual_after && before.value == now.value && before.currency == now.currency)
            {
                continue;
            }
            let (copy_before, copy_after) = self.copies.sources.get(&before.physical).cloned().unwrap_or_default();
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

// The server offers actions for one exact membership difference. Never carry a
// decision over to a different owner, revision, saved version or table schema.
#[derive(Default)]
struct Membership {
    requested: HashMap<String, RowRestoreAction>,
    operations: Vec<MembershipWrite>,
}

enum MembershipWrite {
    Recreate(Vec<Recreation>),
    Delete { table: Arc<Table>, id: i64 },
}

struct Recreation {
    member: Member,
    original_owner: i64,
    // Branch-local index. Parents always precede the rows that depend on them.
    parent: Option<usize>,
}

impl Membership {
    fn choose(
        &mut self, item: &mut RowRestoreItem, table_id: i64, schema: i64,
        revision: i64, allowed: Option<RowRestoreAction>, branch: &[Recreation],
    ) -> Result<RowRestoreAction, Status> {
        let identities = branch.iter().map(|node| {
            let member = &node.member;
            (member.table.target.table_definition_id, member.table.schema_revision,
                member.id, member.version, node.original_owner, node.parent)
        }).collect::<Vec<_>>();
        item.decision_key = crate::digest::sha256_hex(&serde_json::to_vec(&(
            table_id, schema, item.id, revision, item.version, item.issue, item.original_owner, item.current_owner,
            identities,
        )).map_err(internal)?);
        item.choices = vec![RowRestoreAction::Keep.into()];
        if let Some(action) = allowed {
            item.choices.push(action.into());
        }
        let Some(choice) = self.requested.remove(&item.decision_key) else {
            return Ok(RowRestoreAction::Unspecified);
        };
        if !item.choices.contains(&(choice as i32)) { return Err(stale()) }
        item.selected = choice.into();
        Ok(choice)
    }
}

async fn permitted(
    tx: &mut Transaction<'_, Postgres>, role: &str, table: i64, permission: &str,
) -> Result<bool, Status> {
    match rbac::authorize_catalogue_on(tx, role, table, permission).await {
        Ok(_) => Ok(true),
        Err(error) if error.code() == Code::PermissionDenied => Ok(false),
        Err(error) => Err(error),
    }
}

async fn child_table(
    tx: &mut Transaction<'_, Postgres>, role: &str, tables: &mut HashMap<i64, Arc<Table>>,
    schema: i64, table_id: i64, column_id: i64,
) -> Result<Arc<Table>, Status> {
    let table = if let Some(table) = tables.get(&table_id) {
        table.clone()
    } else {
        rbac::authorize_catalogue_on(tx, role, table_id, action::READ).await?;
        let source = table_source::load(&mut **tx, table_id).await?;
        let target = owned_history::dynamic_table(&source, table_id)?;
        if target.schema_id != schema { return Err(stale()) }
        let table = Table::load(tx, target, source).await?;
        tables.insert(table_id, table.clone());
        table
    };
    if !table.columns.iter().any(|column| {
        column.id == column_id && table.visibility.is_visible(&column.display_name)
            && table.policy.owner_link_column.as_ref() == Some(&column.physical_name)
    }) { return Err(incomplete()) }
    Ok(table)
}

fn saved_groups(snapshot: &serde_json::Value) -> Result<Vec<owned_history::SavedGroup>, Status> {
    snapshot.get(owned_history::CHILDREN).cloned().map(serde_json::from_value)
        .transpose().map(Option::unwrap_or_default).map_err(crate::error::data_loss)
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
    membership: &mut Membership,
    proof: &mut Vec<u8>,
) -> Result<(), Status> {
    let parent = &member.table.target;
    let groups = saved_groups(snapshot)?;
    let mut saved = groups.into_iter()
        .map(|group| ((group.table_id, group.column_id), group.rows))
        .collect::<BTreeMap<_, _>>();
    for (table_id, column_id, owner) in row_locks::owned_child_links(
        tx, parent.table_definition_id, parent.schema_id,
    ).await? {
        let rows = saved.remove(&(table_id, column_id)).unwrap_or_default();
        if rows.len() > MAX_ITEMS - response.items.len() { return Err(limit()) }
        let ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
        let table = child_table(tx, role, tables, parent.schema_id, table_id, column_id).await?;
        let foreign_key = quote(&owner);
        let live: Vec<(i64, i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, {foreign_key}, row_revision FROM {}
             WHERE NOT deleted AND {} AND ({foreign_key} = $1 OR id = ANY($2))
             ORDER BY id LIMIT $3 FOR UPDATE",
            table.source.physical_relation(), table.source.scope_predicate(),
        ))).bind(member.id).bind(&ids).bind((MAX_ITEMS - response.items.len() + 1) as i64)
            .fetch_all(&mut **tx).await.map_err(internal)?;
        let mut live = live.into_iter().map(|(id, owner, revision)| (id, (owner, revision)))
            .collect::<BTreeMap<_, _>>();
        for row in rows {
            let existing = live.remove(&row.id);
            let issue = match existing {
                None => RowRestoreIssue::Missing,
                Some((id, _)) if id != member.id => RowRestoreIssue::Moved,
                Some(_) => RowRestoreIssue::Unspecified,
            };
            let slot = add_item(response, &table.target.table_name, row.id, row.version, issue)?;
            let child = Member {
                table: table.clone(), id: row.id, version: row.version, slot: Some(slot), destination: None,
            };
            if issue == RowRestoreIssue::Unspecified {
                pending.push_back(child);
                continue;
            }
            response.items[slot].original_owner = Some(member.id);
            let Some((old_owner, owner_revision)) = existing else {
                let mut branch = match plan_recreation(
                    tx, role, child, member.id, tables, MAX_ITEMS - slot,
                ).await? {
                    BranchPlan::Ready(nodes) => nodes,
                    BranchPlan::Blocked(issue) => {
                        response.items[slot].issue = issue.into();
                        Vec::new()
                    }
                };
                let allowed = (!branch.is_empty()).then_some(RowRestoreAction::Recreate);
                let choice = membership.choose(&mut response.items[slot], table_id, table.schema_revision, 0, allowed, &branch)?;
                for node in branch.iter_mut().skip(1) {
                    let nested = &mut node.member;
                    let index = add_item(response, &nested.table.target.table_name, nested.id,
                        nested.version, RowRestoreIssue::Unspecified)?;
                    nested.slot = Some(index);
                    response.items[index].original_owner = Some(node.original_owner);
                    response.items[index].recreate_parent_index = Some((slot + node.parent.ok_or_else(incomplete)?) as u32);
                }
                if choice == RowRestoreAction::Recreate {
                    membership.operations.push(MembershipWrite::Recreate(branch));
                }
                continue;
            };
            let item = &mut response.items[slot];
            item.current_owner = Some(old_owner);
            let allowed = if table.posts {
                item.issue = RowRestoreIssue::Ledger.into();
                None
            } else if !permitted(tx, role, table_id, action::UPDATE).await?
                || !row_locks::owners_editable(tx, table_id, row.id).await?
            {
                item.issue = RowRestoreIssue::Restricted.into();
                None
            } else if can_move_back(tx, &child, column_id).await? {
                let old = member.table.current(tx, old_owner).await?;
                proof.extend_from_slice(&old.revision.to_be_bytes());
                Some(RowRestoreAction::MoveBack)
            } else {
                item.issue = RowRestoreIssue::Unavailable.into();
                None
            };
            if membership.choose(item, table_id, table.schema_revision, owner_revision, allowed, &[])? == RowRestoreAction::MoveBack {
                pending.push_back(Member {
                    destination: Some((member.table.clone(), member.id)), ..child
                });
            }
        }
        for (id, (_, revision)) in live {
            let slot = add_item(response, &table.target.table_name, id, 0, RowRestoreIssue::Extra)?;
            let item = &mut response.items[slot];
            item.current_owner = Some(member.id);
            let allowed = if table.posts {
                item.issue = RowRestoreIssue::Ledger.into();
                None
            } else if permitted(tx, role, table_id, action::DELETE).await?
                && row_locks::owners_editable(tx, table_id, id).await?
            {
                Some(RowRestoreAction::DeleteExtra)
            } else {
                item.issue = RowRestoreIssue::Restricted.into();
                None
            };
            if membership.choose(item, table_id, table.schema_revision, revision, allowed, &[])? == RowRestoreAction::DeleteExtra {
                membership.operations.push(MembershipWrite::Delete { table: table.clone(), id });
            }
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
            let slot = add_item(response, &name, row.id, row.version, RowRestoreIssue::Unavailable)?;
            membership.choose(&mut response.items[slot], id, member.table.schema_revision, 0, None, &[])?;
        }
    }
    Ok(())
}

// A moved child cannot both keep today's owner-dependent copy and move
// back to another owner. Offer Keep for this item from the first preview.
async fn can_move_back(conn: &mut PgConnection, member: &Member, owner: i64) -> Result<bool, Status> {
    let table = &member.table;
    if !table.dependencies.iter().any(|dependency| {
        matches!(dependency, RestoreDependency::Copy { link, .. } if *link == owner)
    }) {
        return Ok(true);
    }
    let Some(snapshot) = row_history::snapshot(
        conn, table.target.table_definition_id, member.id, member.version,
    ).await? else { return Ok(false) };
    let historic = row_history::saved_fields(&snapshot, &table.columns, &table.visibility)?
        .into_iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
    let current = table.current(conn, member.id).await?;
    let live = current.fields.iter().map(|field| (field.id, field)).collect();
    Ok(historic.contains_key(&owner)
        && !conflict_kinds(&historic, &live, None, &HashSet::new(), &table.dependencies).contains_key(&owner))
}

enum BranchPlan {
    Ready(Vec<Recreation>),
    Blocked(RowRestoreIssue),
}

/// Walk only the verified historical ownership edges. A moved descendant still
/// exists, so recreating a copy of it would silently duplicate business data.
async fn plan_recreation(
    tx: &mut Transaction<'_, Postgres>, role: &str, root: Member, owner: i64,
    tables: &mut HashMap<i64, Arc<Table>>, capacity: usize,
) -> Result<BranchPlan, Status> {
    let mut branch = vec![Recreation { member: root, original_owner: owner, parent: None }];
    let mut seen = HashSet::new();
    let mut index = 0;
    while index < branch.len() {
        let member = &branch[index].member;
        let table = member.table.clone();
        let table_id = table.target.table_definition_id;
        let id = member.id;
        if !seen.insert((table_id, id)) { return Err(incomplete()) }
        if table.posts { return Ok(BranchPlan::Blocked(RowRestoreIssue::Ledger)) }
        if !permitted(tx, role, table_id, action::INSERT).await? {
            return Ok(BranchPlan::Blocked(RowRestoreIssue::Restricted));
        }
        let Some(snapshot) = row_history::snapshot(tx, table_id, id, member.version).await? else {
            return Ok(BranchPlan::Blocked(RowRestoreIssue::Unavailable));
        };
        let Some(schema) = snapshot.get("$history_fields") else {
            return Ok(BranchPlan::Blocked(RowRestoreIssue::Unavailable));
        };
        let saved: Vec<row_history::StoredField> = serde_json::from_value(schema.clone())
            .map_err(crate::error::data_loss)?;
        if !saved.iter().all(|old| common::system_column::is_system_column(&old.physical)
            || table.columns.iter().any(|column| {
                column.id == old.id && column.physical_name == old.physical
                    && column.field_type == old.field_type && table.visibility.is_visible(&column.display_name)
            }))
        {
            return Ok(BranchPlan::Blocked(RowRestoreIssue::Unavailable));
        }
        let groups = saved_groups(&snapshot)?;
        if groups.iter().any(|group| !group.rows.is_empty()) {
            let schema = table.target.schema_id;
            let links = row_locks::owned_child_links(tx, table_id, schema).await?;
            for group in groups.into_iter().filter(|group| !group.rows.is_empty()) {
                if group.rows.len() > capacity - branch.len() { return Err(limit()) }
                if !links.iter().any(|(t, c, _)| (*t, *c) == (group.table_id, group.column_id)) {
                    return Ok(BranchPlan::Blocked(RowRestoreIssue::Unavailable));
                }
                if !permitted(tx, role, group.table_id, action::READ).await? {
                    return Ok(BranchPlan::Blocked(RowRestoreIssue::Restricted));
                }
                let child = child_table(tx, role, tables, schema, group.table_id, group.column_id).await?;
                let ids = group.rows.iter().map(|row| row.id).collect::<Vec<_>>();
                let exists = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                    "SELECT EXISTS(SELECT 1 FROM {} WHERE NOT deleted AND {} AND id = ANY($1))",
                    child.source.physical_relation(), child.source.scope_predicate(),
                ))).bind(&ids).fetch_one(&mut **tx).await.map_err(internal)?;
                if exists { return Ok(BranchPlan::Blocked(RowRestoreIssue::Unavailable)) }
                for row in group.rows {
                    branch.push(Recreation {
                        member: Member {
                            table: child.clone(), id: row.id, version: row.version, slot: None, destination: None,
                        },
                        original_owner: id, parent: Some(index),
                    });
                }
            }
        }
        index += 1;
    }
    Ok(BranchPlan::Ready(branch))
}

async fn recreate(
    pool: &PgPool, tx: &mut Transaction<'_, Postgres>, node: &Recreation, owner: i64,
    request: &RowRestoreRequest, actor: Uuid, role: &str, phone_country: &str,
    indexer: &mpsc::Sender<IndexCommand>, response: &mut RowRestoreResponse, proof: &mut Vec<u8>,
) -> Result<i64, Status> {
    use crate::catalog::shared::link_paths::LinkDisplayCache;
    use crate::catalog::shared::row_data::PhysicalRow;
    use super::post_table_data::{IncomingRow, TransactionalInsert, insert_row_in_transaction};

    let member = &node.member;
    let table = &member.table;
    let table_id = table.target.table_definition_id;
    let original = row_history::snapshot(tx, table_id, member.id, member.version).await?.ok_or_else(stale)?;
    let saved = row_history::saved_fields(&original, &table.columns, &table.visibility)?
        .into_iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
    let owner_column = table.policy.owner_link_column.as_ref().ok_or_else(stale)?;
    let modes = super::script_overrides::manual_modes(tx, table_id, member.id).await?;
    let mut choices = HashMap::new();
    let mut data = HashMap::new();
    for column in &table.columns {
        let Some(old) = saved.get(&column.id) else { continue };
        let name = &column.physical_name;
        if common::system_column::is_system_column(name) { continue }
        let manual = original["$script_manual"].get(name).and_then(serde_json::Value::as_bool) == Some(true);
        if manual && !modes.contains_key(name) { return Err(incomplete()) }
        if name == owner_column {
            if old.value.link_id() != Some(node.original_owner) { return Err(stale()) }
            data.insert(name.clone(), Cell::Link { id: owner, version: None });
            continue;
        }
        if (table.ignored.contains(name) && !manual)
            || (!column.accepts_record_input() && !column.field_type.is_currency()
                && !table.rates.restore_input(name, &original)?) { continue }
        let cell = restored_value(column, &old.value)?;
        if let Some(id) = cell.link_id() {
            let (target, key, revision) = review_link(tx, role, column, id, &original).await?;
            for value in [target, key, revision] { proof.extend_from_slice(&value.to_be_bytes()) }
        }
        if manual {
            choices.insert(name.clone(), super::script_overrides::OverrideWrite::Manual);
        }
        data.insert(name.clone(), cell);
    }
    if !data.contains_key(owner_column) { return Err(stale()) }
    let mut terms = copied_fields::restore(
        tx, table_id, None, &original, &table.source, &table.columns, &table.copies, &HashSet::new(),
    ).await?;
    if node.parent.is_some() {
        terms.remap_owner(owner_column, owner, &table.copies);
    }
    if terms.changed.iter().any(|name| !saved.values().any(|field| &field.physical == name)) {
        return Err(incomplete());
    }
    copied_fields::authorize_restore(tx, role, table_id, &terms.changed).await?;
    let inserted = insert_row_in_transaction(pool, tx, TransactionalInsert {
        profile_name: request.profile_name.clone(), table_name: table.target.table_name.clone(),
        row: IncomingRow::Restore { data: PhysicalRow::from_storage(data), modes: choices, terms: &terms, snapshot: &original },
        computed: super::computed_value::ComputedValues::Server, actor,
        user_timezone: "UTC".into(), phone_country: Some(phone_country.to_owned()),
    }, indexer, &mut LinkDisplayCache::default()).await?;
    let id = inserted.inserted_id;
    if !terms.matches_restore(tx, table_id, id).await? { return Err(incomplete()) }
    let after = table.current(tx, id).await?;
    let actual_modes = super::script_overrides::manual_modes(tx, table_id, id).await?;
    if !after.fields.iter().any(|field| &field.physical == owner_column && field.value.link_id() == Some(owner)) {
        return Err(incomplete());
    }
    let item = &mut response.items[member.slot.ok_or_else(incomplete)?];
    let restored = table.rates.read(tx, &table.source, id).await?;
    super::rate_cascade::guard_owner_aggregates(
        tx, table_id, &table.target.table_name, &table.rates.columns, &[], &restored,
    ).await?;
    item.conversions = table.rates.review(
        tx, role, &request.profile_name, &table.target.table_name, &table.visibility, member.id,
        crate::capabilities::RowMutation::Insert, &[], &restored, proof,
    ).await?;
    for field in after.fields {
        if common::system_column::is_system_column(&field.physical) || table.rates.proof(&field.physical) { continue }
        // The parent index already names this link. The preview's generated
        // primary key will be different when the confirmed transaction runs.
        if node.parent.is_some() && &field.physical == owner_column { continue }
        let manual_after = actual_modes.get(&field.physical).copied();
        if let Some(old) = saved.get(&field.id) {
            let manual = original["$script_manual"].get(&old.physical).and_then(serde_json::Value::as_bool);
            if !old.can_restore_into(&field)
                || terms.changed.contains(&field.physical) && !copied_fields::same_copy(&old.value, &field.value)
                || manual == Some(true) && (manual_after != manual || old.value != field.value)
            {
                return Err(incomplete());
            }
        }
        let copy_after = terms.sources.get(&field.physical).and_then(|(_, copy)| copy.clone());
        item.changes.push(RowRestoreChange {
            column: field.name.clone(), field_type: row_history::public_type(&field.field_type).into(),
            after: Some(field.public_cell(&table.aliases, &field.name).to_proto()),
            manual_after, copy_after, ..Default::default()
        });
    }
    Ok(id)
}

enum RestoreDependency {
    Copy { link: i64, output: i64 },
    Companion { parent: i64, member: i64 },
}

fn restore_dependencies(
    columns: &[TableColumnMapping], copies: &[copied_fields::Term],
) -> Result<Vec<RestoreDependency>, Status> {
    let names = columns.iter().map(|column| (column.physical_name.as_str(), column.id)).collect::<HashMap<_, _>>();
    let id = |name: &str| names.get(name).copied().ok_or_else(incomplete);
    let mut dependencies = Vec::new();
    for term in copies {
        dependencies.push(RestoreDependency::Copy { link: id(&term.link)?, output: term.output_id });
    }
    for column in columns {
        if let Some(currency) = column.row_currency.stored_currency_column() {
            dependencies.push(RestoreDependency::Companion { parent: column.id, member: id(currency)? });
        } else if let Some(parent) = &column.generated_from_physical_column
            && copies.iter().any(|term| term.output_id == column.id)
        {
            dependencies.push(RestoreDependency::Companion { parent: id(parent)?, member: column.id });
        }
    }
    Ok(dependencies)
}

fn conflict_kinds(
    historic: &BTreeMap<i64, row_history::Field>,
    live: &BTreeMap<i64, &row_history::Field>,
    posting_inputs: Option<&HashSet<String>>,
    incompatible_modes: &HashSet<i64>,
    dependencies: &[RestoreDependency],
) -> BTreeMap<i64, RowRestoreConflictKind> {
    let mut kinds = historic.values().filter(|old| !common::system_column::is_system_column(&old.physical))
        .filter_map(|old| {
            let current = live.get(&old.id).copied();
            let kind = match current {
                None => RowRestoreConflictKind::Removed,
                Some(_) if incompatible_modes.contains(&old.id) => RowRestoreConflictKind::DefinitionChanged,
                Some(now) if old.can_restore_into(now) && old.value != now.value
                    && posting_inputs.is_some_and(|inputs| inputs.contains(&old.physical)) =>
                    RowRestoreConflictKind::LedgerInput,
                Some(now) if old.can_restore_into(now) => return None,
                Some(now) if old.field_type == now.field_type && old.currency != now.currency =>
                    RowRestoreConflictKind::CurrencyChanged,
                Some(_) => RowRestoreConflictKind::DefinitionChanged,
            };
            Some((old.id, kind))
        }).collect::<BTreeMap<_, _>>();

    // Keep an amount and its currency together. Independent copies can
    // retain different versions of one product, but a retained price must
    // never be attached to a different product. Follow nested copies too.
    loop {
        let count = kinds.len();
        for dependency in dependencies {
            let retained = |id| kinds.contains_key(&id) || !historic.contains_key(&id);
            let (a, b) = match *dependency {
                RestoreDependency::Companion { parent, member } if retained(parent) || retained(member) =>
                    (parent, member),
                RestoreDependency::Copy { link, output } if retained(link)
                    || retained(output) && historic.get(&link).and_then(|field| field.value.link_id())
                        != live.get(&link).and_then(|field| field.value.link_id()) =>
                    (link, output),
                _ => continue,
            };
            for id in [a, b] {
                if historic.contains_key(&id) {
                    kinds.entry(id).or_insert(RowRestoreConflictKind::DefinitionChanged);
                }
            }
        }
        if count == kinds.len() { return kinds }
    }
}

// Each choice is consumed once and applies to exactly one row and schema.
fn restore_conflicts(
    historic: &BTreeMap<i64, row_history::Field>,
    live: &BTreeMap<i64, &row_history::Field>,
    aliases: &OutputAliases,
    kinds: &BTreeMap<i64, RowRestoreConflictKind>,
    row: RowRestoreKeepCurrent,
    decisions: &mut HashSet<RowRestoreKeepCurrent>,
) -> Vec<RowRestoreConflict> {
    kinds.iter().map(|(&id, &kind)| {
        let old = &historic[&id];
        let current = live.get(&id).copied();
        let keep = RowRestoreKeepCurrent { column_id: old.id, ..row };
        let saved = old.history_field(current.map(|now| now.name.clone()));
        let current = current.map(|now| {
            let mut field = now.history_field(Some(now.name.clone()));
            field.value = Some(now.public_cell(aliases, &now.name).to_proto());
            field
        });
        RowRestoreConflict {
            keep: Some(keep), kind: kind.into(), saved: Some(saved), current,
            resolved: decisions.remove(&keep),
        }
    }).collect()
}

async fn prepare(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    profile: &str,
    member: Member,
    mut snapshot: serde_json::Value,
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
    let historic = row_history::saved_fields(&snapshot, &table.columns, &table.visibility)?
        .into_iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
    let live = before.fields.iter().map(|field| (field.id, field)).collect::<BTreeMap<_, _>>();
    let posting_inputs = member.slot.is_none().then_some(&table.posting_inputs);
    let manual_before = super::script_overrides::manual_modes(tx, table_id, id).await?;
    // A formerly manual field may now be strict. Conversely, an older
    // snapshot may predate the distinction between manual and calculated.
    // In either case ask before keeping today's value.
    let incompatible_modes = historic.values().filter(|old| {
        let saved = snapshot["$script_manual"].get(&old.physical).and_then(serde_json::Value::as_bool);
        let overridable = manual_before.contains_key(&old.physical);
        (saved == Some(true) && !overridable)
            || (saved.is_none() && overridable && live.get(&old.id).is_some_and(|now| now.value != old.value))
            || (member.destination.is_none() && table.policy.owner_link_column.as_ref() == Some(&old.physical)
                && live.get(&old.id).is_some_and(|now| now.value.link_id() != old.value.link_id()))
    }).map(|old| old.id).collect::<HashSet<_>>();
    let kinds = conflict_kinds(&historic, &live, posting_inputs, &incompatible_modes, &table.dependencies);
    let conflicts = restore_conflicts(&historic, &live, &table.aliases, &kinds, RowRestoreKeepCurrent {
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
    // Only a compatible field captured under the same physical identity can
    // provide a quote. Keep all members of a retained selector together.
    let compatible = historic.values().filter(|field| !kinds.contains_key(&field.id))
        .map(|field| (field.physical.as_str(), field)).collect::<HashMap<_, _>>();
    let mut retained = HashSet::new();
    for column in &table.rates.columns {
        // A later addition keeps its live input. It cannot veto the saved
        // selector of the members that already existed in this version.
        if [&column.amount, &column.link, &column.converted].into_iter().all(|key| snapshot.get(key).is_none()) {
            continue;
        }
        for key in [&column.amount, &column.date, &column.rate_mode, &column.rate_date, &column.rate, &column.link, &column.converted] {
            if !compatible.contains_key(key.as_str()) {
                retained.insert(&column.rate_mode);
            }
        }
    }
    for column in &table.rates.columns {
        if retained.contains(&column.rate_mode) {
            snapshot.as_object_mut().ok_or_else(incomplete)?.remove(&column.link);
        }
    }
    let rates_before = table.rates.read(tx, &table.source, id).await?;
    let quote_changed = table.rates.quote_changed(tx, profile, &snapshot, &compatible, &rates_before).await?;
    let mut keep = kinds.keys().copied().collect::<HashSet<_>>();
    for column in table.rates.columns.iter().filter(|column| retained.contains(&column.rate_mode)) {
        if let Some(rate) = compatible.get(column.rate.as_str()) {
            keep.insert(rate.id);
        }
    }
    let copies = copied_fields::restore(
        tx, table_id, Some(id), &snapshot, &table.source, &table.columns, &table.copies, &keep,
    ).await?;
    let pins = &copies.changed;
    copied_fields::authorize_restore(tx, role, table_id, pins).await?;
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
        if kinds.contains_key(&column.id) {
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
            // The root review requires keeping each current posting input.
            // A child with a posting difference must be left intact as a unit.
            expected.insert(column.id, now.value.clone());
            if member.slot.is_some() { issue = RowRestoreIssue::Ledger }
            if source_changed && member.slot.is_none() {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-row-restore-ledger"));
            }
            continue;
        }
        let move_owner = member.destination.is_some() && table.policy.owner_link_column.as_ref() == Some(name);
        let editable = (column.accepts_record_input() || table.rates.restore_input(name, &snapshot)?)
            && (move_owner || !table.ignored.contains(name));
        if !editable && !source_changed && !script_input { continue }
        if script_input {
            manual_modes.insert(name.clone(), saved_mode.ok_or_else(incomplete)?);
        }
        let after = old.public_cell(&table.aliases, &column.display_name);
        if (editable && old.value != now.value) || (script_input && saved_mode == Some(true)) {
            let cell = if move_owner {
                let destination = member.destination.as_ref().ok_or_else(stale)?.1;
                if after.link_id() != Some(destination) { return Err(stale()) }
                Cell::Link { id: destination, version: None }
            } else {
                restored_value(column, &after)?
            };
            if let Cell::Link { id, .. } = &cell {
                let (target, key, revision) = review_link(tx, role, column, *id, &snapshot).await?;
                for value in [target, key, revision] { proof.extend_from_slice(&value.to_be_bytes()) }
            }
            let value = if script_input {
                CellValue { kind: Some(Kind::ManualValue(Box::new(cell.to_proto()))) }
            } else {
                cell.to_proto()
            };
            data.insert(column.display_name.clone(), value);
        } else if script_input {
            data.insert(column.display_name.clone(), CellValue { kind: Some(Kind::ResetValue(Empty {})) });
        }
        physical.push(name.clone());
        // Returning to automatic calculation uses the current formula.
        if !move_owner && (!script_input || saved_mode == Some(true)) {
            expected.insert(column.id, old.value.clone());
        }
        let (copy_before, copy_after) = copies.sources.get(name).cloned().unwrap_or_default();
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
    if member.slot.is_none() || quote_changed || !data.is_empty() || !pins.is_empty() || !manual_modes.is_empty() {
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
            if member.destination.is_none() || issue != RowRestoreIssue::Unspecified {
                response.items[slot].issue = issue.into();
            }
            response.items[slot].changes = changes;
        }
        None => response.changes = changes,
    }
    let update = PutTableDataRequest {
        profile_name: profile.to_owned(),
        table_name: target.table_name.clone(),
        id, expected_revision: before.revision, data,
    };
    Ok(Some(Edit { member, snapshot, before, update, copies, rates_before, quote_changed, expected, manual_before, manual_modes }))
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
    if request.item_decisions.len() > MAX_ITEMS { return Err(limit()) }
    let mut membership = Membership::default();
    for decision in &request.item_decisions {
        let action = RowRestoreAction::try_from(decision.action).map_err(|_| stale())?;
        if decision.key.is_empty() || action == RowRestoreAction::Unspecified
            || membership.requested.insert(decision.key.clone(), action).is_some() { return Err(stale()) }
    }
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
        table, id: request.id, version: request.version, slot: None, destination: None,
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
                let item = &mut response.items[slot];
                item.issue = RowRestoreIssue::Unavailable.into();
                membership.choose(item, table_id, member.table.schema_revision, 0, None, &[])?;
                continue;
            }
            return Err(row_history::missing());
        };
        if request.include_owned {
            children(
                &mut tx, role, &member, &snapshot, &mut response, &mut pending, &mut tables,
                &mut membership, &mut proof,
            ).await?;
        }
        if let Some(edit) = prepare(
            &mut tx, role, &request.profile_name, member, snapshot, &mut proof, &mut decisions, &mut response,
        ).await? {
            if let Some(slot) = edit.member.slot {
                let item = &mut response.items[slot];
                if matches!(item.issue(), RowRestoreIssue::Ledger | RowRestoreIssue::Restricted) {
                    if edit.member.destination.is_some() { return Err(incomplete()) }
                    item.changes.clear();
                    membership.choose(item, table_id, edit.member.table.schema_revision, edit.before.revision, None, &[])?;
                    continue;
                }
            }
            edits.push(edit);
        }
    }
    // Unknown, repeated or stale choices cannot be applied to a different
    // conflict. The preview digest also covers the decisions and both values.
    if !decisions.is_empty() || !membership.requested.is_empty() { return Err(stale()) }
    let blocked = response.conflicts.iter().any(|conflict| !conflict.resolved)
        || response.items.iter().any(|item| {
            item.conflicts.iter().any(|field| !field.resolved)
                || (item.issue() != RowRestoreIssue::Unspecified && item.selected() == RowRestoreAction::Unspecified)
        });
    if blocked || (membership.operations.is_empty() && !edits.iter().any(Edit::writes)) {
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
        let owner_review = if let Some((parent, id)) = &edit.member.destination {
            let revision = parent.current(&mut tx, *id).await?.revision;
            Some(OwnerMoveReview {
                owner: Some(OwnerDestination { id: *id, revision }), ..Default::default()
            })
        } else { None };
        put_table_data::restore_row_in_transaction(
            pool, &mut tx, update, actor, indexer, phone_country, edit.member.version,
            already_preserved, &edit.copies, owner_review, &edit.snapshot,
        ).await?;
    }

    let mut notifications = Vec::new();
    for operation in membership.operations {
        match operation {
            MembershipWrite::Recreate(branch) => {
                let mut created = Vec::with_capacity(branch.len());
                for node in &branch {
                    let owner = match node.parent {
                        Some(index) => *created.get(index).ok_or_else(incomplete)?,
                        None => node.original_owner,
                    };
                    let id = recreate(
                        pool, &mut tx, node, owner, &request, actor, role, phone_country, indexer,
                        &mut response, &mut proof,
                    ).await?;
                    created.push(id);
                    notifications.push(IndexCommand::AddOrUpdate(IndexCommandData {
                        profile_name: request.profile_name.clone(),
                        table_name: node.member.table.target.table_name.clone(), row_id: id,
                    }));
                }
            }
            MembershipWrite::Delete { table, id } => {
                // A move within this same tree may also appear as an extra
                // item on its newer owner. Never delete an item being restored.
                if seen.contains(&(table.target.table_definition_id, id))
                    || response.items.iter().any(|item| item.table_name == table.target.table_name
                        && item.id == id && item.version != 0)
                {
                    return Err(incomplete());
                }
                let item = response.items.iter_mut().find(|item| item.table_name == table.target.table_name
                    && item.id == id && item.selected() == RowRestoreAction::DeleteExtra).ok_or_else(stale)?;
                let current = table.current(&mut tx, id).await?;
                for field in &current.fields {
                    if common::system_column::is_system_column(&field.physical) { continue }
                    item.changes.push(RowRestoreChange {
                        column: field.name.clone(), field_type: row_history::public_type(&field.field_type).into(),
                        before: Some(field.public_cell(&table.aliases, &field.name).to_proto()),
                        ..Default::default()
                    });
                }
                super::delete_table_data::remove_extra(pool, &mut tx, DeleteTableDataRequest {
                    profile_name: request.profile_name.clone(), table_name: table.target.table_name.clone(),
                    record_id: id, expected_revision: current.revision,
                }, indexer, actor).await?;
                notifications.push(IndexCommand::Delete(IndexCommandData {
                    profile_name: request.profile_name.clone(), table_name: table.target.table_name.clone(), row_id: id,
                }));
            }
        }
    }

    let mut final_revision = None;
    for edit in &edits {
        let (after, changes) = edit.actual_changes(&mut tx).await?;
        let table = &edit.member.table;
        let rates = table.rates.read(&mut tx, &table.source, edit.member.id).await?;
        if edit.member.slot.is_some() {
            super::rate_cascade::guard_owner_aggregates(
                &mut tx, table.target.table_definition_id, &table.target.table_name,
                &table.rates.columns, &edit.rates_before, &rates,
            ).await?;
        }
        let conversions = table.rates.review(
            &mut tx, role, &request.profile_name, &table.target.table_name, &table.visibility, edit.member.id,
            crate::capabilities::RowMutation::Update, &edit.rates_before, &rates, &mut proof,
        ).await?;
        let changed_groups = super::rate_cascade::changed_groups(
            &mut tx, &request.profile_name, &table.rates.columns, &edit.rates_before, &rates,
        ).await?;
        if !changed_groups.is_empty() {
            super::rate_cascade::validate_restored_children(
                &mut tx, &request.profile_name, table.target.table_definition_id, edit.member.id, actor, role,
                &changed_groups,
            ).await?;
        }
        match edit.member.slot {
            Some(slot) => {
                response.items[slot].changes = changes;
                response.items[slot].conversions = conversions;
            }
            None => {
                if after.version <= edit.before.version { return Err(stale()) }
                final_revision = Some((after.version, after.revision));
                response.changes = changes;
                response.conversions = conversions;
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
    for notification in notifications { notify_indexer(indexer, notification); }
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
    fn retaining_a_copy_keeps_its_source_identity_only_when_the_product_would_change() {
        let fields = |product: i64, kind: &str| {
            row_history::saved_fields(&json!({
                "$history_fields": [
                    {"id":1, "name":"Product", "physical":"p", "field_type":"link(products)"},
                    {"id":2, "name":"Price", "physical":"x", "field_type":kind},
                    {"id":3, "name":"Code", "physical":"y", "field_type":"text"},
                    {"id":4, "name":"Note", "physical":"z", "field_type":"text"}
                ],
                "p": product, "x": null, "y": "abc", "z": "old"
            }), &[], &crate::capabilities::ColumnVisibility::default()).unwrap()
        };
        let saved = fields(7, "int").into_iter().map(|field| (field.id, field)).collect();
        let review = |product, kind, output| {
            let current = fields(product, kind);
            let live = current.iter().map(|field| (field.id, field)).collect();
            let dependencies = [
                RestoreDependency::Copy { link: 1, output: 3 },
                RestoreDependency::Copy { link: 1, output },
            ];
            conflict_kinds(&saved, &live, None, &HashSet::new(), &dependencies)
                .into_keys().collect::<Vec<_>>()
        };
        // A type conflict keeps just that field if the product is the same.
        assert_eq!(review(7, "text", 2), [2]);
        assert_eq!(review(8, "text", 2), [1, 2, 3]);
        // Output 5 was added later. It has no saved value to ask about.
        assert!(review(7, "int", 5).is_empty());
        assert_eq!(review(8, "int", 5), [1, 3]);
    }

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
        let kinds = conflict_kinds(&saved, &live, None, &HashSet::new(), &[]);
        let review = |row, decisions: &mut HashSet<_>| restore_conflicts(&saved, &live, &aliases, &kinds, row, decisions);
        let strict_kinds = conflict_kinds(&saved, &live, None, &HashSet::from([1]), &[]);
        let strict = restore_conflicts(&saved, &live, &aliases, &strict_kinds, identity, &mut HashSet::new());
        assert_eq!(strict[0].kind(), RowRestoreConflictKind::DefinitionChanged);
        assert_eq!(strict[0].keep.unwrap().column_id, 1);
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

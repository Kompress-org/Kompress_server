//! Table ownership, ledger restrictions and profile approval. Policies use physical column
//! names in storage and public aliases in blueprints and RPCs.

use std::collections::{BTreeMap, BTreeSet, HashMap};

pub use common::lifecycle_policy::{ProfileApprovalPolicy, TableLifecyclePolicy};
use common::proto::kompress::table_definition::{self as proto, TableProfileApprovalPolicy};
use sqlx::{PgExecutor, Postgres, Transaction};
use tonic::{Code, Status};

use crate::catalog::shared::row_data::ColumnNames;
use crate::catalog::shared::table_resolution::{ResolvedTable, resolve_visible_table};
use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::{
    TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::tables_data::write_transaction;

/// The table targeted by a stored owner link.
#[derive(Clone, Debug)]
struct OwnerLinkTarget {
    parent_table_definition_id: i64,
    parent_schema_id: i64,
}

pub async fn load_table_lifecycle_policy(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<TableLifecyclePolicy, Status> {
    let value: serde_json::Value =
        sqlx::query_scalar("SELECT lifecycle_policy FROM table_definitions WHERE id = $1")
            .bind(table_definition_id)
            .fetch_optional(executor)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
    read_lifecycle_policy(table_definition_id, value)
}

pub(crate) fn read_lifecycle_policy(table_id: i64, value: serde_json::Value) -> Result<TableLifecyclePolicy, Status> {
    TableLifecyclePolicy::deserialize_stored(value).map_err(|error| {
        tracing::error!(table_id, %error, "Review stored lifecycle settings before editing this table");
        crate::i18n::status(Code::FailedPrecondition, "server-lifecycle-policy-review")
    })
}

/// Physical names of the columns ledger projections write on the table: its
/// declared ledger-backed columns, every target of a declarative ledger
/// posting, and every same-row derived column that reads any of them, directly
/// or through another derived column, since a projection recomputes those
/// too.
pub(crate) async fn declared_ledger_projection_columns_in_tx(
    tx: &mut sqlx::PgConnection,
    table_definition_id: i64,
) -> Result<Vec<String>, Status> {
    let columns: serde_json::Value =
        sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1")
            .bind(table_definition_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
    let declarations = crate::table_script::validation::read_columns(columns)?;
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *tx,
        table_definition_id,
        &[],
    )
    .await
    .map_err(crate::error::internal)?;
    let names = crate::catalog::shared::row_data::ColumnNames::from_mappings(&mappings)?;
    let mut projected = BTreeSet::new();
    for column in declarations
        .iter()
        .filter(|column| crate::table_definition::models::is_ledger_backed(column))
    {
        projected.insert(names.physical(&column.name)?.to_owned());
    }
    let posting_targets: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT target.physical_name
         FROM table_definition_ledger_postings posting
         JOIN table_definition_columns target ON target.id = posting.target_column_id
         WHERE target.table_definition_id = $1",
    )
    .bind(table_definition_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    projected.extend(posting_targets);

    // Same-row reads only: a derived column reading a linked row does not
    // change when this row's ledger columns do.
    let inputs_by_output = same_row_inputs(tx, table_definition_id).await?;
    loop {
        let reached = inputs_by_output
            .iter()
            .filter(|(output, inputs)| {
                !projected.contains(*output) && inputs.iter().any(|input| projected.contains(input))
            })
            .map(|(output, _)| output.clone())
            .collect::<Vec<_>>();
        if reached.is_empty() {
            break;
        }
        projected.extend(reached);
    }
    let physical = mappings
        .iter()
        .map(|mapping| mapping.physical_name.as_str())
        .collect::<BTreeSet<_>>();
    Ok(projected
        .into_iter()
        .filter(|column| physical.contains(column.as_str()))
        .collect())
}

async fn same_row_inputs(
    tx: &mut sqlx::PgConnection,
    table_definition_id: i64,
) -> Result<BTreeMap<String, BTreeSet<String>>, Status> {
    let reads: Vec<(String, serde_json::Value)> = sqlx::query_as(
        "SELECT script.target_column, dependency.context_info
         FROM table_scripts script
         JOIN script_dependencies dependency ON dependency.script_id = script.id
         WHERE script.table_definitions_id = $1
           AND dependency.source_table_id = $1 AND dependency.target_table_id = $1
           AND dependency.link_column_id IS NULL AND dependency.dependency_type = 'column_access'",
    )
    .bind(table_definition_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    let mut inputs_by_output = BTreeMap::<String, BTreeSet<String>>::new();
    for (output, context) in reads {
        let context = crate::table_script::derived::decode_dependency(
            crate::table_script::dependencies::DependencyKind::ColumnAccess,
            context,
        )?;
        if let crate::table_script::dependencies::ScriptDependencyContext::ColumnAccess {
            column,
            ..
        } = context
            && column != output
        {
            inputs_by_output.entry(output).or_default().insert(column);
        }
    }
    Ok(inputs_by_output)
}

/// The link `physical` declares on the table, when it is a stored link.
async fn owner_link_target(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    physical: &str,
) -> Result<Option<OwnerLinkTarget>, Status> {
    let row: Option<(i64, i64)> = sqlx::query_as(
        "SELECT parent.id, parent.schema_id
         FROM table_definition_links link
         JOIN table_definition_columns link_column ON link_column.id = link.column_id
         JOIN table_definitions parent ON parent.id = link.linked_table_id AND parent.deleted = FALSE
         WHERE link.source_table_id = $1 AND link_column.table_definition_id = $1
           AND link_column.child_link_column_id IS NULL AND link_column.physical_name = $2",
    )
    .bind(table_definition_id)
    .bind(physical)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if crate::catalog::shared::link_paths::virtual_columns(tx, table_definition_id)
        .await?
        .contains(physical)
    {
        return Ok(None);
    }
    Ok(row.map(
        |(parent_table_definition_id, parent_schema_id)| OwnerLinkTarget {
            parent_table_definition_id,
            parent_schema_id,
        },
    ))
}

/// The owner column is supplied by its public alias.
pub async fn set_table_lifecycle_policy(
    db_pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    policy: TableLifecyclePolicy,
    expected_row_version: i64,
) -> Result<(TableLifecyclePolicy, i64), Status> {
    let saved =
        save_lifecycle_policy(db_pool, profile_name, table_name, policy, expected_row_version)
            .await?;
    Ok((saved.stored, saved.revision))
}

pub(crate) async fn set_table_lifecycle_policy_public(
    db_pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    policy: TableLifecyclePolicy,
    expected_row_version: i64,
) -> Result<(TableLifecyclePolicy, i64, Vec<proto::LiveWhenLockedWarning>), Status> {
    let saved =
        save_lifecycle_policy(db_pool, profile_name, table_name, policy, expected_row_version)
            .await?;
    Ok((saved.public, saved.revision, saved.warnings))
}

pub(crate) async fn resolve_lifecycle_policy_table(
    executor: impl PgExecutor<'_>,
    profile_name: &str,
    table_name: &str,
) -> Result<ResolvedTable, Status> {
    let profile_name = validate_profile_scope(profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name = validate_table_identifier(table_name, TableIdentifierKind::UserTable)?;
    resolve_visible_table(executor, &profile_name, &table_name).await
}

pub(crate) async fn get_table_lifecycle_policy_public(
    executor: impl PgExecutor<'_>,
    table: &ResolvedTable,
) -> Result<(TableLifecyclePolicy, i64), Status> {
    let (value, row_revision, owner_alias, ledgers, live): (serde_json::Value, i64, Option<String>, Vec<String>, Vec<String>) =
        sqlx::query_as(
            "SELECT definition.lifecycle_policy, definition.row_revision, owner_link.display_name,
                    ARRAY(SELECT col.display_name FROM table_definition_columns col
                          WHERE col.table_definition_id = definition.id
                            AND col.child_link_column_id IS NULL
                            AND (definition.lifecycle_policy->'nonnegative_ledger_columns') ? col.physical_name),
                    ARRAY(SELECT col.display_name FROM table_definition_columns col
                          WHERE col.table_definition_id = definition.id
                            AND col.child_link_column_id IS NULL
                            AND (definition.lifecycle_policy->'live_when_locked') ? col.physical_name)
             FROM table_definitions definition
             LEFT JOIN table_definition_columns owner_link
               ON owner_link.table_definition_id = definition.id
              AND owner_link.child_link_column_id IS NULL
              AND owner_link.physical_name = definition.lifecycle_policy->>'owner_link_column'
             WHERE definition.schema_id = $1 AND definition.id = $2 AND definition.deleted = FALSE",
        )
        .bind(table.schema_id)
        .bind(table.table_definition_id)
        .fetch_optional(executor)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
    let mut policy = read_lifecycle_policy(table.table_definition_id, value)?;
    if policy.owner_link_column.is_some() && owner_alias.is_none() {
        return Err(crate::error::internal("Owner link has no public alias mapping"));
    }
    if ledgers.len() != policy.nonnegative_ledger_columns.len() {
        return Err(crate::error::internal("Restricted ledger has no public alias mapping"));
    }
    if live.len() != policy.live_when_locked.len() {
        return Err(crate::error::internal("Calculated column has no public alias mapping"));
    }
    policy.live_when_locked = live.into_iter().collect();
    policy.nonnegative_ledger_columns = ledgers.into_iter().collect();
    policy.owner_link_column = owner_alias;
    Ok((policy, row_revision))
}

async fn resolve_policy_aliases(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    policy: &mut TableLifecyclePolicy,
) -> Result<TableLifecyclePolicy, Status> {
    let mut public = policy.clone();
    policy.validate_invariants().map_err(invalid_policy)?;
    if policy.owner_link_column.is_some() || !policy.nonnegative_ledger_columns.is_empty()
        || !policy.live_when_locked.is_empty()
    {
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut **tx, table_id, &[],
        )
        .await
        .map_err(crate::error::internal)?;
        let names = ColumnNames::from_mappings(&mappings)?;
        if let Some(alias) = &mut policy.owner_link_column {
            let physical = names.physical(alias)?;
            public.owner_link_column = Some(names.alias(physical)?.to_owned());
            *alias = physical.to_owned();
        }
        for (stored, aliases) in [
            (&mut policy.nonnegative_ledger_columns, &mut public.nonnegative_ledger_columns),
            (&mut policy.live_when_locked, &mut public.live_when_locked),
        ] {
            aliases.clear();
            for alias in std::mem::take(stored) {
                let physical = names.physical(&alias)?;
                aliases.insert(names.alias(physical)?.to_owned());
                stored.insert(physical.to_owned());
            }
        }
    }
    Ok(public)
}

struct SavedLifecyclePolicy {
    stored: TableLifecyclePolicy,
    public: TableLifecyclePolicy,
    revision: i64,
    warnings: Vec<proto::LiveWhenLockedWarning>,
}

async fn save_lifecycle_policy(
    db_pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    policy: TableLifecyclePolicy,
    expected_row_version: i64,
) -> Result<SavedLifecyclePolicy, Status> {
    write_transaction::retry(|| {
        save_lifecycle_policy_attempt(db_pool, profile_name, table_name, policy.clone(), expected_row_version)
    })
    .await
}

async fn save_lifecycle_policy_attempt(
    db_pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    mut policy: TableLifecyclePolicy,
    expected_row_version: i64,
) -> Result<SavedLifecyclePolicy, Status> {
    if expected_row_version < 1 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    // Newly chosen columns calculate rows that committed while the definition lock was waiting.
    let mut tx = write_transaction::begin_read_committed(db_pool).await?;
    let resolved = resolve_lifecycle_policy_table(&mut *tx, profile_name, table_name).await?;
    // Serialize competing ownership edges before locking individual definitions.
    // Creation already locks its schema and only adds new tables.
    if policy.owner_link_column.is_some() {
        sqlx::query("SELECT id FROM schemas WHERE id = $1 FOR UPDATE")
            .bind(resolved.schema_id)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
    }
    let (row_revision, system): (i64, bool) = sqlx::query_as(
        "SELECT row_revision, table_kind <> 'dynamic' FROM table_definitions
         WHERE id = $1 AND deleted = FALSE FOR UPDATE",
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-b654319287ec"))?;
    if row_revision != expected_row_version {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", expected_row_version.to_string()),
                ("v1", row_revision.to_string()),
            ],
        ));
    }

    let public = resolve_policy_aliases(&mut tx, resolved.table_definition_id, &mut policy).await?;
    let existing = load_table_lifecycle_policy(&mut *tx, resolved.table_definition_id).await?;
    // A generated collection's parent is part of the template definition.
    // Other policy edits must leave this relationship intact.
    if system && existing.owner_link_column != policy.owner_link_column {
        return Err(invalid_owner());
    }
    if existing.on_profile_approval == ProfileApprovalPolicy::SealAllRows
        && policy.on_profile_approval != ProfileApprovalPolicy::SealAllRows
        && profile_is_approved(&mut tx, resolved.schema_id).await?
    {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-lifecycle-policy-approved-profile",
        ));
    }
    let row_version = store_lifecycle_policy(&mut tx, resolved.table_definition_id, &policy)
        .await?
        .unwrap_or(row_revision);
    let warnings =
        live_when_locked_warnings(&mut tx, resolved.table_definition_id, &policy.live_when_locked).await?;
    write_transaction::commit_schema(tx, None, schema_change).await?;
    Ok(SavedLifecyclePolicy { stored: policy, public, revision: row_version, warnings })
}

/// Column restrictions must be removed before their columns can be removed.
pub(crate) async fn guard_column_removal(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    removed_physical_columns: &[String],
) -> Result<(), Status> {
    if removed_physical_columns.is_empty() {
        return Ok(());
    }
    let policy = load_table_lifecycle_policy(&mut **tx, table_definition_id).await?;
    if removed_physical_columns.iter().any(|name| policy.live_when_locked.contains(name)) {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-live-locked-remove"));
    }
    if removed_physical_columns.iter().any(|name| policy.nonnegative_ledger_columns.contains(name)) {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-ledger-remove-restriction"));
    }
    if policy.owner_link_column.as_ref().is_some_and(|link| removed_physical_columns.contains(link)) {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-owner-remove-link"));
    }
    Ok(())
}

async fn profile_is_approved(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<bool, Status> {
    let table_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('book_approvals') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    if !table_exists {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM book_approvals WHERE schema_id = $1)")
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)
}

pub(crate) fn invalid_owner() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-owner-link")
}

/// Only explicit child-to-owner edges belong in this graph. Each path is
/// visited once, even when many children share the same chain of ancestors.
pub(crate) fn validate_ownership_graph<K: Eq + std::hash::Hash>(
    edges: &HashMap<K, K>,
) -> Result<(), Status> {
    let mut done = std::collections::HashSet::<&K>::new();
    for start in edges.keys() {
        let mut path = std::collections::HashSet::new();
        let mut node = start;
        while !done.contains(node) {
            let Some(parent) = edges.get(node) else { break };
            if !path.insert(node) {
                return Err(crate::i18n::status(Code::InvalidArgument, "server-owner-cycle"));
            }
            node = parent;
        }
        done.extend(path);
    }
    Ok(())
}

async fn validate_owner_change(
    tx: &mut Transaction<'_, Postgres>,
    child_id: i64,
    previous: &TableLifecyclePolicy,
    proposed: &TableLifecyclePolicy,
) -> Result<(), Status> {
    use crate::catalog::shared::table_source::{load, quote};
    use crate::table_definition::managed_table::ManagedTableKind;

    let child = load(&mut **tx, child_id).await?;
    // A definition lock excludes inserts, moves and deletes during the scan.
    // Changing the meaning of a live relationship needs an explicit migration.
    if previous.owner_link_column.is_some() {
        let populated: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE NOT deleted AND {})",
            child.physical_relation(), child.scope_predicate(),
        )))
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if populated {
            return Err(crate::i18n::status(Code::FailedPrecondition, "server-owner-in-use"));
        }
    }
    let Some(physical) = proposed.owner_link_column.as_deref() else { return Ok(()) };
    let link = owner_link_target(tx, child_id, physical).await?.ok_or_else(invalid_owner)?;
    if child.schema_id != link.parent_schema_id {
        return Err(invalid_owner());
    }
    let parent_id = link.parent_table_definition_id;
    let parent = load(&mut **tx, parent_id).await?;
    let direct: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM table_definition_columns col
             JOIN table_definitions child ON child.id = col.table_definition_id
             JOIN table_definitions parent ON parent.id = $3
             WHERE child.id = $1 AND col.physical_name = $2 AND col.child_link_column_id IS NULL
               AND child.is_global = parent.is_global
               AND child.table_kind = parent.table_kind
               AND (child.table_kind = $4 OR (
                   child.table_kind = $5 AND NOT child.is_global
                   AND child.root_table_definition_id = COALESCE(parent.root_table_definition_id, parent.id)
               ))
               AND col.generated_from_physical_column IS NULL
               AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = col.id)
         )",
    )
    .bind(child_id)
    .bind(physical)
    .bind(parent_id)
    .bind(ManagedTableKind::Dynamic.as_str())
    .bind(ManagedTableKind::SystemEditable.as_str())
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if !direct || child.storage.is_some() || parent.storage.is_some() {
        return Err(invalid_owner());
    }

    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT child.id, link.linked_table_id
         FROM table_definitions child
         JOIN table_definition_columns col ON col.table_definition_id = child.id
             AND col.physical_name = child.lifecycle_policy->>'owner_link_column'
         JOIN table_definition_links link ON link.column_id = col.id AND link.source_table_id = child.id
         WHERE child.schema_id = $1 AND NOT child.deleted AND col.child_link_column_id IS NULL",
    )
    .bind(child.schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut edges = rows.into_iter().collect::<HashMap<_, _>>();
    edges.insert(child_id, parent_id);
    validate_ownership_graph(&edges)?;

    // A COPIED link may remember an old version. Ownership is always by live id.
    let owners: Vec<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT {} FROM {} WHERE NOT deleted AND {}",
        quote(physical), child.physical_relation(), child.scope_predicate(),
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let ids = owners.into_iter().collect::<Option<std::collections::BTreeSet<_>>>()
        .ok_or_else(|| crate::i18n::status(Code::FailedPrecondition, "server-owner-required"))?;
    if !ids.is_empty() {
        // Activating ownership changes membership just like a move. Lock the
        // full existing chains and reject missing or protected destinations.
        crate::tables_data::row_locks::guard_owner_chain(tx, parent_id, ids).await?;
    }
    Ok(())
}

/// Only current balances matter. Read projected values and stream heads so
/// unprojected direct entries and imported opening balances are covered too.
/// The caller holds the same definition lock used by the deferred ledger guard.
async fn validate_ledger_restrictions(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    previous: &TableLifecyclePolicy,
    proposed: &TableLifecyclePolicy,
) -> Result<(), Status> {
    use crate::catalog::shared::table_source::{load, quote};

    let added: Vec<_> = proposed.nonnegative_ledger_columns
        .difference(&previous.nonnegative_ledger_columns).cloned().collect();
    if added.is_empty() {
        return Ok(());
    }
    let columns = sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1 FOR UPDATE")
        .bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut **tx, table_id, &[],
    ).await.map_err(crate::error::internal)?;
    let names = ColumnNames::from_mappings(&mappings)?;
    let mut numeric = BTreeSet::new();
    for column in crate::table_script::validation::read_columns(columns)? {
        if column.quantity_ledger && column.field_type.is_numeric() {
            numeric.insert(names.physical(&column.name)?.to_owned());
        }
    }
    if added.iter().any(|name| !numeric.contains(name)) {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-ledger-numeric-only"));
    }
    let source = load(&mut **tx, table_id).await?;
    let projected = added.iter().map(|name| format!("{} < 0", quote(name)))
        .collect::<Vec<_>>().join(" OR ");
    let mut row_ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT target.id FROM {} AS target
         WHERE NOT deleted AND {} AND ({projected} OR EXISTS (
             SELECT 1 FROM unnest($1::text[]) AS col(physical)
             WHERE (SELECT entry.balance FROM quantity_ledger entry
                    WHERE entry.schema_id = $2
                      AND entry.name = $3 || target.id::text || ':' || col.physical
                    ORDER BY entry.id DESC LIMIT 1) < 0
         )) ORDER BY target.id LIMIT 101",
        source.physical_relation(), source.scope_predicate(),
    )))
    .bind(added)
    .bind(source.schema_id)
    .bind(format!("column:{table_id}:"))
    .fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if !row_ids.is_empty() {
        let more = row_ids.len() > 100;
        row_ids.truncate(100);
        return Err(common::grpc_error::with_negative_balance_blockers(
            crate::i18n::status(Code::FailedPrecondition, "server-ledger-negative-current"),
            &proto::NegativeBalanceBlockers { row_ids, more },
        ));
    }
    Ok(())
}

pub(super) async fn restrict_added_ledgers(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    physical: BTreeSet<String>,
) -> Result<(), Status> {
    let mut policy = load_table_lifecycle_policy(&mut **tx, table_id).await?;
    policy.nonnegative_ledger_columns.extend(physical);
    store_lifecycle_policy(tx, table_id, &policy).await?;
    Ok(())
}

/// Run after a formula or a posting of the table changes.
pub(crate) async fn check_live_when_locked(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let policy = load_table_lifecycle_policy(&mut **tx, table_id).await?;
    validate_live_when_locked(tx, table_id, &policy.live_when_locked).await
}

/// A locked row posts nothing when it recalculates, so a chosen column must not post.
async fn validate_live_when_locked(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    live: &BTreeSet<String>,
) -> Result<(), Status> {
    use crate::table_script::dependencies::DependencyKind;
    use common::blueprint::ScriptEnforcement;

    if live.is_empty() {
        return Ok(());
    }
    let columns = sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1")
        .bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let columns = crate::table_script::validation::physical_validation_columns(tx, table_id, columns).await?;
    let mut eligible: Vec<String> = sqlx::query_scalar(
        "SELECT script.target_column FROM table_scripts script
         JOIN table_definition_columns col ON col.table_definition_id = script.table_definitions_id
             AND col.physical_name = script.target_column
         WHERE script.table_definitions_id = $1 AND script.enforcement = $2
           AND NOT EXISTS (SELECT 1 FROM script_dependencies WHERE script_id = script.id AND dependency_type = $3)
           AND NOT EXISTS (SELECT 1 FROM table_definition_ledger_postings WHERE source_column_id = col.id)",
    )
    .bind(table_id)
    .bind(ScriptEnforcement::Strict.as_db())
    .bind(DependencyKind::LedgerEffect)
    .fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    eligible.extend(columns.into_iter().filter(crate::table_definition::models::is_ledger_backed)
        .map(|column| column.name));
    let modules = crate::capabilities::for_table_on(tx, table_id).await?;
    let posted = modules.posted_columns(tx, table_id).await?;
    eligible.retain(|name| !posted.contains(name));
    if live.iter().any(|name| !eligible.contains(name)) {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-live-locked-column"));
    }
    Ok(())
}

async fn live_when_locked_warnings(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    live: &BTreeSet<String>,
) -> Result<Vec<proto::LiveWhenLockedWarning>, Status> {
    use crate::catalog::shared::column_mapping::load_table_column_mappings;
    use crate::error::internal;
    use crate::table_definition::models::{column_semantics, companion_role, is_ledger_backed};

    if live.is_empty() {
        return Ok(Vec::new());
    }
    let mappings = load_table_column_mappings(&mut **tx, table_id, &[]).await.map_err(internal)?;
    let names = ColumnNames::from_mappings(&mappings)?;
    let columns = sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1")
        .bind(table_id).fetch_one(&mut **tx).await.map_err(internal)?;
    let declarations = crate::table_script::validation::read_columns(columns)?;
    let mut calculated = BTreeSet::new();
    for column in declarations.iter().filter(|column| is_ledger_backed(column)) {
        calculated.insert(names.physical(&column.name)?.to_owned());
    }
    let formulas: Vec<String> = sqlx::query_scalar(
        "SELECT target_column FROM table_scripts WHERE table_definitions_id = $1",
    )
    .bind(table_id).fetch_all(&mut **tx).await.map_err(internal)?;
    calculated.extend(formulas);
    let conversions: Vec<(String, String)> = sqlx::query_as(
        "SELECT amount.physical_name, converted.physical_name FROM table_definition_conversions conversion
         JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
         JOIN table_definition_columns converted ON converted.id = conversion.converted_column_id
         WHERE amount.table_definition_id = $1",
    )
    .bind(table_id).fetch_all(&mut **tx).await.map_err(internal)?;
    let conversions = conversions.into_iter().collect::<HashMap<_, _>>();
    let linked = crate::catalog::shared::link_paths::virtual_columns(tx, table_id).await?;
    for column in &mappings {
        let name = &column.physical_name;
        let parent = column.generated_from_physical_column.as_deref();
        if column.field_type.link_target().is_some() || linked.contains(name) {
            calculated.remove(name);
        } else if column_semantics(&column.field_type, parent).read_only
            || matches!(
                column.generated_role.as_deref(),
                Some(companion_role::CONVERTED | companion_role::RATE_DATE)
            )
        {
            calculated.insert(name.clone());
        }
    }

    let inputs = same_row_inputs(tx, table_id).await?;
    let mut warnings = Vec::new();
    for output in live {
        let mut locked_inputs = Vec::new();
        for input in inputs.get(output).into_iter().flatten() {
            if calculated.contains(input) && !live.contains(input) {
                locked_inputs.push(names.alias(input)?.to_owned());
            }
        }
        let locked_conversion = conversions.get(output)
            .map(|name| names.alias(name).map(str::to_owned)).transpose()?;
        if !locked_inputs.is_empty() || locked_conversion.is_some() {
            locked_inputs.sort();
            warnings.push(proto::LiveWhenLockedWarning {
                column: names.alias(output)?.to_owned(),
                locked_inputs,
                locked_conversion,
            });
        }
    }
    warnings.sort_by(|a, b| a.column.cmp(&b.column));
    Ok(warnings)
}

/// Stores a validated policy. Returns the definition's new revision, or
/// `None` when the stored policy was already this one.
async fn store_lifecycle_policy(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    policy: &TableLifecyclePolicy,
) -> Result<Option<i64>, Status> {
    let previous = load_table_lifecycle_policy(&mut **tx, table_definition_id).await?;
    validate_ledger_restrictions(tx, table_definition_id, &previous, policy).await?;
    validate_live_when_locked(tx, table_definition_id, &policy.live_when_locked).await?;
    if previous.owner_link_column != policy.owner_link_column {
        validate_owner_change(tx, table_definition_id, &previous, policy).await?;
    }
    if previous == *policy {
        return Ok(None);
    }
    let value = serde_json::to_value(policy).map_err(crate::error::internal)?;
    let row_revision = sqlx::query_scalar(
        "UPDATE table_definitions SET lifecycle_policy = $2 WHERE id = $1 RETURNING row_revision",
    )
    .bind(table_definition_id)
    .bind(value)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if previous.live_when_locked != policy.live_when_locked {
        let modules = crate::capabilities::for_table_on(tx, table_definition_id).await?;
        modules.live_when_locked_changed(tx, table_definition_id).await?;
        let added = policy.live_when_locked.difference(&previous.live_when_locked).cloned().collect();
        crate::tables_data::operations::live_results::newly_live(tx, table_definition_id, added).await?;
    }
    Ok(Some(row_revision))
}

/// Resolve public blueprint aliases within the import transaction.
pub(crate) async fn restore_lifecycle_policy_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    declared: &TableLifecyclePolicy,
) -> Result<(), Status> {
    let mut policy = declared.clone();
    resolve_policy_aliases(tx, table_definition_id, &mut policy).await?;
    store_lifecycle_policy(tx, table_definition_id, &policy).await?;
    Ok(())
}

/// A module's declared policy, stored while the table still has the default
/// one; a policy someone set since is kept.
pub(crate) async fn apply_declared_lifecycle_policy(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    declared: &TableLifecyclePolicy,
) -> Result<(), Status> {
    if load_table_lifecycle_policy(&mut **tx, table_definition_id).await?
        != TableLifecyclePolicy::default()
    {
        return Ok(());
    }
    declared.validate_invariants().map_err(invalid_policy)?;
    store_lifecycle_policy(tx, table_definition_id, declared).await?;
    Ok(())
}

/// Copies retain physical column names. The copied owner must still resolve.
pub(crate) async fn copy_lifecycle_policies(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    let mut pairs = table_id_map.iter().collect::<Vec<_>>();
    pairs.sort();
    for (source_id, target_id) in pairs {
        let policy = load_table_lifecycle_policy(&mut **tx, *source_id).await?;
        if policy == TableLifecyclePolicy::default() {
            continue;
        }
        store_lifecycle_policy(tx, *target_id, &policy).await?;
    }
    Ok(())
}

fn invalid_policy(detail: &str) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-lifecycle-policy-invalid",
        &[("detail", detail.to_string())],
    )
}

pub(crate) fn lifecycle_policy_from_proto(
    policy: Option<proto::TableLifecyclePolicy>,
) -> Result<TableLifecyclePolicy, Status> {
    let policy = policy.ok_or_else(|| invalid_policy("policy is required"))?;
    let on_profile_approval = match TableProfileApprovalPolicy::try_from(policy.on_profile_approval) {
        Ok(TableProfileApprovalPolicy::SealAllRows) => ProfileApprovalPolicy::SealAllRows,
        Ok(TableProfileApprovalPolicy::KeepOpen) => ProfileApprovalPolicy::KeepOpen,
        _ => return Err(invalid_policy("on_profile_approval must be a known, specified value")),
    };
    let policy = TableLifecyclePolicy {
        owner_link_column: policy.owner_link_column,
        nonnegative_ledger_columns: policy.nonnegative_ledger_columns.into_iter().collect(),
        live_when_locked: policy.live_when_locked.into_iter().collect(),
        on_profile_approval,
    };
    policy.validate_invariants().map_err(invalid_policy)?;
    Ok(policy)
}

pub(crate) fn lifecycle_policy_to_proto(policy: TableLifecyclePolicy) -> proto::TableLifecyclePolicy {
    let on_profile_approval = match policy.on_profile_approval {
        ProfileApprovalPolicy::SealAllRows => TableProfileApprovalPolicy::SealAllRows,
        ProfileApprovalPolicy::KeepOpen => TableProfileApprovalPolicy::KeepOpen,
    };
    proto::TableLifecyclePolicy {
        owner_link_column: policy.owner_link_column,
        nonnegative_ledger_columns: policy.nonnegative_ledger_columns.into_iter().collect(),
        live_when_locked: policy.live_when_locked.into_iter().collect(),
        on_profile_approval: on_profile_approval.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_restrictions_cannot_be_silently_removed() {
        let value = serde_json::json!({ "freeze_mode": "on_insert", "unfreeze_policy": "forbidden" });
        assert_eq!(read_lifecycle_policy(1, value).unwrap_err().code(), Code::FailedPrecondition);
    }

    #[test]
    fn public_policy_round_trips_ownership_approval_and_ledger_restrictions() {
        let policy = TableLifecyclePolicy {
            owner_link_column: Some("Order".into()),
            nonnegative_ledger_columns: BTreeSet::from(["Available".into()]),
            live_when_locked: BTreeSet::from(["Paid".into(), "Due".into()]),
            on_profile_approval: ProfileApprovalPolicy::KeepOpen,
        };
        let wire = lifecycle_policy_to_proto(policy.clone());
        assert_eq!(lifecycle_policy_from_proto(Some(wire.clone())).unwrap(), policy);
        for invalid in [
            proto::TableLifecyclePolicy { on_profile_approval: 0, ..wire.clone() },
            proto::TableLifecyclePolicy { owner_link_column: Some(" ".into()), ..wire },
        ] {
            assert_eq!(lifecycle_policy_from_proto(Some(invalid)).unwrap_err().code(), Code::InvalidArgument);
        }
    }
}

//! Per-table rules for freezing, sealing and retiring rows.
//!
//! The policy lives in `table_definitions.lifecycle_policy`; `{}` is the
//! default [`TableLifecyclePreset::Record`] policy. Its parent freeze link is
//! stored by its physical column name. The public API speaks column aliases
//! and resolves them once, in [`set_table_lifecycle_policy`].

use std::collections::{BTreeMap, BTreeSet, HashMap};

pub use common::lifecycle_policy::{
    FreezeMode, ProfileApprovalPolicy, RetirementPolicy, TableLifecyclePolicy,
    TableLifecyclePreset, UnfreezePolicy,
};
use common::proto::kompress::table_definition::{
    self as proto, TableFreezeMode, TableProfileApprovalPolicy, TableRetirementPolicy,
    TableUnfreezePolicy,
};
use sqlx::{PgExecutor, Postgres, Transaction};
use tonic::{Code, Status};

use crate::catalog::shared::row_data::ColumnNames;
use crate::catalog::shared::table_resolution::{ResolvedTable, resolve_visible_table};
use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::{
    TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
};

/// The table a parent freeze link points at.
#[derive(Clone, Debug)]
pub(crate) struct ParentFreezeLink {
    pub parent_table_definition_id: i64,
    pub parent_schema_id: i64,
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
    read_lifecycle_policy(value)
}

fn read_lifecycle_policy(value: serde_json::Value) -> Result<TableLifecyclePolicy, Status> {
    serde_json::from_value(value).map_err(|error| {
        crate::error::internal(format!("Stored lifecycle policy is invalid: {error}"))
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

/// The columns a module's frozen lock leaves open to ledger projections: the
/// declared ledger columns when the table's policy allows it, else none.
pub(crate) async fn frozen_projection_columns_in_tx(
    tx: &mut sqlx::PgConnection,
    table_definition_id: i64,
) -> Result<Vec<String>, Status> {
    if load_table_lifecycle_policy(&mut *tx, table_definition_id)
        .await?
        .allow_ledger_projections_when_frozen
    {
        declared_ledger_projection_columns_in_tx(tx, table_definition_id).await
    } else {
        Ok(Vec::new())
    }
}

/// The link `physical` declares on the table, when it is a stored link.
pub(crate) async fn parent_freeze_link(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    physical: &str,
) -> Result<Option<ParentFreezeLink>, Status> {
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
        |(parent_table_definition_id, parent_schema_id)| ParentFreezeLink {
            parent_table_definition_id,
            parent_schema_id,
        },
    ))
}

/// Checks the policy against the table it is meant for.
pub(crate) async fn validate_lifecycle_policy_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    policy: &TableLifecyclePolicy,
) -> Result<(), Status> {
    policy.validate_invariants().map_err(invalid_policy)?;
    if policy.freeze_mode == FreezeMode::OnInsert {
        let source =
            crate::catalog::shared::table_source::load(&mut **tx, table_definition_id).await?;
        if !crate::tables_data::row_locks::supports_row_locks(tx, &source).await? {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-row-lock-unsupported",
            ));
        }
    }
    if policy.unfreeze_policy == UnfreezePolicy::AuditedWithReason {
        crate::catalog::shared::features::require(
            &mut **tx,
            table_definition_id,
            common::proto::kompress::table_definition::CatalogFeature::SaveRowVersions,
        )
        .await?;
    }
    if let Some(physical) = &policy.parent_freeze_link_column
        && parent_freeze_link(tx, table_definition_id, physical)
            .await?
            .is_none()
    {
        let label = sqlx::query_scalar::<_, String>(
            "SELECT display_name FROM table_definition_columns
             WHERE table_definition_id = $1 AND physical_name = $2 AND child_link_column_id IS NULL",
        )
        .bind(table_definition_id)
        .bind(physical)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::error::internal("Parent freeze link has no public alias mapping"))?;
        return Err(crate::i18n::status_args(
            Code::InvalidArgument,
            "server-lifecycle-parent-link",
            &[("column", label)],
        ));
    }
    Ok(())
}

/// Sets a table's lifecycle policy. The policy's parent freeze link names a
/// column by its public alias.
pub async fn set_table_lifecycle_policy(
    db_pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    policy: TableLifecyclePolicy,
    expected_row_version: i64,
) -> Result<(TableLifecyclePolicy, i64), Status> {
    let (policy, row_revision, _) =
        save_lifecycle_policy(db_pool, profile_name, table_name, policy, expected_row_version)
            .await?;
    Ok((policy, row_revision))
}

pub(crate) async fn set_table_lifecycle_policy_public(
    db_pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    policy: TableLifecyclePolicy,
    expected_row_version: i64,
) -> Result<(TableLifecyclePolicy, i64), Status> {
    let (_, row_revision, policy) =
        save_lifecycle_policy(db_pool, profile_name, table_name, policy, expected_row_version)
            .await?;
    Ok((policy, row_revision))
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
    let (value, row_revision, parent_alias, owner_alias): (serde_json::Value, i64, Option<String>, Option<String>) =
        sqlx::query_as(
            "SELECT definition.lifecycle_policy, definition.row_revision, parent_link.display_name, owner_link.display_name
             FROM table_definitions definition
             LEFT JOIN table_definition_columns parent_link
               ON parent_link.table_definition_id = definition.id
              AND parent_link.child_link_column_id IS NULL
              AND parent_link.physical_name = definition.lifecycle_policy->>'parent_freeze_link_column'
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
    let mut policy = read_lifecycle_policy(value)?;
    if policy.parent_freeze_link_column.is_some() && parent_alias.is_none() {
        return Err(crate::error::internal("Parent freeze link has no public alias mapping"));
    }
    if policy.owner_link_column.is_some() && owner_alias.is_none() {
        return Err(crate::error::internal("Owner link has no public alias mapping"));
    }
    policy.owner_link_column = owner_alias;
    policy.parent_freeze_link_column = parent_alias;
    Ok((policy, row_revision))
}

async fn resolve_policy_links(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    policy: &mut TableLifecyclePolicy,
) -> Result<TableLifecyclePolicy, Status> {
    let mut public = policy.clone();
    if policy.parent_freeze_link_column.is_some() || policy.owner_link_column.is_some() {
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut **tx, table_id, &[],
        )
        .await
        .map_err(crate::error::internal)?;
        let names = ColumnNames::from_mappings(&mappings)?;
        for (stored, display) in [
            (&mut policy.parent_freeze_link_column, &mut public.parent_freeze_link_column),
            (&mut policy.owner_link_column, &mut public.owner_link_column),
        ] {
            if let Some(alias) = stored {
                let physical = names.physical(alias)?;
                *display = Some(names.alias(physical)?.to_owned());
                *alias = physical.to_owned();
            }
        }
    }
    Ok(public)
}

async fn save_lifecycle_policy(
    db_pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    mut policy: TableLifecyclePolicy,
    expected_row_version: i64,
) -> Result<(TableLifecyclePolicy, i64, TableLifecyclePolicy), Status> {
    if expected_row_version < 1 {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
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
    let row_revision: i64 = sqlx::query_scalar(
        "SELECT row_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE",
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

    let public = resolve_policy_links(&mut tx, resolved.table_definition_id, &mut policy).await?;
    validate_lifecycle_policy_in_tx(&mut tx, resolved.table_definition_id, &policy).await?;
    let existing = load_table_lifecycle_policy(&mut *tx, resolved.table_definition_id).await?;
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
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;
    Ok((policy, row_version, public))
}

/// Refuses removing a column referenced by the table's `parent_freeze_link_column`.
pub(crate) async fn guard_column_removal(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    removed_physical_columns: &[String],
) -> Result<(), Status> {
    if removed_physical_columns.is_empty() {
        return Ok(());
    }
    let policy = load_table_lifecycle_policy(&mut **tx, table_definition_id).await?;
    if policy.owner_link_column.as_ref().is_some_and(|link| removed_physical_columns.contains(link)) {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-owner-remove-link"));
    }
    let Some(parent_physical) = policy.parent_freeze_link_column else {
        return Ok(());
    };
    if !removed_physical_columns
        .iter()
        .any(|column| column == &parent_physical)
    {
        return Ok(());
    }
    let label = sqlx::query_scalar::<_, String>(
        "SELECT display_name FROM table_definition_columns
         WHERE table_definition_id = $1 AND physical_name = $2 AND child_link_column_id IS NULL",
    )
    .bind(table_definition_id)
    .bind(&parent_physical)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .unwrap_or(parent_physical);
    Err(crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-lifecycle-parent-link-remove",
        &[("column", label)],
    ))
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
    let link = parent_freeze_link(tx, child_id, physical).await?.ok_or_else(invalid_owner)?;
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
               AND child.table_kind = $4 AND parent.table_kind = $4 AND child.is_global = parent.is_global
               AND col.generated_from_physical_column IS NULL
               AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = col.id)
         )",
    )
    .bind(child_id)
    .bind(physical)
    .bind(parent_id)
    .bind(ManagedTableKind::Dynamic.as_str())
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
    let orphan: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (
             SELECT 1 FROM {} child WHERE NOT child.deleted AND {}
               AND NOT EXISTS (SELECT 1 FROM {} parent WHERE parent.id = child.{} AND NOT parent.deleted AND {})
         )",
        child.physical_relation(), child.scope_predicate(),
        parent.physical_relation(), quote(physical), parent.scope_predicate(),
    )))
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if orphan {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-owner-required"));
    }
    Ok(())
}

/// Stores a validated policy. Returns the definition's new revision, or
/// `None` when the stored policy was already this one.
async fn store_lifecycle_policy(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    policy: &TableLifecyclePolicy,
) -> Result<Option<i64>, Status> {
    let previous = load_table_lifecycle_policy(&mut **tx, table_definition_id).await?;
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
    Ok(Some(row_revision))
}

/// Restores a lifecycle policy from a blueprint declaration (where
/// `parent_freeze_link_column` is a public display alias) onto a newly imported
/// table inside the import transaction.
pub(crate) async fn restore_lifecycle_policy_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    declared: &TableLifecyclePolicy,
) -> Result<(), Status> {
    let mut policy = declared.clone();
    resolve_policy_links(tx, table_definition_id, &mut policy).await?;
    validate_lifecycle_policy_in_tx(tx, table_definition_id, &policy).await?;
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
    validate_lifecycle_policy_in_tx(tx, table_definition_id, declared).await?;
    store_lifecycle_policy(tx, table_definition_id, declared).await?;
    Ok(())
}

/// Copies each source table's policy to its copy. A copy keeps physical
/// names, so the parent freeze link is kept as long as its link was copied.
pub(crate) async fn copy_lifecycle_policies(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    let mut pairs = table_id_map.iter().collect::<Vec<_>>();
    pairs.sort();
    for (source_id, target_id) in pairs {
        let mut policy = load_table_lifecycle_policy(&mut **tx, *source_id).await?;
        if policy == TableLifecyclePolicy::default() {
            continue;
        }
        if let Some(physical) = &policy.parent_freeze_link_column
            && parent_freeze_link(tx, *target_id, physical)
                .await?
                .is_none()
        {
            policy.parent_freeze_link_column = None;
        }
        validate_lifecycle_policy_in_tx(tx, *target_id, &policy).await?;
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
    let freeze_mode = match TableFreezeMode::try_from(policy.freeze_mode) {
        Ok(TableFreezeMode::None) => FreezeMode::None,
        Ok(TableFreezeMode::Manual) => FreezeMode::Manual,
        Ok(TableFreezeMode::WorkflowOrModule) => FreezeMode::WorkflowOrModule,
        Ok(TableFreezeMode::OnInsert) => FreezeMode::OnInsert,
        _ => return Err(invalid_policy("freeze_mode must be a known, specified value")),
    };
    let unfreeze_policy = match TableUnfreezePolicy::try_from(policy.unfreeze_policy) {
        Ok(TableUnfreezePolicy::Allowed) => UnfreezePolicy::Allowed,
        Ok(TableUnfreezePolicy::AuditedWithReason) => UnfreezePolicy::AuditedWithReason,
        Ok(TableUnfreezePolicy::Forbidden) => UnfreezePolicy::Forbidden,
        _ => return Err(invalid_policy("unfreeze_policy must be a known, specified value")),
    };
    let retirement = match TableRetirementPolicy::try_from(policy.retirement) {
        Ok(TableRetirementPolicy::Enabled) => RetirementPolicy::Enabled,
        Ok(TableRetirementPolicy::Disabled) => RetirementPolicy::Disabled,
        _ => return Err(invalid_policy("retirement must be a known, specified value")),
    };
    let on_profile_approval = match TableProfileApprovalPolicy::try_from(policy.on_profile_approval) {
        Ok(TableProfileApprovalPolicy::SealAllRows) => ProfileApprovalPolicy::SealAllRows,
        Ok(TableProfileApprovalPolicy::KeepOpen) => ProfileApprovalPolicy::KeepOpen,
        _ => return Err(invalid_policy("on_profile_approval must be a known, specified value")),
    };
    if policy
        .parent_freeze_link_column
        .as_deref()
        .is_some_and(|alias| alias.trim().is_empty())
    {
        return Err(invalid_policy("parent_freeze_link_column must not be blank"));
    }
    Ok(TableLifecyclePolicy {
        freeze_mode,
        unfreeze_policy,
        allow_ledger_projections_when_frozen: policy.allow_ledger_projections_when_frozen,
        parent_freeze_link_column: policy.parent_freeze_link_column,
        owner_link_column: policy.owner_link_column,
        retirement,
        on_profile_approval,
    })
}

pub(crate) fn lifecycle_policy_to_proto(policy: TableLifecyclePolicy) -> proto::TableLifecyclePolicy {
    let freeze_mode = match policy.freeze_mode {
        FreezeMode::None => TableFreezeMode::None,
        FreezeMode::Manual => TableFreezeMode::Manual,
        FreezeMode::WorkflowOrModule => TableFreezeMode::WorkflowOrModule,
        FreezeMode::OnInsert => TableFreezeMode::OnInsert,
    };
    let unfreeze_policy = match policy.unfreeze_policy {
        UnfreezePolicy::Allowed => TableUnfreezePolicy::Allowed,
        UnfreezePolicy::AuditedWithReason => TableUnfreezePolicy::AuditedWithReason,
        UnfreezePolicy::Forbidden => TableUnfreezePolicy::Forbidden,
    };
    let retirement = match policy.retirement {
        RetirementPolicy::Enabled => TableRetirementPolicy::Enabled,
        RetirementPolicy::Disabled => TableRetirementPolicy::Disabled,
    };
    let on_profile_approval = match policy.on_profile_approval {
        ProfileApprovalPolicy::SealAllRows => TableProfileApprovalPolicy::SealAllRows,
        ProfileApprovalPolicy::KeepOpen => TableProfileApprovalPolicy::KeepOpen,
    };
    proto::TableLifecyclePolicy {
        freeze_mode: freeze_mode.into(),
        unfreeze_policy: unfreeze_policy.into(),
        allow_ledger_projections_when_frozen: policy.allow_ledger_projections_when_frozen,
        parent_freeze_link_column: policy.parent_freeze_link_column,
        owner_link_column: policy.owner_link_column,
        retirement: retirement.into(),
        on_profile_approval: on_profile_approval.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_policy_is_the_record_preset_and_reads_from_an_empty_object() {
        let record = TableLifecyclePolicy::from_preset(TableLifecyclePreset::Record);
        assert_eq!(TableLifecyclePolicy::default(), record);
        assert_eq!(
            serde_json::from_value::<TableLifecyclePolicy>(serde_json::json!({})).unwrap(),
            record
        );
        assert!(record.allow_ledger_projections_when_frozen);
        assert_eq!(
            record.on_profile_approval,
            ProfileApprovalPolicy::SealAllRows
        );
    }

    #[test]
    fn policies_round_trip_in_snake_case_and_reject_unknown_fields() {
        let policy = TableLifecyclePolicy {
            parent_freeze_link_column: Some("col_3".into()),
            ..TableLifecyclePolicy::from_preset(TableLifecyclePreset::Document)
        };
        let value = serde_json::to_value(&policy).unwrap();
        assert_eq!(value["freeze_mode"], "workflow_or_module");
        assert_eq!(value["unfreeze_policy"], "forbidden");
        assert_eq!(
            serde_json::from_value::<TableLifecyclePolicy>(value).unwrap(),
            policy
        );
        assert!(
            serde_json::from_value::<TableLifecyclePolicy>(serde_json::json!({"freeze": "manual"}))
                .is_err()
        );
    }

    #[test]
    fn the_append_only_preset_seals_on_insert() {
        let policy = TableLifecyclePolicy::from_preset(TableLifecyclePreset::AppendOnly);
        assert_eq!(policy.freeze_mode, FreezeMode::OnInsert);
        assert_eq!(policy.unfreeze_policy, UnfreezePolicy::Forbidden);
        assert!(!policy.allow_ledger_projections_when_frozen);
        assert_eq!(policy.retirement, RetirementPolicy::Disabled);
    }
}

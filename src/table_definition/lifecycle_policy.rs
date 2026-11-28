//! Per-table lifecycle policy: how a table's rows are versioned, frozen and
//! sealed.
//!
//! The policy lives in `table_definitions.lifecycle_policy`; `{}` is the
//! default [`TableLifecyclePreset::Record`] policy. Its parent freeze link is
//! stored by its physical column name. The public API speaks column aliases
//! and resolves them once, in [`set_table_lifecycle_policy`].

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use sqlx::{PgExecutor, Postgres, Transaction};
use tonic::{Code, Status};

use crate::db::DatabaseContext;

/// A named starting point for a table's policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableLifecyclePreset {
    /// Ordinary records: versions are saved on request.
    Record,
    /// Rows other records copy: an edit that saved records would see saves a
    /// version first.
    MasterData,
    /// Issued documents: every edit saves a version and a frozen row stays
    /// frozen.
    Document,
    /// Rows are sealed as they are written and never change.
    AppendOnly,
}

/// When a row version is saved.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VersioningMode {
    /// Only on request; an edit that would change a saved record is refused.
    #[default]
    Manual,
    /// Before an edit that saved records reading the row through a COPIED
    /// link would see.
    AutoOnCopiedImpact,
    /// Before every edit that changes the row.
    AutoOnEveryEdit,
}

/// How rows get frozen.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FreezeMode {
    /// Rows are never frozen by hand.
    None,
    /// A user freezes a row.
    #[default]
    Manual,
    /// A workflow or module freezes a row, e.g. when it issues a document.
    WorkflowOrModule,
    /// Every row is sealed as soon as it is inserted.
    OnInsert,
}

/// Whether a manually frozen row may be reopened.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnfreezePolicy {
    #[default]
    Allowed,
    /// Only with a reason; the frozen state is saved as a version first.
    AuditedWithReason,
    Forbidden,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetirementPolicy {
    #[default]
    Enabled,
    Disabled,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfileApprovalPolicy {
    #[default]
    SealAllRows,
    KeepOpen,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TableLifecyclePolicy {
    pub versioning_mode: VersioningMode,
    pub freeze_mode: FreezeMode,
    pub unfreeze_policy: UnfreezePolicy,
    /// Whether a frozen row still accepts ledger projections into its
    /// ledger-backed columns.
    pub allow_ledger_projections_when_frozen: bool,
    /// Physical name of the link column whose target row freezes this row:
    /// while the parent is frozen or sealed, its lines cannot change.
    pub parent_freeze_link_column: Option<String>,
    pub retirement: RetirementPolicy,
    pub on_profile_approval: ProfileApprovalPolicy,
}

impl Default for TableLifecyclePolicy {
    fn default() -> Self {
        Self::from_preset(TableLifecyclePreset::Record)
    }
}

impl TableLifecyclePolicy {
    pub fn from_preset(preset: TableLifecyclePreset) -> Self {
        let record = Self {
            versioning_mode: VersioningMode::Manual,
            freeze_mode: FreezeMode::Manual,
            unfreeze_policy: UnfreezePolicy::Allowed,
            allow_ledger_projections_when_frozen: true,
            parent_freeze_link_column: None,
            retirement: RetirementPolicy::Enabled,
            on_profile_approval: ProfileApprovalPolicy::SealAllRows,
        };
        match preset {
            TableLifecyclePreset::Record => record,
            TableLifecyclePreset::MasterData => Self {
                versioning_mode: VersioningMode::AutoOnCopiedImpact,
                ..record
            },
            TableLifecyclePreset::Document => Self {
                versioning_mode: VersioningMode::AutoOnEveryEdit,
                freeze_mode: FreezeMode::WorkflowOrModule,
                unfreeze_policy: UnfreezePolicy::Forbidden,
                ..record
            },
            TableLifecyclePreset::AppendOnly => Self {
                freeze_mode: FreezeMode::OnInsert,
                unfreeze_policy: UnfreezePolicy::Forbidden,
                allow_ledger_projections_when_frozen: false,
                retirement: RetirementPolicy::Disabled,
                ..record
            },
        }
    }

    /// Whether an edit saves a version before it changes the row.
    pub fn auto_versioning(&self) -> bool {
        self.versioning_mode != VersioningMode::Manual
    }
}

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
    if policy.freeze_mode == FreezeMode::OnInsert {
        if policy.unfreeze_policy != UnfreezePolicy::Forbidden {
            return Err(invalid_policy(
                "an append-only table must forbid unfreezing",
            ));
        }
        if policy.allow_ledger_projections_when_frozen {
            return Err(invalid_policy(
                "a sealed append-only row accepts no ledger projection",
            ));
        }
        let source =
            crate::catalog::shared::table_source::load(&mut **tx, table_definition_id).await?;
        if !crate::tables_data::row_locks::supports_row_locks(tx, &source).await? {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-row-lock-unsupported",
            ));
        }
    }
    if policy.auto_versioning() || policy.unfreeze_policy == UnfreezePolicy::AuditedWithReason {
        crate::catalog::shared::features::require(
            &mut **tx,
            table_definition_id,
            common::proto::komp_ac::table_definition::CatalogFeature::ArchiveRows,
        )
        .await?;
    }
    if let Some(physical) = &policy.parent_freeze_link_column
        && parent_freeze_link(tx, table_definition_id, physical)
            .await?
            .is_none()
    {
        let label = sqlx::query_scalar::<_, String>(
            "SELECT display_name FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
        )
        .bind(table_definition_id)
        .bind(physical)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .unwrap_or_else(|| physical.clone());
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
    mut policy: TableLifecyclePolicy,
    expected_row_version: i64,
) -> Result<(TableLifecyclePolicy, i64), Status> {
    use crate::table_definition::operations::post_table_definition::{
        TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
    };
    let profile_name = validate_profile_scope(profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name = validate_table_identifier(table_name, TableIdentifierKind::UserTable)?;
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
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *tx,
        &profile_name,
        &table_name,
    )
    .await?;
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

    if let Some(alias) = policy.parent_freeze_link_column.take() {
        let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut *tx,
            resolved.table_definition_id,
            &[],
        )
        .await
        .map_err(crate::error::internal)?;
        let names = crate::catalog::shared::row_data::ColumnNames::from_mappings(&mappings)?;
        policy.parent_freeze_link_column = Some(names.physical(&alias)?.to_owned());
    }
    validate_lifecycle_policy_in_tx(&mut tx, resolved.table_definition_id, &policy).await?;
    let row_version = store_lifecycle_policy(&mut tx, resolved.table_definition_id, &policy)
        .await?
        .unwrap_or(row_revision);
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;
    Ok((policy, row_version))
}

/// Stores a validated policy. Returns the definition's new revision, or
/// `None` when the stored policy was already this one.
async fn store_lifecycle_policy(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    policy: &TableLifecyclePolicy,
) -> Result<Option<i64>, Status> {
    if load_table_lifecycle_policy(&mut **tx, table_definition_id).await? == *policy {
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
        assert_eq!(value["versioning_mode"], "auto_on_every_edit");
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
        assert!(!policy.auto_versioning());
    }
}

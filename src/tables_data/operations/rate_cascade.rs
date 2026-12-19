//! Propagate an accepted quote along explicit lifecycle ownership edges. The
//! ordinary writer has already locked and preserved the owner's pre-edit tree.
use std::collections::{BTreeMap, BTreeSet};

use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::ledger_correction::Table;
use super::ledger_review::Effects;
use super::{owned_history, row_versioning};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::row_data::ColumnNames;
use crate::catalog::shared::table_source::{self, quote};
use crate::column_types::conversion::{
    self, ConversionColumn, RateReview, SaveContext, SavedConversion,
};
use crate::column_types::row_currency::CurrencySources;
use crate::error::internal;
use crate::ledgers::posting::LedgerPosting;
use crate::modules::exchange_rates::application::stored_rate;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::table_script::dependencies::{DependencyKind, ScriptDependencyContext};
use crate::table_script::derived::{DerivedModel, Input};
use crate::tables_data::row_locks::{self, RowMutationKind};

#[derive(sqlx::FromRow)]
struct Child {
    id: i64,
    table_name: String,
    owner_link: String,
}

/// A normal link to this owner, even on a table with an inherited rate,
/// does not make the linked row a member of this owner's collection.
async fn children(
    tx: &mut Transaction<'_, Postgres>,
    owner: i64,
    groups: &[String],
) -> Result<Vec<Child>, Status> {
    sqlx::query_as(
        "SELECT child.id, child.table_name, col.physical_name AS owner_link
         FROM active_table_definitions parent
         JOIN table_definition_links link ON link.linked_table_id = parent.id
         JOIN active_table_definitions child ON child.id = link.source_table_id AND child.schema_id = parent.schema_id
         JOIN table_definition_columns col ON col.id = link.column_id AND col.table_definition_id = child.id
           AND col.physical_name = child.lifecycle_policy->>'owner_link_column'
         WHERE parent.id = $1 AND EXISTS (
             SELECT 1 FROM table_definition_conversions rate
             JOIN table_definition_columns amount ON amount.id = rate.amount_column_id
             WHERE amount.table_definition_id = child.id AND rate.inherit_owner_rate
               AND rate.rate_group = ANY($2)
         )
         ORDER BY child.id FOR SHARE OF child",
    )
    .bind(owner)
    .bind(groups)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)
}

/// A first settlement can affect a whole tree even if there is no previous
/// owner proof to pin. Let the writer capture it before any amounts change.
pub(super) async fn has_inheriting_children(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    row_id: i64,
    groups: &[String],
) -> Result<bool, Status> {
    for child in children(tx, table_id, groups).await? {
        let source = table_source::load(&mut **tx, child.id).await?;
        if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE {} = $1 AND NOT deleted AND ({}))",
            source.physical_relation(),
            quote(&child.owner_link),
            source.scope_predicate(),
        )))
        .bind(row_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Changing an amount creates new row evidence even when its quote stays
/// exactly the same. Compare the basis and the observation of the group,
/// taking the first nonempty proof on each side independently.
pub(super) async fn changed_groups(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    columns: &[ConversionColumn],
    before: &[SavedConversion],
    after: &[SavedConversion],
) -> Result<Vec<String>, Status> {
    let mut groups = BTreeMap::new();
    for (index, column) in columns.iter().enumerate() {
        if column.rate_group.is_empty() {
            continue;
        }
        let (_, old, new) = groups
            .entry(&column.rate_group)
            .or_insert((index, None, None));
        *old = old.or(before[index].link);
        *new = new.or(after[index].link);
    }
    let mut changed = Vec::new();
    for (group, (index, old, new)) in groups {
        if before[index].currency == after[index].currency {
            if old == new {
                continue;
            }
            if let (Some(a), Some(b), Some(currency)) = (old, new, after[index].currency.as_deref())
            {
                let target = columns[index].target.iso_alpha_code;
                if stored_rate(tx, profile, a, currency, target).await?
                    == stored_rate(tx, profile, b, currency, target).await?
                {
                    continue;
                }
            }
        }
        changed.push(group.clone());
    }
    Ok(changed)
}

pub(super) async fn after_settlement(
    tx: &mut Transaction<'_, Postgres>,
    context: &SaveContext<'_>,
    conversions: &[ConversionColumn],
    before: &[SavedConversion],
    review: Option<&RateReview<'_>>,
    effects: Option<&mut Effects>,
) -> Result<(), Status> {
    // Restore walks the reviewed membership itself. Validate its final tree
    // after all selected edits, moves and removals, never midway through it.
    if review.is_some_and(|rates| rates.restore.is_some())
        || conversions
            .iter()
            .all(|column| column.rate_group.is_empty())
    {
        return Ok(());
    }
    let table_id = context.table_definition_id;
    let mappings = load_table_column_mappings(&mut **tx, table_id, &[])
        .await
        .map_err(internal)?;
    let sources = CurrencySources::load(tx, table_id, &mappings).await?;
    let after =
        conversion::read_saved(tx, conversions, &sources, context.source, context.record_id)
            .await?;
    let groups = changed_groups(tx, context.profile_name, conversions, before, &after).await?;
    if groups.is_empty() {
        return Ok(());
    }
    let changed = changed_columns(conversions, before, &after);
    let role = effects.as_deref().map(|effects| effects.role.clone());
    Cascade {
        profile: context.profile_name,
        actor: context.actor,
        role,
        purpose: Purpose::Settle(effects),
    }
    .visit(tx, table_id, context.record_id, &groups, &changed)
    .await
}

fn changed_columns(
    conversions: &[ConversionColumn],
    before: &[SavedConversion],
    after: &[SavedConversion],
) -> BTreeSet<String> {
    let mut changed = BTreeSet::new();
    for (index, (column, new)) in conversions.iter().zip(after).enumerate() {
        let Some(old) = before.get(index) else {
            // A new line also affects a total if its conversion is waiting.
            if new.amount.is_some() {
                changed.insert(column.amount.clone());
                changed.insert(column.converted.clone());
            }
            continue;
        };
        for (name, differs) in [
            (
                &column.amount,
                old.amount != new.amount || old.currency != new.currency,
            ),
            (
                &column.converted,
                old.converted != new.converted || old.amount.is_some() != new.amount.is_some(),
            ),
            (&column.link, old.link != new.link),
            (&column.date, old.date != new.date),
            (&column.rate_mode, old.rate_mode != new.rate_mode),
            (&column.rate_date, old.rate_date != new.rate_date),
            (
                &column.rate,
                old.rate != new.rate || old.rate_version != new.rate_version,
            ),
        ] {
            if differs {
                changed.insert(name.clone());
            }
        }
    }
    changed
}

pub(super) async fn validate_restored_children(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table_id: i64,
    row_id: i64,
    actor: Uuid,
    role: &str,
    groups: &[String],
) -> Result<(), Status> {
    if groups.is_empty() {
        return Ok(());
    }
    Cascade {
        profile,
        actor: Some(actor),
        role: Some(role.to_owned()),
        purpose: Purpose::ValidateRestore,
    }
    .visit(tx, table_id, row_id, groups, &BTreeSet::new())
    .await
}

enum Purpose<'a> {
    Settle(Option<&'a mut Effects>),
    ValidateRestore,
}

fn restore_children() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-conversion-restore-children")
}

struct Cascade<'a> {
    profile: &'a str,
    actor: Option<Uuid>,
    role: Option<String>,
    purpose: Purpose<'a>,
}

impl Cascade<'_> {
    async fn visit(
        &mut self,
        tx: &mut Transaction<'_, Postgres>,
        owner: i64,
        row_id: i64,
        groups: &[String],
        owner_changed: &BTreeSet<String>,
    ) -> Result<(), Status> {
        for child in children(tx, owner, groups).await? {
            let source = table_source::load(&mut **tx, child.id).await?;
            let rows: Vec<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT id, version FROM {} WHERE {} = $1 AND NOT deleted AND ({}) ORDER BY id FOR UPDATE",
                source.physical_relation(), quote(&child.owner_link), source.scope_predicate(),
            )))
            .bind(row_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
            if rows.is_empty() {
                continue;
            }
            let actor = self.actor.ok_or_else(|| {
                crate::i18n::status(Code::PermissionDenied, "server-289a253ce037")
            })?;
            let role = match &self.role {
                Some(role) => role.clone(),
                None => sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
                    .bind(actor)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(internal)?,
            };
            let table = Table::for_review(tx, &role, self.profile, &child.table_name).await?;
            if table.id != child.id {
                return Err(super::owner_move::stale());
            }
            let mut columns = conversion::load(&mut **tx, table.id, &table.columns).await?;
            columns
                .retain(|column| column.inherit_owner_rate && groups.contains(&column.rate_group));
            let names = ColumnNames::from_mappings(&table.columns)?;
            let sources = CurrencySources::load(tx, table.id, &table.columns).await?;
            let rates = RateReview {
                inherited: true,
                ..Default::default()
            };
            let mut dependencies = None;
            for (id, version) in rows {
                let context = SaveContext {
                    profile_name: self.profile,
                    table_definition_id: table.id,
                    source: &table.source,
                    names: &names,
                    record_id: id,
                    actor: Some(actor),
                };
                let saved =
                    conversion::read_saved(tx, &columns, &sources, &table.source, id).await?;
                let mut plan = conversion::plan_settlement(
                    tx,
                    &columns,
                    &sources,
                    &context,
                    Some(&saved),
                    Some(&rates),
                )
                .await
                .map_err(|status| {
                    if matches!(&self.purpose, Purpose::ValidateRestore)
                        && matches!(status.code(), Code::InvalidArgument | Code::FailedPrecondition)
                    {
                        restore_children()
                    } else {
                        status
                    }
                })?;
                if plan.is_empty() {
                    continue;
                }
                let Purpose::Settle(effects) = &mut self.purpose else {
                    return Err(restore_children());
                };
                let changed = plan.changed_columns().clone();
                rbac::authorize_catalogue_on(tx, &role, table.id, action::UPDATE).await?;
                if effects.is_none()
                    && columns.iter().zip(&saved).any(|(column, value)| {
                        value.link.is_some() && changed.contains(&column.link)
                    })
                {
                    return Err(crate::i18n::status(
                        Code::FailedPrecondition,
                        "server-link-review-required",
                    ));
                }
                row_locks::guard_row_mutation(
                    tx,
                    table.source.schema_id,
                    table.id,
                    id,
                    &changed.iter().cloned().collect::<Vec<_>>(),
                    RowMutationKind::Update,
                )
                .await?;
                row_locks::guard_owner_chain(tx, table.id, BTreeSet::from([id])).await?;
                if dependencies.is_none() {
                    dependencies =
                        Some(dependent_inputs(tx, &table, &child.owner_link, owner_changed).await?);
                }
                if dependencies
                    .as_ref()
                    .is_some_and(|inputs| !inputs.is_disjoint(&changed))
                {
                    return Err(dependent(&table.name));
                }

                let before = if effects.is_some() {
                    Some(table.read(tx, id).await?)
                } else {
                    None
                };
                // The root snapshot includes this child. It can reuse a previous
                // identical version, but a separate COPIED reference can still
                // require the exact live generation. Advance the edit clock once.
                if row_versioning::needs_snapshot_before_change(
                    tx,
                    table.id,
                    id,
                    version,
                    None,
                    false,
                    changed.clone(),
                )
                .await?
                {
                    let target = owned_history::dynamic_table(&table.source, table.id)?;
                    let saved = row_versioning::save_before_edit(
                        tx,
                        &target,
                        &table.source,
                        id,
                        actor,
                        None,
                    )
                    .await?;
                    plan.after_snapshot(saved.row_revision);
                }
                conversion::apply_settlement(tx, plan, &context).await?;
                if let (Some(effects), Some(before)) = (effects, before) {
                    let after = table.read(tx, id).await?;
                    serde_json::to_writer(&mut effects.conversion_proof, &(owner, row_id, version))
                        .map_err(internal)?;
                    effects
                        .capture_conversions(tx, &table, id, &before, &after)
                        .await?;
                }
                enqueue_search_index_job(
                    tx,
                    self.profile,
                    &table.name,
                    id,
                    SearchIndexOperation::Upsert,
                )
                .await
                .map_err(internal)?;
                let groups = columns
                    .iter()
                    .filter(|column| changed.contains(&column.link))
                    .map(|column| column.rate_group.clone())
                    .collect::<Vec<_>>();
                if !groups.is_empty() {
                    Box::pin(self.visit(tx, table.id, id, &groups, &changed)).await?;
                }
            }
        }
        Ok(())
    }
}

fn dependent(table: &str) -> Status {
    crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-conversion-dependent",
        &[("v0", table.to_owned())],
    )
}

fn calculation_inputs(model: &DerivedModel, postings: &[LedgerPosting]) -> BTreeSet<String> {
    let mut inputs = model.aggregate_and_effect_inputs.clone();
    for posting in postings {
        inputs.extend(posting.row_columns().map(str::to_owned));
    }
    for column in &model.columns {
        if !model.projection_outputs().contains(&column.output) {
            inputs.insert(column.output.clone());
        }
    }
    inputs
}

/// Scripts and postings ran before settlement, including the decision to
/// leave a result empty. Replaying a script here could repeat ledger effects.
pub(super) fn guard_calculations(
    model: &DerivedModel,
    postings: &[LedgerPosting],
    names: &ColumnNames,
    changed: &BTreeSet<String>,
) -> Result<(), Status> {
    if changed.is_empty() {
        return Ok(());
    }
    let required = crate::table_script::derived::effective_requirements(
        &model.columns,
        calculation_inputs(model, postings),
    );
    for name in changed {
        if required.contains_key(&Input::SameRow(name.clone())) {
            return Err(crate::i18n::status_args(
                Code::FailedPrecondition,
                "server-conversion-calculation",
                &[("v0", names.alias(name)?.to_owned())],
            ));
        }
    }
    Ok(())
}

async fn aggregate_inputs(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    owner: Option<i64>,
) -> Result<BTreeSet<String>, Status> {
    let mut inputs = BTreeSet::new();
    let aggregates: Vec<sqlx::types::Json<ScriptDependencyContext>> = sqlx::query_scalar(
        "SELECT dependency.context_info FROM script_dependencies dependency
         JOIN table_scripts script ON script.id = dependency.script_id
         WHERE dependency.target_table_id = $1 AND dependency.dependency_type = $2
           AND ($3::BIGINT IS NULL OR script.table_definitions_id = $3)",
    ).bind(table).bind(DependencyKind::RelatedAggregate.as_str()).bind(owner)
        .fetch_all(&mut **tx).await.map_err(internal)?;
    for aggregate in aggregates {
        if let ScriptDependencyContext::RelatedAggregate {
            column: Some(name), ..
        } = aggregate.0
        {
            inputs.insert(name);
        }
    }
    Ok(inputs)
}

/// Restore and duplicate write the owner first. Their final inherited quote
/// can already match, while the aggregate still holds the old line total.
pub(super) async fn guard_owner_aggregates(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    name: &str,
    columns: &[ConversionColumn],
    before: &[SavedConversion],
    after: &[SavedConversion],
) -> Result<(), Status> {
    let changed = changed_columns(columns, before, after);
    if changed.is_empty() {
        return Ok(());
    }
    let Some((owner, _)) = row_locks::owner_link(tx, table).await? else {
        return Ok(());
    };
    let inputs = aggregate_inputs(tx, table, Some(owner)).await?;
    if !inputs.is_empty() {
        let model = DerivedModel::load(tx, table).await?;
        let required = crate::table_script::derived::effective_requirements(&model.columns, inputs);
        if changed.into_iter().any(|key| required.contains_key(&Input::SameRow(key))) {
            return Err(dependent(name));
        }
    }
    Ok(())
}

/// The ordinary writer has finished its scripts and postings. Until those
/// effects can be included in this review, reject an affected dependency
/// instead of saving a result computed from the old quote.
async fn dependent_inputs(
    tx: &mut Transaction<'_, Postgres>,
    table: &Table,
    owner_link: &str,
    owner_changed: &BTreeSet<String>,
) -> Result<BTreeSet<String>, Status> {
    let model = DerivedModel::load(tx, table.id).await?;
    let postings = crate::ledgers::posting::load(&mut **tx, table.id).await?;
    let mut inputs = calculation_inputs(&model, &postings);
    inputs.extend(aggregate_inputs(tx, table.id, None).await?);
    let required = crate::table_script::derived::effective_requirements(&model.columns, inputs);
    let mut same_row = BTreeSet::new();
    for input in required.into_keys() {
        match input {
            Input::SameRow(name) => {
                same_row.insert(name);
            }
            Input::LinkedRow { link_column, column }
                if link_column == owner_link && owner_changed.contains(&column) => {
                return Err(dependent(&table.name));
            }
            Input::LinkedRow { .. } => {}
        }
    }
    Ok(same_row)
}

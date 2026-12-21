//! Propagate an accepted quote along explicit lifecycle ownership edges. The
//! ordinary writer has already locked and preserved the owner's pre-edit tree.
use std::collections::{BTreeMap, BTreeSet};

use common::proto::kompress::{table_definition::LinkMode, tables_data::RateDependencyBlocker};
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::ledger_correction::Table;
use super::ledger_review::Effects;
use super::{owned_history, row_versioning};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use crate::catalog::shared::table_source::{self, quote};
use crate::column_types::conversion::{
    self, ConversionColumn, RateReview, SaveContext, SavedConversion,
};
use crate::column_types::row_currency::CurrencySources;
use crate::error::internal;
use crate::ledgers::posting::LedgerPosting;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::steel::snapshot::{AggregateInput, aggregate_inputs as money_inputs};
use crate::table_script::dependencies::{DependencyKind, RelationshipHop, ScriptDependencyContext};
use crate::table_script::derived::{DerivedModel, Input, effective_requirements};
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
             SELECT 1 FROM table_definition_rates rate
             JOIN table_definition_columns selection ON selection.id = rate.rate_column_id
             JOIN table_definition_columns inherited ON inherited.id = rate.owner_rate_column_id
             WHERE selection.table_definition_id = child.id AND inherited.table_definition_id = parent.id
               AND inherited.physical_name = ANY($2)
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

/// Changing an amount alone never changes an accepted quote.
pub(super) fn changed_rates(
    columns: &[ConversionColumn],
    before: &[SavedConversion],
    after: &[SavedConversion],
) -> Vec<String> {
    columns.iter().zip(before).zip(after)
        .filter(|((_, old), new)| old.accepted != new.accepted || old.currency != new.currency)
        .map(|((column, _), _)| column.accepted.clone())
        .collect::<BTreeSet<_>>().into_iter().collect()
}

pub(super) async fn after_settlement(
    tx: &mut Transaction<'_, Postgres>,
    context: &SaveContext<'_>,
    conversions: &[ConversionColumn],
    before: &[SavedConversion],
    review: Option<&RateReview<'_>>,
    effects: Option<&mut Effects>,
) -> Result<(), Status> {
    if conversions.is_empty() {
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
    // Include changed rate inputs, not just the outputs written at settlement.
    // A linked calculation can read the basis date or the original amount.
    let changed = changed_columns(conversions, before, &after);
    guard_stored_calculations(tx, context, &changed, None).await?;
    let groups = changed_rates(conversions, before, &after);
    // Restore walks the reviewed membership itself. Validate its final tree
    // after all selected edits, moves and removals, never midway through it.
    if groups.is_empty() || review.is_some_and(|rates| rates.restore.is_some()) {
        return Ok(());
    }
    let role = effects.as_deref().map(|effects| effects.role.clone());
    Cascade {
        profile: context.profile_name,
        actor: context.actor,
        role,
        purpose: Purpose::Settle(effects),
    }
    .visit(tx, table_id, context.record_id, &groups)
    .await
}

fn changed_columns(
    conversions: &[ConversionColumn],
    before: &[SavedConversion],
    after: &[SavedConversion],
) -> BTreeSet<String> {
    let mut changed = BTreeSet::new();
    for (index, (column, new)) in conversions.iter().zip(after).enumerate() {
        let old = before.get(index);
        if let Some(member) = &column.member {
            if old.and_then(|row| row.amount) != new.amount || old.is_some_and(|row| row.currency != new.currency) {
                changed.insert(member.amount.clone());
            }
            if old.and_then(|row| row.converted) != new.converted || old.and_then(|row| row.amount).is_some() != new.amount.is_some() {
                changed.insert(member.converted.clone());
            }
            if old.and_then(|row| row.link) != new.link { changed.insert(member.link.clone()); }
        }
        if old.and_then(|row| row.accepted) != new.accepted { changed.insert(column.accepted.clone()); }
        if let Some(old) = old {
            if let Some(date) = &column.date && old.date != new.date { changed.insert(date.clone()); }
            if old.rate_mode != new.rate_mode { changed.insert(column.rate_mode.clone()); }
            if old.rate_date != new.rate_date { changed.insert(column.rate_date.clone()); }
            if old.rate != new.rate || old.rate_version != new.rate_version { changed.insert(column.rate.clone()); }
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
    .visit(tx, table_id, row_id, groups)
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
                .retain(|column| column.owner_rate.as_ref().is_some_and(|owner| groups.contains(owner)));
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
                        value.accepted.is_some() && changed.contains(&column.accepted)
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
                    let model = DerivedModel::load(tx, table.id).await?;
                    let postings = crate::ledgers::posting::load(&mut **tx, table.id).await?;
                    dependencies = Some(calculation_inputs(&model, &postings));
                }
                if let Some(inputs) = &dependencies {
                    for input in &changed {
                        if let Some(output) = inputs.get(input) {
                            return Err(blocker(dependent(&table.name), &table.name, names.alias(input)?,
                                output.as_deref().map(|name| names.alias(name)).transpose()?));
                        }
                    }
                }
                guard_stored_calculations(tx, &context, &changed, None).await?;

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
                    .filter(|column| changed.contains(&column.accepted))
                    .map(|column| column.accepted.clone())
                    .collect::<Vec<_>>();
                if !groups.is_empty() {
                    Box::pin(self.visit(tx, table.id, id, &groups)).await?;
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

fn blocker(status: Status, table: &str, input: &str, calculation: Option<&str>) -> Status {
    common::grpc_error::with_rate_dependency_blocker(status, &RateDependencyBlocker {
        table_name: table.to_owned(),
        input_column: input.to_owned(),
        calculation_column: calculation.unwrap_or_default().to_owned(),
    })
}

fn calculation_inputs(model: &DerivedModel, postings: &[LedgerPosting]) -> BTreeMap<String, Option<String>> {
    let mut inputs = model.aggregate_and_effect_inputs.keys().cloned().collect::<BTreeSet<_>>();
    for posting in postings {
        inputs.extend(posting.row_columns().map(str::to_owned));
    }
    for column in &model.columns {
        if !model.projection_outputs().contains(&column.output) {
            inputs.insert(column.output.clone());
        }
    }
    effective_requirements(&model.columns, inputs).into_iter().filter_map(|(input, outputs)| {
        let Input::SameRow(name) = input else { return None };
        let calculation = outputs.into_iter().find(|output| !model.projection_outputs().contains(output))
            .or_else(|| model.aggregate_and_effect_inputs.get(&name).cloned());
        Some((name, calculation))
    }).collect()
}

/// Scripts and postings ran before settlement, including the decision to
/// leave a result empty. Replaying a script here could repeat ledger effects.
pub(super) fn guard_calculations(
    context: &SaveContext<'_>,
    model: &DerivedModel,
    postings: &[LedgerPosting],
    changed: &BTreeSet<String>,
) -> Result<(), Status> {
    if changed.is_empty() {
        return Ok(());
    }
    let required = calculation_inputs(model, postings);
    for name in changed {
        if let Some(output) = required.get(name) {
            let input = context.names.alias(name)?;
            let status = crate::i18n::status_args(
                Code::FailedPrecondition,
                "server-conversion-calculation",
                &[("v0", input.to_owned())],
            );
            return Err(blocker(status, &context.source.relation, input,
                output.as_deref().map(|name| context.names.alias(name)).transpose()?));
        }
    }
    Ok(())
}

async fn aggregate_inputs(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    owner: i64,
) -> Result<BTreeSet<String>, Status> {
    let mut inputs = BTreeSet::new();
    let aggregates: Vec<sqlx::types::Json<ScriptDependencyContext>> = sqlx::query_scalar(
        "SELECT dependency.context_info FROM script_dependencies dependency
         JOIN table_scripts script ON script.id = dependency.script_id
         WHERE dependency.target_table_id = $1 AND dependency.dependency_type = $2
           AND script.table_definitions_id = $3",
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
    let inputs = aggregate_inputs(tx, table, owner).await?;
    if !inputs.is_empty() {
        let model = DerivedModel::load(tx, table).await?;
        let required = effective_requirements(&model.columns, inputs);
        if let Some(key) = changed.into_iter().find(|key| required.contains_key(&Input::SameRow(key.clone()))) {
            let mappings = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(internal)?;
            let names = ColumnNames::from_mappings(&mappings)?;
            return Err(blocker(dependent(name), name, names.alias(&key)?, None));
        }
    }
    Ok(())
}

#[derive(sqlx::FromRow)]
struct StoredCalculation {
    table_id: i64,
    table_name: String,
    output: String,
    calculation: String,
    input: String,
    path: sqlx::types::Json<Vec<RelationshipHop>>,
    input_table: String,
    projections: sqlx::types::Json<Vec<Lookup>>,
    posts: bool,
}

#[derive(serde::Deserialize)]
struct Lookup {
    table_id: i64,
    output: String,
    link: String,
    target: String,
}

/// Resolve linked targets in one pass. Direct conversions already have their
/// source and result columns available on the writer.
pub(super) async fn line_amounts(
    tx: &mut Transaction<'_, Postgres>,
    context: &SaveContext<'_>,
    columns: &[ConversionColumn],
    model: &DerivedModel,
) -> Result<Vec<AggregateInput>, Status> {
    if !model.projection_outputs().is_empty() {
        return money_inputs(tx, context.profile_name, &context.source.relation, None).await;
    }
    Ok(columns.iter().filter_map(|column| column.member.as_ref()).map(|member| AggregateInput {
        output: member.converted.clone(), physical_name: member.amount.clone(), projected: false,
    }).collect())
}

fn include_amount(inputs: &mut BTreeSet<String>, amount: &AggregateInput) {
    if !amount.projected { inputs.insert(amount.physical_name.clone()); }
    inputs.insert(amount.output.clone());
}

/// A pending amount still contributes to the total's completeness. For a
/// projected target, check the local link, including when its value is absent.
pub(super) fn line_inputs(amounts: &[AggregateInput], row: &PhysicalRow<Cell>) -> BTreeSet<String> {
    let present = |name: &str| row.get(name).is_some_and(|value| !value.is_empty());
    let mut inputs = BTreeSet::new();
    for amount in amounts {
        if present(&amount.physical_name) || (amount.projected && present(&amount.output)) {
            include_amount(&mut inputs, amount);
        }
    }
    inputs
}

/// Readers can only reach the line while it is still live.
pub(super) async fn guard_line_removal(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    source: &table_source::TableSource,
    record_id: i64,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let amounts = money_inputs(tx, profile_name, &source.relation, None).await?;
    if amounts.is_empty() { return Ok(()) }
    let present = amounts.iter().map(|amount| {
        format!("{} IS NOT NULL OR {} IS NOT NULL", quote(&amount.physical_name), quote(&amount.output))
    }).collect::<Vec<_>>().join(", ");
    let populated: Vec<bool> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT ARRAY[{present}] FROM {} WHERE id = $1", source.read_sql(),
    ))).bind(record_id).fetch_one(&mut **tx).await.map_err(internal)?;
    let mut inputs = BTreeSet::new();
    for (amount, present) in amounts.iter().zip(populated) {
        if present { include_amount(&mut inputs, amount); }
    }
    if inputs.is_empty() { return Ok(()) }
    let mappings = load_table_column_mappings(&mut **tx, table_definition_id, &[]).await.map_err(internal)?;
    let names = ColumnNames::from_mappings(&mappings)?;
    let context = SaveContext { profile_name, table_definition_id, source, names: &names, record_id, actor };
    guard_stored_calculations(tx, &context, &inputs, None).await
}

/// TODO #40. Until a review can include a second record's recalculation,
/// stop if a stored aggregate reads this live value. Direct linked script
/// inputs must be COPIED, so only aggregates can read across live rows.
/// A blank total can settle its first waiting line.
pub(super) async fn guard_stored_calculations(
    tx: &mut Transaction<'_, Postgres>,
    context: &SaveContext<'_>,
    changed: &BTreeSet<String>,
    moved_links: Option<&BTreeSet<String>>,
) -> Result<(), Status> {
    if changed.is_empty() { return Ok(()) }
    let readers = sqlx::query_as::<_, StoredCalculation>(
        "WITH RECURSIVE inputs AS (
             SELECT id, physical_name, '[]'::JSONB AS projections FROM table_definition_columns
             WHERE table_definition_id = $1 AND physical_name = ANY($2)
             UNION ALL
             SELECT p.output_column_id, c.physical_name,
                    jsonb_build_array(jsonb_build_object(
                        'table_id', output.table_definition_id, 'output', output.physical_name,
                        'link', edge.physical_name, 'target', source.table_name
                    )) || c.projections
             FROM inputs c
             JOIN table_definition_link_projections p ON p.source_column_id = c.id AND p.mode = $3
             JOIN table_definition_columns output ON output.id = p.output_column_id
             JOIN table_definition_columns edge ON edge.id = p.link_column_id
             JOIN table_definition_links link ON link.column_id = edge.id
             JOIN active_table_definitions source ON source.id = link.linked_table_id
         )
         SELECT owner.id AS table_id, owner.table_name, result.physical_name AS output, result.display_name AS calculation,
                inputs.physical_name AS input, d.context_info -> 'path' AS path,
                target.table_name AS input_table, inputs.projections,
                EXISTS (SELECT 1 FROM script_dependencies effect WHERE effect.script_id = script.id AND effect.dependency_type = $5) AS posts
         FROM inputs
         JOIN table_definition_columns field ON field.id = inputs.id
         JOIN active_table_definitions target ON target.id = field.table_definition_id
         JOIN script_dependencies d ON d.target_table_id = target.id AND d.context_info ->> 'column' = field.physical_name
         JOIN table_scripts script ON script.id = d.script_id
         JOIN active_table_definitions owner ON owner.id = script.table_definitions_id AND owner.schema_id = $6
         JOIN table_definition_columns result ON result.table_definition_id = owner.id AND result.physical_name = script.target_column
         WHERE d.dependency_type = $4
         ORDER BY script.id, d.id",
    ).bind(context.table_definition_id).bind(changed.iter().cloned().collect::<Vec<_>>())
        .bind(LinkMode::Lookup as i16).bind(DependencyKind::RelatedAggregate.as_str())
        .bind(DependencyKind::LedgerEffect.as_str())
        .bind(context.source.schema_id).fetch_all(&mut **tx).await.map_err(internal)?;
    for reader in readers {
        // A move changes membership only along the link on this line.
        // Incoming lookups still point to the same amount.
        if let Some(links) = moved_links && !links.contains(&reader.input) {
            let Some(hop) = reader.path.last() else { continue };
            if !reader.projections.is_empty() || hop.fk_source_table == hop.from_table || !links.contains(&hop.fk_column) {
                continue;
            }
        }
        if !reader.reads_record(tx, context).await? { continue; }
        let input = context.names.alias(&reader.input)?;
        if let Some(actor) = context.actor {
            let role = sqlx::query_scalar::<_, String>("SELECT role FROM users WHERE id = $1")
                .bind(actor).fetch_one(&mut **tx).await.map_err(internal)?;
            if rbac::authorize_catalogue_read_on(tx, &role, reader.table_id).await.is_ok() {
                let modules = crate::capabilities::for_profile_on(tx, context.profile_name).await?;
                let mappings = load_table_column_mappings(&mut **tx, reader.table_id, &[]).await.map_err(internal)?;
                if modules.column_visibility(&reader.table_name, &mappings)?.is_visible(&reader.calculation) {
                    return Err(blocker(dependent(&reader.table_name), &reader.table_name, input, Some(&reader.calculation)));
                }
            }
        }
        // The user may change the source but have no access to the reader.
        return Err(blocker(dependent(&context.source.relation), &context.source.relation, input, None));
    }
    Ok(())
}

impl StoredCalculation {
    async fn reads_record(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &SaveContext<'_>,
    ) -> Result<bool, Status> {
        use crate::steel::snapshot::{relationship_from_sql, relationship_sources};
        let hop = |from: &str, to: &str, link: &str| RelationshipHop {
            from_table: from.to_owned(), fk_source_table: from.to_owned(),
            to_table: to.to_owned(), fk_column: link.to_owned(),
        };
        let mut path = self.path.0.clone();
        // A stored calculation can read a chain of virtual LOOKUP fields.
        // Each hop may have its own frozen snapshot on a locked row.
        let mut live = String::new();
        let mut from_table = &self.input_table;
        for (index, projection) in self.projections.iter().enumerate() {
            let row = path.len();
            let table = projection.table_id;
            let parameter = 5 + index;
            live.push_str(&format!(
                " AND NOT EXISTS (SELECT 1 FROM table_row_lookup_suspensions held
                                  WHERE held.table_definition_id = {table} AND held.row_id = t{row}.id
                                    AND held.lookup_values ? ${parameter}::TEXT)",
            ));
            path.push(hop(from_table, &projection.target, &projection.link));
            from_table = &projection.target;
        }
        if path.is_empty() { return Ok(false); } // Same-row dependencies were checked above.
        let sources = relationship_sources(tx, context.profile_name, &self.table_name, &path).await?;
        let from = relationship_from_sql(context.profile_name, &self.table_name, &context.source.relation, &path, &sources)?;
        let last = path.len();
        let output = quote(&self.output);
        let mut query = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (
                 SELECT 1 {from}
                 WHERE NOT t0.deleted AND t{last}.id = $1 AND (t0.{output} IS NOT NULL OR $2)
                   AND NOT EXISTS (SELECT 1 FROM table_row_script_overrides manual
                                   WHERE manual.table_definition_id = $3 AND manual.row_id = t0.id AND manual.target_column = $4)
                   {live}
             )",
        ))).bind(context.record_id).bind(self.posts).bind(self.table_id).bind(&self.output);
        for projection in self.projections.iter() {
            query = query.bind(&projection.output);
        }
        query.fetch_one(&mut **tx).await.map_err(internal)
    }
}

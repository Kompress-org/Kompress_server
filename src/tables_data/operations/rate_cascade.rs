//! Propagate an accepted quote along explicit lifecycle ownership edges. The
//! ordinary writer has already locked and preserved the owner's pre-edit tree.
use std::collections::BTreeSet;

use common::proto::kompress::tables_data::AffectedRecord;
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::ledger_correction::Table;
use super::ledger_review::Effects;
use super::write_pipeline::{self, Proposal};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::row_data::ColumnNames;
use crate::catalog::shared::table_source::{self, quote};
use crate::column_types::conversion::{self, ConversionColumn, RateReview, SaveContext, SavedConversion};
use crate::column_types::row_currency::CurrencySources;
use crate::error::internal;
use crate::table_definition::models::companion_role;

#[derive(Default)]
pub(super) struct CascadeChanges {
    pub records: Vec<AffectedRecord>,
    pub changed: BTreeSet<(i64, i64)>,
    pub proposals: Vec<Proposal>,
    pub has_children: bool,
}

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
) -> Result<CascadeChanges, Status> {
    let mut changes = CascadeChanges::default();
    if conversions.is_empty() {
        return Ok(changes);
    }
    let table_id = context.table_definition_id;
    let mappings = load_table_column_mappings(&mut **tx, table_id, &[])
        .await
        .map_err(internal)?;
    let sources = CurrencySources::load(tx, table_id, &mappings).await?;
    let after =
        conversion::read_saved(tx, conversions, &sources, context.source, context.record_id)
            .await?;
    let groups = changed_rates(conversions, before, &after);
    // Restore walks the reviewed membership itself. Validate its final tree
    // after all selected edits, moves and removals, never midway through it.
    if groups.is_empty() || review.is_some_and(|rates| rates.restore.is_some()) {
        return Ok(changes);
    }
    let role = effects.as_deref().map(|effects| effects.role.clone());
    Cascade {
        profile: context.profile_name,
        actor: context.actor,
        role,
        purpose: Purpose::Settle(effects),
    }
    .visit(tx, table_id, context.record_id, &groups, &mut changes)
    .await?;
    Ok(changes)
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
    .visit(tx, table_id, row_id, groups, &mut CascadeChanges::default())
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
        changes: &mut CascadeChanges,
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
                return Err(super::record_change::stale());
            }
            let mut columns = conversion::load(&mut **tx, table.id, &table.columns).await?;
            columns
                .retain(|column| column.owner_rate.as_ref().is_some_and(|owner| groups.contains(owner)));
            let names = ColumnNames::from_mappings(&table.columns)?;
            let sources = CurrencySources::load(tx, table.id, &table.columns).await?;
            let local = columns.iter().map(|column| column.accepted.clone()).collect::<BTreeSet<_>>()
                .into_iter().collect::<Vec<_>>();
            for (id, version) in rows {
                let saved = conversion::read_saved(tx, &columns, &sources, &table.source, id).await?;
                if columns.iter().zip(&saved).all(|(column, value)| {
                    value.currency.as_deref() == Some(column.target.iso_alpha_code) && value.accepted.is_none()
                }) {
                    continue;
                }
                let before = table.read(tx, id).await?;
                if matches!(self.purpose, Purpose::ValidateRestore) {
                    let context = SaveContext {
                        profile_name: self.profile, table_definition_id: table.id, source: &table.source,
                        names: &names, record_id: id, actor: Some(actor),
                    };
                    for (column, selection) in columns.iter().zip(&saved) {
                        let (accepted, _) = crate::column_types::inherited_rate::resolve(
                            tx, &context, &before.values, column, selection,
                        ).await.map_err(|error| {
                            if error.code() == Code::InvalidArgument { restore_children() } else { error }
                        })?;
                        if accepted.map(|quote| quote.id) != selection.accepted {
                            return Err(restore_children());
                        }
                    }
                    continue;
                }

                rbac::authorize_catalogue_on(tx, &role, table.id, action::UPDATE).await?;
                if matches!(self.purpose, Purpose::Settle(None)) && saved.iter().any(|row| row.accepted.is_some()) {
                    return Err(crate::i18n::status(Code::FailedPrecondition, "server-link-review-required"));
                }
                changes.has_children = true;
                changes.changed.insert((table.id, id));
                if has_inheriting_children(tx, table.id, id, &local).await? {
                    Box::pin(write_pipeline::recalculate(
                        tx, self.profile, table.id, id, Some(actor), None,
                    )).await?;
                    let next = conversion::read_saved(tx, &columns, &sources, &table.source, id).await?;
                    let groups = changed_rates(&columns, &saved, &next);
                    if !groups.is_empty() {
                        Box::pin(self.visit(tx, table.id, id, &groups, changes)).await?;
                    }
                }
                let Purpose::Settle(effects) = &mut self.purpose else { return Err(restore_children()) };
                let (record, proposal) = Box::pin(write_pipeline::recalculate(
                    tx, self.profile, table.id, id, Some(actor), None,
                )).await?;
                changes.proposals.extend(proposal);
                let after = table.read(tx, id).await?;
                if let Some(effects) = effects {
                    serde_json::to_writer(&mut effects.conversion_proof, &(owner, row_id, version))
                        .map_err(internal)?;
                    effects.capture_conversions(tx, &table, id, &before, &after).await?;
                }
                if let Some(mut record) = record {
                    record.changes = table.changes(id, &before, &after, false).changes;
                    // Newly allocated proof IDs differ between preview and apply.
                    record.changes.retain(|change| !table.columns.iter().any(|column| {
                        column.display_name == change.column && (column.field_type.is_exchange_rate()
                            || column.generated_role.as_deref() == Some(companion_role::CONVERSION))
                    }));
                    changes.records.push(record);
                }
            }
        }
        Ok(())
    }
}

//! Rates inherited along explicit lifecycle ownership edges. The dependents
//! queue recalculates the owned rows, exactly as for any other owner field.
//! Only permission, history and restored trees need special care here.
use std::collections::BTreeSet;

use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use super::ledger_correction::Table;
use super::ledger_review::Effects;
use crate::auth::rbac::{self, action};
use crate::catalog::shared::row_data::ColumnNames;
use crate::catalog::shared::table_source::{self, quote};
use crate::column_types::conversion::{self, ConversionColumn, SaveContext, SavedConversion};
use crate::column_types::row_currency::CurrencySources;
use crate::error::internal;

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

/// A new rate changes money on the owned row, so the person needs to be
/// allowed to edit it. An accepted rate is only replaced after a review.
pub(super) async fn authorize(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    actor: Option<Uuid>,
    review: Option<&Effects>,
    replaces: bool,
) -> Result<(), Status> {
    let role = match review {
        Some(review) => review.role.clone(),
        None => {
            let actor = actor.ok_or_else(|| crate::i18n::status(Code::PermissionDenied, "server-289a253ce037"))?;
            sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
                .bind(actor).fetch_one(&mut **tx).await.map_err(internal)?
        }
    };
    rbac::authorize_catalogue_on(tx, &role, table, action::UPDATE).await?;
    if replaces && review.is_none() {
        let mut status = crate::i18n::status(Code::FailedPrecondition, "server-link-review-required");
        status.metadata_mut().insert(
            common::grpc_error::ERROR_REASON_METADATA_KEY,
            tonic::metadata::MetadataValue::from_static(common::grpc_error::RATE_REVIEW_REQUIRED_REASON),
        );
        return Err(status);
    }
    Ok(())
}

fn restore_children() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-conversion-restore-children")
}

/// A restore replays saved rates. The owned rows it leaves out must already
/// agree with the restored owner, or the tree would mix two rates.
pub(super) async fn validate_restored_children(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    owner: i64,
    row_id: i64,
    actor: Uuid,
    role: &str,
    groups: &[String],
) -> Result<(), Status> {
    for child in children(tx, owner, groups).await? {
        let source = table_source::load(&mut **tx, child.id).await?;
        let rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE {} = $1 AND NOT deleted AND ({}) ORDER BY id FOR UPDATE",
            source.physical_relation(), quote(&child.owner_link), source.scope_predicate(),
        )))
        .bind(row_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        if rows.is_empty() {
            continue;
        }
        let table = Table::for_review(tx, role, profile, &child.table_name).await?;
        if table.id != child.id {
            return Err(super::record_change::stale());
        }
        let mut columns = conversion::load(&mut **tx, table.id, &table.columns).await?;
        columns
            .retain(|column| column.owner_rate.as_ref().is_some_and(|owner| groups.contains(owner)));
        let names = ColumnNames::from_mappings(&table.columns)?;
        let sources = CurrencySources::load(tx, table.id, &table.columns).await?;
        for id in rows {
            let saved = conversion::read_saved(tx, &columns, &sources, &table.source, id).await?;
            if columns.iter().zip(&saved).all(|(column, value)| {
                value.currency.as_deref() == Some(column.target.iso_alpha_code) && value.accepted.is_none()
            }) {
                continue;
            }
            let before = table.read(tx, id).await?;
            let context = SaveContext {
                profile_name: profile, table_definition_id: table.id, source: &table.source,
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
        }
    }
    Ok(())
}

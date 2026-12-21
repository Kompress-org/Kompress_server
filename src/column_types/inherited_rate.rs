//! An owned row can use a named quote of its live lifecycle owner. Other
//! links, including links with matching column names, never select a rate.

use sqlx::{Postgres, Transaction};
use common::proto::kompress::tables_data::FieldState;
use crate::catalog::shared::{cell::Cell, row_data::PhysicalRow};
use tonic::{Code, Status};

use super::conversion::{self, ConversionColumn, SaveContext, SavedConversion};
use super::row_currency::CurrencySources;
use crate::auth::rbac;
use crate::catalog::shared::{
    column_mapping::load_table_column_mappings,
    table_source,
};
use crate::modules::exchange_rates::application::{AcceptedQuote, accepted_quote};
use crate::table_definition::lifecycle_policy::invalid_owner;
use crate::tables_data::row_locks::owner_link;

pub(crate) fn invalid(group: &str) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        "server-conversion-inherited",
        &[("v0", group.to_owned())],
    )
}

/// A new owned table and a blueprint both declare the owner before the
/// lifecycle policy is saved. An addition uses the existing policy.
pub(super) async fn owner_rate(
    tx: &mut Transaction<'_, Postgres>,
    child: i64,
    declared_link: Option<&str>,
    alias: &str,
    source: Option<&str>,
    target: &str,
) -> Result<i64, Status> {
    let parent = match declared_link {
        Some(link) => super::row_currency::linked_table_of(&mut **tx, child, link).await?,
        None => owner_link(tx, child).await?.ok_or_else(invalid_owner)?.0,
    };
    sqlx::query_scalar(
        "SELECT rate.rate_column_id
         FROM table_definition_rates rate
         JOIN table_definition_columns selection ON selection.id = rate.rate_column_id
         WHERE selection.table_definition_id = $1 AND selection.canonical_display_name = $2
           AND (rate.source_currency IS NULL OR $3::TEXT IS NULL OR rate.source_currency = $3)
           AND rate.target_currency = $4
         FOR SHARE OF rate, selection",
    ).bind(parent).bind(common::alias::canonical_alias(alias)).bind(source).bind(target)
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| invalid(alias))
}

/// Changing an owner cannot silently rebind an accepted rate to another field.
pub(crate) async fn validate(
    tx: &mut Transaction<'_, Postgres>,
    child_id: i64,
) -> Result<(), Status> {
    let parent = owner_link(tx, child_id).await?.map(|(table, _)| table);
    let invalid_selection = sqlx::query_scalar::<_, String>(
        "SELECT child.display_name
         FROM table_definition_rates rate
         JOIN table_definition_columns child ON child.id = rate.rate_column_id
         LEFT JOIN table_definition_columns parent ON parent.id = rate.owner_rate_column_id
         LEFT JOIN table_definition_rates original ON original.rate_column_id = parent.id
         WHERE child.table_definition_id = $1 AND rate.date_column_id IS NULL
           AND (parent.table_definition_id IS DISTINCT FROM $2 OR original.rate_column_id IS NULL
                OR original.target_currency <> rate.target_currency
                OR original.source_currency <> rate.source_currency)
         LIMIT 1",
    ).bind(child_id).bind(parent).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some(alias) = invalid_selection {
        return Err(invalid(&alias));
    }
    Ok(())
}

/// A move must see the proposed owner before the child row is stored.
pub(crate) async fn resolve(
    tx: &mut Transaction<'_, Postgres>,
    context: &SaveContext<'_>,
    row: &PhysicalRow<Cell>,
    column: &ConversionColumn,
    value: &SavedConversion,
) -> Result<(Option<AcceptedQuote>, Option<FieldState>), Status> {
    let owner_rate = column.owner_rate.as_ref().ok_or_else(invalid_owner)?;
    // A row-currency line can already be in the accounting currency even
    // when the rest of the invoice needs the owner's foreign quote.
    if value.currency.as_deref() == Some(column.target.iso_alpha_code) {
        return Ok((None, None));
    }
    let (parent, link) = owner_link(tx, context.table_definition_id)
        .await?
        .ok_or_else(invalid_owner)?;
    let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(context.actor.ok_or_else(invalid_owner)?)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    rbac::authorize_catalogue_read_on(tx, &role, parent).await?;
    let source = table_source::load(&mut **tx, parent).await?;
    let parent_id = row.get(&link).and_then(Cell::link_id).ok_or_else(invalid_owner)?;
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 AND NOT deleted AND ({}) FOR SHARE",
        source.physical_relation(), source.scope_predicate(),
    )))
    .bind(parent_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(invalid_owner)?;
    let mappings = load_table_column_mappings(&mut **tx, parent, &[])
        .await
        .map_err(crate::error::internal)?;
    let sources = CurrencySources::load(tx, parent, &mappings).await?;
    let parent_columns = conversion::load(&mut **tx, parent, &mappings).await?;
    let parent_values =
        conversion::read_saved(tx, &parent_columns, &sources, &source, parent_id).await?;
    let (parent_rate, saved) = parent_columns.iter().zip(&parent_values)
        .find(|(candidate, _)| &candidate.accepted == owner_rate)
        .ok_or_else(|| invalid(&column.rate_column))?;
    if parent_rate.target != column.target || saved.currency != value.currency {
        return Err(invalid(&column.rate_column));
    }
    if let Some(id) = saved.accepted {
        let quote = accepted_quote(tx, context.profile_name, id).await?;
        quote.require_pair(value.currency.as_deref().ok_or_else(|| invalid(&column.rate_column))?,
            column.target.iso_alpha_code)?;
        Ok((Some(quote), None))
    } else {
        let mut states = crate::table_script::waiting::load(tx, parent, parent_id).await?;
        Ok((None, states.remove(owner_rate)))
    }
}

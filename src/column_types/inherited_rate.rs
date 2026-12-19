//! An owned row can use a named quote of its live lifecycle owner. Other
//! links, including links with matching column names, never select a rate.

use sqlx::{Postgres, Transaction};
use std::collections::HashMap;
use tonic::{Code, Status};

use super::conversion::{self, ConversionColumn, SaveContext, SavedConversion};
use super::row_currency::CurrencySources;
use crate::auth::rbac;
use crate::catalog::shared::{
    column_mapping::load_table_column_mappings,
    table_source::{self, quote},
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

/// Called after resolving the lifecycle link, including on an owner change.
pub(crate) async fn validate(
    tx: &mut Transaction<'_, Postgres>,
    child_id: i64,
) -> Result<(), Status> {
    let inherited = sqlx::query_as::<_, (i64, String, Option<String>, String)>(
        "SELECT rate.rate_column_id, COALESCE(parent.display_name, rate.owner_rate_name),
                rate.source_currency, rate.target_currency
         FROM table_definition_rates rate
         JOIN table_definition_columns child ON child.id = rate.rate_column_id
         LEFT JOIN table_definition_columns parent ON parent.id = rate.owner_rate_column_id
         WHERE child.table_definition_id = $1 AND rate.date_column_id IS NULL",
    ).bind(child_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if inherited.is_empty() { return Ok(()) }
    let (parent, _) = owner_link(tx, child_id).await?.ok_or_else(invalid_owner)?;
    let rates = sqlx::query_as::<_, (i64, String, Option<String>, String)>(
        "SELECT rate.rate_column_id, selection.display_name, rate.source_currency, rate.target_currency
         FROM table_definition_rates rate
         JOIN table_definition_columns selection ON selection.id = rate.rate_column_id
         WHERE selection.table_definition_id = $1 FOR SHARE OF rate, selection",
    ).bind(parent).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for (child, owner_rate, source, target) in inherited {
        let (id, _, _, _) = rates.iter().find(|(_, alias, currency, to)| {
            common::alias::canonical_alias(alias) == common::alias::canonical_alias(&owner_rate)
                && *to == target && currency.as_ref().zip(source.as_ref()).is_none_or(|(a, b)| a == b)
        }).ok_or_else(|| invalid(&owner_rate))?;
        sqlx::query(
            "UPDATE table_definition_rates SET owner_rate_column_id = $2, owner_rate_name = NULL
             WHERE rate_column_id = $1 AND owner_rate_column_id IS DISTINCT FROM $2",
        ).bind(child).bind(id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(super) type OwnerQuotes = HashMap<String, Option<AcceptedQuote>>;

/// An inherited selection follows the locked owner's acceptance directly.
/// Never run a fresh provider lookup on the child.
pub(super) async fn resolve(
    tx: &mut Transaction<'_, Postgres>,
    context: &SaveContext<'_>,
    columns: &[ConversionColumn],
    values: &[SavedConversion],
) -> Result<OwnerQuotes, Status> {
    let mut quotes = HashMap::new();
    if !columns.iter().any(|column| column.inherit_owner_rate) {
        return Ok(quotes);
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
    let parent_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = (
            SELECT {} FROM {} WHERE id = $1 AND ({})
         ) AND NOT deleted AND ({}) FOR SHARE",
        source.physical_relation(),
        quote(&link),
        context.source.physical_relation(),
        context.source.scope_predicate(),
        source.scope_predicate(),
    )))
    .bind(context.record_id)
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
    for (column, value) in columns.iter().zip(values) {
        let Some(owner_rate) = &column.owner_rate else { continue };
        if quotes.contains_key(&column.accepted) { continue; }
        let (parent, saved) = parent_columns.iter().zip(&parent_values)
            .find(|(candidate, _)| &candidate.accepted == owner_rate)
            .ok_or_else(|| invalid(&column.rate_column))?;
        if parent.target != column.target || saved.currency != value.currency {
            return Err(invalid(&column.rate_column));
        }
        let quote = match saved.accepted {
            Some(id) => {
                let quote = accepted_quote(tx, context.profile_name, id).await?;
                quote.require_pair(value.currency.as_deref().ok_or_else(|| invalid(&column.rate_column))?,
                    column.target.iso_alpha_code)?;
                Some(quote)
            }
            None => None,
        };
        quotes.insert(column.accepted.clone(), quote);
    }
    Ok(quotes)
}

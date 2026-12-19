//! An owned row can use a named quote of its live lifecycle owner. Other
//! links, including links with matching column names, never select a rate.

use jiff::civil::Date;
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
use crate::currency_conversion::ConversionDetails;
use crate::modules::exchange_rates::application::stored_rate;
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
    let groups = sqlx::query_as::<_, (String, Option<String>, String)>(
        "SELECT DISTINCT rate.rate_group, amount.currency, converted.currency
         FROM table_definition_conversions rate
         JOIN table_definition_columns amount ON amount.id = rate.amount_column_id
         JOIN table_definition_columns converted ON converted.id = rate.converted_column_id
         WHERE amount.table_definition_id = $1 AND rate.inherit_owner_rate",
    )
    .bind(child_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if groups.is_empty() {
        return Ok(());
    }
    let (parent, _) = owner_link(tx, child_id).await?.ok_or_else(invalid_owner)?;
    let mappings = load_table_column_mappings(&mut **tx, parent, &[])
        .await
        .map_err(crate::error::internal)?;
    let conversions = conversion::load(&mut **tx, parent, &mappings).await?;
    for (group, currency, target) in groups {
        if !conversions.iter().any(|column| {
            column.rate_group == group
                && column.target.iso_alpha_code == target
                && currency
                    .as_ref()
                    .zip(column.fixed_currency.as_ref())
                    .is_none_or(|(child, parent)| child == parent)
        }) {
            return Err(invalid(&group));
        }
    }
    Ok(())
}

pub(super) async fn guard_removal(
    tx: &mut Transaction<'_, Postgres>,
    remove_ids: &[i64],
) -> Result<(), Status> {
    let group: Option<String> = sqlx::query_scalar(
        "SELECT parent.rate_group FROM table_definition_conversions parent
         JOIN table_definition_columns anchor ON anchor.id = parent.selector_amount_id
         JOIN table_definition_links link ON link.linked_table_id = anchor.table_definition_id
         JOIN active_table_definitions child ON child.id = link.source_table_id
         JOIN table_definition_columns owner ON owner.id = link.column_id
           AND owner.physical_name = child.lifecycle_policy->>'owner_link_column'
         JOIN table_definition_columns amount ON amount.table_definition_id = child.id
         JOIN table_definition_conversions rate ON rate.amount_column_id = amount.id
           AND rate.inherit_owner_rate AND rate.rate_group = parent.rate_group
         WHERE parent.selector_amount_id = ANY($1) LIMIT 1",
    )
    .bind(remove_ids)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if let Some(group) = group {
        return Err(invalid(&group));
    }
    Ok(())
}

pub(super) type OwnerQuotes = HashMap<String, Option<(Date, ConversionDetails)>>;

/// Read each group from one locked owner. A missing proof means the owner
/// has no accepted quote. Resolving the provider here would split the group.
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
        let group = &column.rate_group;
        if !column.inherit_owner_rate || value.amount.is_none() || quotes.contains_key(group) {
            continue;
        }
        let currency = value.currency.as_deref().ok_or_else(|| invalid(group))?;
        let mut members = parent_columns
            .iter()
            .zip(&parent_values)
            .filter(|(candidate, _)| &candidate.rate_group == group)
            .peekable();
        let (first, saved) = members.peek().ok_or_else(|| invalid(group))?;
        if first.target != column.target || saved.currency.as_deref() != Some(currency) {
            return Err(invalid(group));
        }
        let quote = match members.find_map(|(_, saved)| saved.link) {
            Some(proof) => Some(
                stored_rate(
                    tx,
                    context.profile_name,
                    proof,
                    currency,
                    column.target.iso_alpha_code,
                )
                .await?,
            ),
            None => None,
        };
        quotes.insert(group.clone(), quote);
    }
    Ok(quotes)
}

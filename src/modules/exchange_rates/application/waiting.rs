use common::proto::kompress::exchange_rates::{
    ListWaitingConversionsResponse, WaitingConversion, WaitingConversionsRequest, WaitingReason,
};
use common::proto::kompress::table_definition::ColumnDefinition;
use sqlx::{PgConnection, PgPool};
use tonic::{Request, Status};

use crate::auth::rbac;
use crate::catalog::shared::{
    column_mapping::load_table_column_mappings, row_data::ColumnNames, table_source,
};
use crate::column_types::conversion;

const WAITING_CONVERSIONS_LIMIT: usize = 200;

struct Table {
    name: String,
    source: table_source::TableSource,
    names: ColumnNames,
    conversions: Vec<conversion::ConversionColumn>,
    currency_sources: crate::column_types::row_currency::CurrencySources,
}

async fn tables(
    pool: &PgPool,
    request: &Request<WaitingConversionsRequest>,
) -> Result<Vec<Table>, Status> {
    let profile = &request.get_ref().profile_name;
    rbac::authorize_exchange_rates(pool, request, profile).await?;
    crate::capabilities::runtime::selection::require_enabled(pool, profile, "exchange_rates")
        .await?;
    let role = rbac::role_of(pool, request).await?;
    let definitions = sqlx::query!(
        r#"SELECT definition.id, definition.table_name, definition.columns
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE definition.deleted = FALSE AND profile.name = $1
           AND EXISTS (SELECT 1 FROM table_definition_conversions conversion
                       JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
                       WHERE amount.table_definition_id = definition.id)
         ORDER BY definition.id"#,
        profile,
    ).fetch_all(pool).await.map_err(crate::error::internal)?;
    let mut tables = Vec::new();
    'tables: for definition in definitions {
        let name: String = definition.table_name;
        for action in [rbac::action::READ, rbac::action::UPDATE] {
            match rbac::authorize_table_for_role(pool, &role, profile, &name, action).await {
                Ok(()) => (),
                Err(error) if error.code() == tonic::Code::PermissionDenied => continue 'tables,
                Err(error) => return Err(error),
            }
        }
        let id = definition.id;
        let columns: Vec<ColumnDefinition> = serde_json::from_value(definition.columns)
        .map_err(crate::error::internal)?;
        let mappings = load_table_column_mappings(pool, id, &columns)
            .await
            .map_err(crate::error::internal)?;
        let currency_sources = {
            let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
            crate::column_types::row_currency::CurrencySources::load(&mut connection, id, &mappings).await?
        };
        tables.push(Table {
            name,
            source: table_source::load(pool, id).await?,
            names: ColumnNames::from_mappings(&mappings)?,
            conversions: conversion::load(pool, id, &mappings).await?,
            currency_sources,
        });
    }
    Ok(tables)
}

/// Resolve the same selection as a save without accepting a quote or writing evidence.
async fn reason(
    conn: &mut PgConnection,
    profile: &str,
    row: &conversion::WaitingRow,
) -> Result<WaitingReason, Status> {
    use super::{CurrencyCode, ExchangeRateError};
    let conversion::WaitingSelection::Local(selection) = &row.selection else {
        return Ok(WaitingReason::Owner);
    };
    let selection = super::resolve_exchange_rate_selection(selection.clone(), row.date)
        .map_err(super::service::error)?;
    let custom = selection.custom_rate_record_id.is_some();
    let result = super::convert_with_selection_on_connection(
        conn, profile, row.amount, CurrencyCode::from_iso(row.target_currency), selection,
    ).await;
    match result {
        Ok(_) => Ok(WaitingReason::Ready),
        Err(ExchangeRateError::CoverageIncomplete { required_through, .. }) => {
            let published = super::super::ecb::latest_verifiable_date().map_err(super::service::error)?;
            Ok(if required_through > published { WaitingReason::Publication } else { WaitingReason::Coverage })
        }
        Err(ExchangeRateError::UnsupportedCurrencyForDate { .. }) => Ok(WaitingReason::Unsupported),
        Err(ExchangeRateError::CustomRateNotEntered { .. } | ExchangeRateError::CustomRateTableMissing { .. }
            | ExchangeRateError::InvalidCustomRate { .. }) => Ok(WaitingReason::MissingCustomRate),
        Err(ExchangeRateError::Internal(status)) if custom && status.code() == tonic::Code::InvalidArgument => {
            Ok(WaitingReason::MissingCustomRate)
        }
        Err(ExchangeRateError::InvalidRateSelection(_)) => Ok(WaitingReason::Unsupported),
        Err(error) => Err(super::service::error(error)),
    }
}

pub(super) async fn list(
    pool: &PgPool,
    request: Request<WaitingConversionsRequest>,
) -> Result<ListWaitingConversionsResponse, Status> {
    let tables = tables(pool, &request).await?;
    let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
    let mut rows = Vec::new();
    for table in tables {
        let mut reasons = std::collections::HashMap::new();
        let remaining = WAITING_CONVERSIONS_LIMIT + 1 - rows.len();
        for row in conversion::waiting_rows(
            &mut connection,
            &table.conversions,
            &table.currency_sources,
            &table.source,
            &table.names,
            remaining as i64,
        )
        .await?
        {
            let key = (row.record_id, row.selector.clone());
            let reason = match reasons.get(&key) {
                Some(reason) => *reason,
                None => {
                    let result = reason(&mut connection, &request.get_ref().profile_name, &row).await?;
                    reasons.insert(key, result);
                    result
                }
            };
            rows.push(WaitingConversion {
                table_name: table.name.clone(),
                record_id: row.record_id,
                amount_column_name: row.amount_column_name,
                amount: Some(common::iso_money::money_to_proto(&row.amount)),
                target_currency: row.target_currency.iso_alpha_code.to_owned(),
                date: row.date.to_string(),
                reason: reason.into(),
            });
        }
        if rows.len() > WAITING_CONVERSIONS_LIMIT {
            break;
        }
    }
    let has_more = rows.len() > WAITING_CONVERSIONS_LIMIT;
    rows.truncate(WAITING_CONVERSIONS_LIMIT);
    Ok(ListWaitingConversionsResponse { rows, has_more })
}

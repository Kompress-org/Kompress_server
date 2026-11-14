use common::proto::komp_ac::exchange_rates::{
    ListWaitingConversionsResponse, WaitingConversion, WaitingConversionsRequest,
};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use sqlx::{PgPool, Row};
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
    let definitions = sqlx::query(
        "SELECT definition.id, definition.table_name, definition.columns
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND NOT definition.deleted
           AND EXISTS (SELECT 1 FROM table_definition_conversions conversion
                       JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
                       WHERE amount.table_definition_id = definition.id)
         ORDER BY definition.id",
    ).bind(profile).fetch_all(pool).await.map_err(crate::error::internal)?;
    let mut tables = Vec::new();
    for definition in definitions {
        let name: String = definition
            .try_get("table_name")
            .map_err(crate::error::internal)?;
        match rbac::authorize_table_for_role(pool, &role, profile, &name, rbac::action::UPDATE)
            .await
        {
            Ok(()) => (),
            Err(error) if error.code() == tonic::Code::PermissionDenied => continue,
            Err(error) => return Err(error),
        }
        let id = definition.try_get("id").map_err(crate::error::internal)?;
        let columns: Vec<ColumnDefinition> = serde_json::from_value(
            definition
                .try_get("columns")
                .map_err(crate::error::internal)?,
        )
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

pub(super) async fn list(
    pool: &PgPool,
    request: Request<WaitingConversionsRequest>,
) -> Result<ListWaitingConversionsResponse, Status> {
    let tables = tables(pool, &request).await?;
    let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
    let mut rows = Vec::new();
    for table in tables {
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
            rows.push(WaitingConversion {
                table_name: table.name.clone(),
                record_id: row.record_id,
                amount_column_name: row.amount_column_name,
                amount: Some(row.amount),
                target_currency: row.target_currency,
                date: row.date.to_string(),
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

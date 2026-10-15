use super::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
use crate::db::DatabaseContext;
use common::proto::komp_ac::table_definition::{
    CreateCustomExchangeRatesTableRequest, CreateCustomExchangeRatesTableResponse,
};
use tonic::Status;

use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_exact_identifier,
};

pub async fn create_custom_exchange_rates_table(
    db_pool: &DatabaseContext,
    request: CreateCustomExchangeRatesTableRequest,
) -> Result<CreateCustomExchangeRatesTableResponse, Status> {
    let profile_name = validate_exact_identifier(&request.profile_name, "Profile name")?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut tx,
        &profile_name,
        "exchange_rates",
    )
    .await?;
    let schema_id =
        sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1 FOR UPDATE")
            .bind(&profile_name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))?
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::NotFound,
                    "server-template-0193c743366f",
                    &[("v0", format!("{}", profile_name))],
                )
            })?;

    let existing = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
    )
    .bind(schema_id)
    .bind(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Custom exchange-rate table lookup failed: {error}"))
    })?;

    let table_definition_id = crate::catalog::module_tables::registration::register_exposed(
        &mut tx,
        "exchange_rates",
        schema_id,
        &profile_name,
        &super::tables::custom_rates(),
    )
    .await?;
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;

    Ok(CreateCustomExchangeRatesTableResponse {
        table_definition_id,
        created: existing.is_none(),
    })
}

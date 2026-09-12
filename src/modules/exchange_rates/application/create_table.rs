use crate::table_definition::managed_table::ManagedTableKind;
use crate::db::DatabaseContext;
use super::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, CreateCustomExchangeRatesTableRequest,
    CreateCustomExchangeRatesTableResponse, PostTableDefinitionRequest,
};
use tonic::Status;

use crate::table_definition::operations::post_table_definition::{
    execute_table_definition, is_reserved_schema, prepare_table_definition,
    validate_exact_identifier,
};

pub async fn create_custom_exchange_rates_table(
    db_pool: &DatabaseContext,
    request: CreateCustomExchangeRatesTableRequest,
) -> Result<CreateCustomExchangeRatesTableResponse, Status> {
    let profile_name = validate_exact_identifier(&request.profile_name, "Profile name")?;
    if is_reserved_schema(&profile_name) {
        return Err(Status::invalid_argument(
            "Profile name is reserved and cannot be used",
        ));
    }

    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
    crate::capabilities::runtime::selection::require_enabled_on(&mut tx, &profile_name, "exchange_rates").await?;
    let schema_id =
        sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1 FOR UPDATE")
            .bind(&profile_name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))?
            .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' does not exist")))?;

    let existing = sqlx::query_scalar::<_, ManagedTableKind>(
        "SELECT table_kind FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
    )
    .bind(schema_id)
    .bind(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Custom exchange-rate table lookup failed: {error}"))
    })?;

    if let Some(table_kind) = existing {
        if table_kind == ManagedTableKind::System {
            return Err(Status::failed_precondition(
                "The profile contains the legacy system custom_exchange_rates table; migrate it before creating the administrator-managed table",
            ));
        }
        return Err(Status::already_exists(format!(
            "Table '{CUSTOM_EXCHANGE_RATES_TABLE_NAME}' already exists in profile '{profile_name}'"
        )));
    }

    let modules = crate::capabilities::for_profile_on(&mut tx, &profile_name).await?;
    let prepared = prepare_table_definition(PostTableDefinitionRequest {
        profile_name: profile_name.clone(),
        table_name: CUSTOM_EXCHANGE_RATES_TABLE_NAME.into(),
        columns: vec![
            ColumnDefinition {
                name: "rate_date".into(),
                field_type: "date".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "accounting_currency".into(),
                field_type: "text".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "accounting_units".into(),
                field_type: "numeric".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "foreign_currency".into(),
                field_type: "text".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "foreign_units".into(),
                field_type: "numeric".into(),
                ..Default::default()
            },
            ColumnDefinition {
                name: "note".into(),
                field_type: "text".into(),
                ..Default::default()
            },
        ],
        row_display_columns: vec!["foreign_currency".into(), "rate_date".into()],
        ..Default::default()
    }, &modules)?;
    if let Err(error) = execute_table_definition(&mut tx, prepared).await {
        let _ = tx.rollback().await;
        return Err(error);
    }

    let table_definition_id = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
    )
    .bind(schema_id)
    .bind(CUSTOM_EXCHANGE_RATES_TABLE_NAME)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Created custom exchange-rate table lookup failed: {error}"
        ))
    })?;
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit transaction: {error}"))
    })?;

    Ok(CreateCustomExchangeRatesTableResponse {
        table_definition_id,
        created: true,
    })
}

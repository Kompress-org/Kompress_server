use super::ExchangeRateError;

pub(in crate::modules::exchange_rates) async fn require_enabled_anywhere(
    pool: &sqlx::PgPool,
) -> Result<(), tonic::Status> {
    require_operation_enabled(pool)
        .await
        .map_err(|error| match error {
            ExchangeRateError::ModuleDisabled => {
                tonic::Status::failed_precondition(error.to_string())
            }
            ExchangeRateError::Internal(status) => status,
            _ => crate::error::from_error(&error),
        })
}

pub(in crate::modules::exchange_rates) async fn require_operation_enabled(
    pool: &sqlx::PgPool,
) -> Result<(), ExchangeRateError> {
    let enabled = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM profile_modules WHERE module_id = 'exchange_rates')",
    )
    .fetch_one(pool)
    .await?;
    if !enabled {
        return Err(ExchangeRateError::ModuleDisabled);
    }
    Ok(())
}

use super::ExchangeRateError;

pub(in crate::modules::exchange_rates) async fn require_enabled_anywhere(
    pool: &sqlx::PgPool,
) -> Result<(), tonic::Status> {
    require_operation_enabled(pool)
        .await
        .map_err(|error| match error {
            ExchangeRateError::ModuleDisabled => {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-final-879da0eef430")
            }
            ExchangeRateError::Internal(status) => status,
            _ => crate::error::from_error(&error),
        })
}

pub(in crate::modules::exchange_rates) async fn require_operation_enabled(
    pool: &sqlx::PgPool,
) -> Result<(), ExchangeRateError> {
    let enabled = crate::catalog::repo::profile_modules::any_profile_selects(pool, "exchange_rates")
        .await?;
    if !enabled {
        return Err(ExchangeRateError::ModuleDisabled);
    }
    Ok(())
}

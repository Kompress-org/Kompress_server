use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;

use super::{CurrencyCode, ecb};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedProfileRateSettings {
    pub accounting_currency: String,
    pub source_id: String,
    pub foreign_currencies: Vec<String>,
}

pub fn prepare_profile_rate_settings(
    accounting_currency: &str,
    source_id: &str,
    foreign_currencies: &[String],
) -> Result<PreparedProfileRateSettings, Status> {
    let accounting = CurrencyCode::from_user_input(accounting_currency)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let source = super::source(source_id).ok_or_else(|| {
        Status::invalid_argument(format!("Unknown exchange-rate source '{source_id}'"))
    })?;
    if source.accounting_currency() != accounting {
        return Err(Status::invalid_argument(format!(
            "Exchange-rate source '{}' requires accounting currency {}, not {}",
            source.id(),
            source.accounting_currency(),
            accounting
        )));
    }
    let mut currencies = Vec::with_capacity(foreign_currencies.len());
    for value in foreign_currencies {
        let currency = CurrencyCode::from_user_input(value)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        if currency == accounting {
            return Err(Status::invalid_argument(format!(
                "{} is the accounting currency and must not be enabled as foreign",
                currency
            )));
        }
        if !source.supports_foreign_currency(currency) {
            return Err(Status::invalid_argument(format!(
                "Source '{}' does not publish a direct {}/{} quote",
                source.id(),
                accounting,
                currency
            )));
        }
        if !currencies
            .iter()
            .any(|existing| existing == currency.code())
        {
            currencies.push(currency.code().to_string());
        }
    }
    currencies.sort();
    Ok(PreparedProfileRateSettings {
        accounting_currency: accounting.code().to_string(),
        source_id: source.id().to_string(),
        foreign_currencies: currencies,
    })
}

pub async fn insert_initial_currencies(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    settings: &PreparedProfileRateSettings,
) -> Result<(), Status> {
    for currency in &settings.foreign_currencies {
        sqlx::query(
            "INSERT INTO profile_enabled_foreign_currencies (schema_id, currency) VALUES ($1, $2)",
        )
        .bind(schema_id)
        .bind(currency)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to enable profile foreign currency: {error}"
            ))
        })?;
        ensure_ecb_coverage_requested(&mut **tx, &settings.source_id, currency).await?;
    }
    Ok(())
}

async fn ensure_ecb_coverage_requested(
    connection: &mut PgConnection,
    source_id: &str,
    currency: &str,
) -> Result<(), Status> {
    if source_id == ecb::ECB_SOURCE_ID {
        sqlx::query(
            "INSERT INTO ecb_currency_coverage (currency) VALUES ($1) ON CONFLICT (currency) DO NOTHING",
        )
        .bind(currency)
        .execute(connection)
        .await
        .map_err(|error| crate::error::internal(format!(
            "Failed to schedule ECB currency coverage: {error}"
        )))?;
    }
    Ok(())
}

pub async fn require_enabled_currency(
    connection: &mut PgConnection,
    profile_name: &str,
    currency: CurrencyCode,
    require_coverage: bool,
) -> Result<(), Status> {
    let row = sqlx::query(
        r#"SELECT profile.accounting_currency, profile.rate_source_id,
                  enabled.currency IS NOT NULL AS enabled,
                  coverage.status AS coverage_status,
                  coverage.verified_from_date, coverage.verified_through_date
           FROM schemas profile
           LEFT JOIN profile_enabled_foreign_currencies enabled
             ON enabled.schema_id = profile.id AND enabled.currency = $2
           LEFT JOIN ecb_currency_coverage coverage ON coverage.currency = $2
           WHERE profile.name = $1"#,
    )
    .bind(profile_name)
    .bind(currency.code())
    .fetch_optional(connection)
    .await
    .map_err(|error| crate::error::internal(format!("Currency settings lookup failed: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' does not exist")))?;
    let accounting_currency: String = row
        .try_get("accounting_currency")
        .map_err(|error| crate::error::internal(format!("Invalid profile currency: {error}")))?;
    if accounting_currency == currency.code() {
        return Ok(());
    }
    if !row.try_get::<bool, _>("enabled").unwrap_or(false) {
        return Err(Status::failed_precondition(format!(
            "Currency {} is not enabled for profile '{}'",
            currency, profile_name
        )));
    }
    if require_coverage
        && row
            .try_get::<Option<String>, _>("coverage_status")
            .unwrap_or(None)
            .as_deref()
            != Some("complete")
    {
        return Err(Status::failed_precondition(format!(
            "Currency {} is enabled for profile '{}', but its verified rate history is not complete",
            currency, profile_name
        )));
    }
    Ok(())
}

pub async fn add_foreign_currency(
    pool: &sqlx::PgPool,
    profile_name: &str,
    currency_text: &str,
) -> Result<common::proto::komp_ac::exchange_rates::ProfileForeignCurrency, Status> {
    let currency = CurrencyCode::from_user_input(currency_text)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    let profile = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT id, accounting_currency, rate_source_id FROM schemas WHERE name = $1 FOR UPDATE",
    )
    .bind(profile_name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?
    .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' does not exist")))?;
    let source = super::source(&profile.2)
        .ok_or_else(|| crate::error::internal("Profile has an unknown exchange-rate source"))?;
    if currency.code() == profile.1 {
        return Err(Status::invalid_argument(
            "The accounting currency is already available",
        ));
    }
    if !source.supports_foreign_currency(currency) {
        return Err(Status::invalid_argument(format!(
            "Source '{}' does not support {}",
            source.id(),
            currency
        )));
    }
    sqlx::query(
        "INSERT INTO profile_enabled_foreign_currencies (schema_id, currency) VALUES ($1, $2) ON CONFLICT DO NOTHING",
    )
    .bind(profile.0)
    .bind(currency.code())
    .execute(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    ensure_ecb_coverage_requested(&mut *tx, &profile.2, currency.code()).await?;
    tx.commit()
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    profile_currency(pool, currency.code()).await
}

async fn profile_currency(
    pool: &sqlx::PgPool,
    currency: &str,
) -> Result<common::proto::komp_ac::exchange_rates::ProfileForeignCurrency, Status> {
    let row = sqlx::query(
        "SELECT status, verified_from_date, verified_through_date FROM ecb_currency_coverage WHERE currency = $1",
    )
    .bind(currency)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    Ok(
        common::proto::komp_ac::exchange_rates::ProfileForeignCurrency {
            currency: currency.to_string(),
            coverage_complete: row.as_ref().is_some_and(|row| {
                row.try_get::<String, _>("status").ok().as_deref() == Some("complete")
            }),
            verified_from_date: row
                .as_ref()
                .and_then(|row| {
                    row.try_get::<Option<jiff_sqlx::Date>, _>("verified_from_date")
                        .ok()
                        .flatten()
                })
                .map(|date| date.to_jiff().to_string()),
            verified_through_date: row
                .and_then(|row| {
                    row.try_get::<Option<jiff_sqlx::Date>, _>("verified_through_date")
                        .ok()
                        .flatten()
                })
                .map(|date| date.to_jiff().to_string()),
        },
    )
}

pub async fn get_profile_settings(
    pool: &sqlx::PgPool,
    profile_name: &str,
) -> Result<common::proto::komp_ac::exchange_rates::ProfileExchangeRateSettings, Status> {
    let profile = sqlx::query_as::<_, (String, String)>(
        "SELECT accounting_currency, rate_source_id FROM schemas WHERE name = $1",
    )
    .bind(profile_name)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?
    .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' does not exist")))?;
    let currencies = sqlx::query_scalar::<_, String>(
        r#"SELECT currency FROM profile_enabled_foreign_currencies enabled
           JOIN schemas profile ON profile.id = enabled.schema_id
           WHERE profile.name = $1 ORDER BY currency"#,
    )
    .bind(profile_name)
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    let mut foreign_currencies = Vec::with_capacity(currencies.len());
    for currency in currencies {
        foreign_currencies.push(profile_currency(pool, &currency).await?);
    }
    Ok(
        common::proto::komp_ac::exchange_rates::ProfileExchangeRateSettings {
            profile_name: profile_name.to_string(),
            accounting_currency: profile.0,
            rate_source_id: profile.1,
            foreign_currencies,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ecb_profile_requires_eur_accounting() {
        let error = prepare_profile_rate_settings("CZK", "ecb", &[]).unwrap_err();
        assert!(error.message().contains("requires accounting currency EUR"));
    }

    #[test]
    fn ecb_rejects_unsupported_and_accounting_currencies() {
        assert!(prepare_profile_rate_settings("EUR", "ecb", &["EUR".to_string()]).is_err());
        assert!(prepare_profile_rate_settings("EUR", "ecb", &["AED".to_string()]).is_err());
    }

    #[test]
    fn enabled_currencies_are_normalized_sorted_and_unique() {
        let settings = prepare_profile_rate_settings(
            "EUR",
            "ecb",
            &["USD".to_string(), "CZK".to_string(), "USD".to_string()],
        )
        .unwrap();
        assert_eq!(settings.foreign_currencies, ["CZK", "USD"]);
    }
}

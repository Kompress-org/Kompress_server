use std::collections::BTreeSet;

use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;

use super::{CurrencyCode, ExchangeRateError};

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
    let provider = super::source(source_id).ok_or_else(|| {
        Status::invalid_argument(format!("Unknown exchange-rate source '{source_id}'"))
    })?;
    let mut currencies = BTreeSet::new();
    for value in foreign_currencies {
        let foreign = CurrencyCode::from_user_input(value)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        if foreign == accounting {
            return Err(Status::invalid_argument(format!(
                "{foreign} is the accounting currency and cannot be configured as foreign"
            )));
        }
        if !provider.supports_pair(accounting, foreign) {
            return Err(Status::invalid_argument(format!(
                "Source '{}' does not publish a direct {accounting}/{foreign} quote",
                provider.id()
            )));
        }
        currencies.insert(foreign.code().to_string());
    }
    Ok(PreparedProfileRateSettings {
        accounting_currency: accounting.code().to_string(),
        source_id: provider.id().to_string(),
        foreign_currencies: currencies.into_iter().collect(),
    })
}

pub async fn insert_initial_currencies(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    settings: &PreparedProfileRateSettings,
) -> Result<(), Status> {
    enable_source(&mut **tx, schema_id, &settings.source_id).await?;
    for currency in &settings.foreign_currencies {
        insert_currency_source(
            &mut **tx,
            schema_id,
            &settings.accounting_currency,
            currency,
            &settings.source_id,
            true,
        )
        .await?;
    }
    Ok(())
}

async fn enable_source(
    connection: &mut PgConnection,
    schema_id: i64,
    source_id: &str,
) -> Result<(), Status> {
    sqlx::query(
        "INSERT INTO profile_enabled_rate_sources (schema_id, source_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
    )
    .bind(schema_id)
    .bind(source_id)
    .execute(connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to enable rate source: {error}")))?;
    Ok(())
}

async fn insert_currency_source(
    connection: &mut PgConnection,
    schema_id: i64,
    accounting_currency: &str,
    foreign_currency: &str,
    source_id: &str,
    make_default: bool,
) -> Result<(), Status> {
    enable_source(&mut *connection, schema_id, source_id).await?;
    sqlx::query(
        r#"INSERT INTO profile_foreign_currency_sources
           (schema_id, foreign_currency, source_id) VALUES ($1, $2, $3)
           ON CONFLICT DO NOTHING"#,
    )
    .bind(schema_id)
    .bind(foreign_currency)
    .bind(source_id)
    .execute(&mut *connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to enable currency source: {error}"))
    })?;
    let has_default = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (SELECT 1 FROM profile_foreign_currency_source_defaults
           WHERE schema_id = $1 AND foreign_currency = $2)"#,
    )
    .bind(schema_id)
    .bind(foreign_currency)
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    if make_default || !has_default {
        sqlx::query(
            r#"INSERT INTO profile_foreign_currency_source_defaults
               (schema_id, foreign_currency, source_id) VALUES ($1, $2, $3)"#,
        )
        .bind(schema_id)
        .bind(foreign_currency)
        .bind(source_id)
        .execute(&mut *connection)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to select default source: {error}"))
        })?;
    }
    ensure_coverage_requested(
        &mut *connection,
        source_id,
        accounting_currency,
        foreign_currency,
    )
    .await
}

async fn ensure_coverage_requested(
    connection: &mut PgConnection,
    source_id: &str,
    accounting_currency: &str,
    foreign_currency: &str,
) -> Result<(), Status> {
    sqlx::query(
        r#"INSERT INTO exchange_rate_coverage
           (source_id, accounting_currency, foreign_currency) VALUES ($1, $2, $3)
           ON CONFLICT DO NOTHING"#,
    )
    .bind(source_id)
    .bind(accounting_currency)
    .bind(foreign_currency)
    .execute(connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to schedule rate coverage: {error}"))
    })?;
    Ok(())
}

pub(crate) async fn resolve_profile_source(
    connection: &mut PgConnection,
    profile_name: &str,
    accounting_currency: CurrencyCode,
    foreign_currency: CurrencyCode,
    requested_source_id: Option<&str>,
) -> Result<(String, bool), ExchangeRateError> {
    let row = sqlx::query(
        r#"SELECT profile.id,
                  (SELECT defaults.source_id
                   FROM profile_foreign_currency_source_defaults defaults
                   WHERE defaults.schema_id = profile.id AND defaults.foreign_currency = $2
                   ORDER BY defaults.id DESC LIMIT 1) AS default_source_id
           FROM schemas profile WHERE profile.name = $1"#,
    )
    .bind(profile_name)
    .bind(foreign_currency.code())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| ExchangeRateError::UnknownProfile {
        profile: profile_name.to_string(),
    })?;
    let schema_id: i64 = row.try_get("id")?;
    let default_source: Option<String> = row.try_get("default_source_id")?;
    let chosen = requested_source_id
        .map(str::to_string)
        .or_else(|| default_source.clone())
        .ok_or_else(|| {
            ExchangeRateError::InvalidRateSelection(format!(
                "Currency {foreign_currency} has no configured default source in profile '{profile_name}'"
            ))
        })?;
    let enabled = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (SELECT 1 FROM profile_foreign_currency_sources
           WHERE schema_id = $1 AND foreign_currency = $2 AND source_id = $3)"#,
    )
    .bind(schema_id)
    .bind(foreign_currency.code())
    .bind(&chosen)
    .fetch_one(&mut *connection)
    .await?;
    if !enabled {
        return Err(ExchangeRateError::InvalidRateSelection(format!(
            "Source '{chosen}' is not enabled for {foreign_currency} in profile '{profile_name}'"
        )));
    }
    let provider = super::source(&chosen).ok_or_else(|| {
        ExchangeRateError::InvalidConfiguration(format!(
            "profile source '{chosen}' is not compiled into this server"
        ))
    })?;
    if !provider.supports_pair(accounting_currency, foreign_currency) {
        return Err(ExchangeRateError::InvalidConfiguration(format!(
            "source '{chosen}' does not support direct {accounting_currency}/{foreign_currency} quotes"
        )));
    }
    Ok((
        chosen.clone(),
        default_source.as_deref() != Some(chosen.as_str()),
    ))
}

pub async fn require_enabled_currency(
    connection: &mut PgConnection,
    profile_name: &str,
    currency: CurrencyCode,
    require_coverage: bool,
) -> Result<(), Status> {
    let accounting_text = sqlx::query_scalar::<_, Option<String>>(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
    )
    .bind(profile_name)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?
    .flatten()
    .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' does not exist")))?;
    let accounting = CurrencyCode::from_stored_code(&accounting_text)
        .map_err(|error| crate::error::internal(error.to_string()))?;
    if accounting == currency {
        return Ok(());
    }
    let (source_id, _) =
        resolve_profile_source(&mut *connection, profile_name, accounting, currency, None)
            .await
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
    if require_coverage {
        let complete = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (SELECT 1 FROM exchange_rate_coverage
               WHERE source_id = $1 AND accounting_currency = $2
                 AND foreign_currency = $3 AND status = 'complete')"#,
        )
        .bind(&source_id)
        .bind(accounting.code())
        .bind(currency.code())
        .fetch_one(connection)
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
        if !complete {
            return Err(Status::failed_precondition(format!(
                "Currency {currency} uses source '{source_id}', but its verified rate history is incomplete"
            )));
        }
    }
    Ok(())
}

pub async fn add_currency_source(
    pool: &sqlx::PgPool,
    profile_name: &str,
    currency_text: &str,
    source_id: &str,
    make_default: bool,
) -> Result<common::proto::komp_ac::exchange_rates::ProfileForeignCurrency, Status> {
    let foreign = CurrencyCode::from_user_input(currency_text)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let provider = super::source(source_id).ok_or_else(|| {
        Status::invalid_argument(format!("Unknown exchange-rate source '{source_id}'"))
    })?;
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    crate::capabilities::runtime::selection::require_enabled_on(&mut tx, profile_name, "exchange_rates").await?;
    let profile = sqlx::query_as::<_, (i64, String)>(
        "SELECT id, accounting_currency FROM schemas WHERE name = $1 FOR UPDATE",
    )
    .bind(profile_name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?
    .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' does not exist")))?;
    let accounting = CurrencyCode::from_stored_code(&profile.1)
        .map_err(|error| crate::error::internal(error.to_string()))?;
    if accounting == foreign {
        return Err(Status::invalid_argument(
            "The accounting currency needs no source",
        ));
    }
    if !provider.supports_pair(accounting, foreign) {
        return Err(Status::invalid_argument(format!(
            "Source '{}' does not publish a direct {accounting}/{foreign} quote",
            provider.id()
        )));
    }
    insert_currency_source(
        &mut tx,
        profile.0,
        accounting.code(),
        foreign.code(),
        provider.id(),
        make_default,
    )
    .await?;
    tx.commit()
        .await
        .map_err(|error| crate::error::internal(error.to_string()))?;
    profile_currency(pool, profile_name, foreign.code()).await
}

async fn profile_currency(
    pool: &sqlx::PgPool,
    profile_name: &str,
    currency: &str,
) -> Result<common::proto::komp_ac::exchange_rates::ProfileForeignCurrency, Status> {
    use common::proto::komp_ac::exchange_rates::{ProfileCurrencySource, ProfileForeignCurrency};
    let rows = sqlx::query(
        r#"SELECT binding.source_id, coverage.status, coverage.verified_from_date,
                  coverage.verified_through_date,
                  (SELECT defaults.source_id FROM profile_foreign_currency_source_defaults defaults
                   WHERE defaults.schema_id = profile.id AND defaults.foreign_currency = $2
                   ORDER BY defaults.id DESC LIMIT 1) AS default_source_id
           FROM schemas profile
           JOIN profile_foreign_currency_sources binding ON binding.schema_id = profile.id
           LEFT JOIN exchange_rate_coverage coverage
             ON coverage.source_id = binding.source_id
            AND coverage.accounting_currency = profile.accounting_currency
            AND coverage.foreign_currency = binding.foreign_currency
           WHERE profile.name = $1 AND binding.foreign_currency = $2
           ORDER BY binding.source_id"#,
    )
    .bind(profile_name)
    .bind(currency)
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    let default_source_id = rows
        .first()
        .and_then(|row| {
            row.try_get::<Option<String>, _>("default_source_id")
                .ok()
                .flatten()
        })
        .unwrap_or_default();
    let sources = rows
        .into_iter()
        .map(|row| ProfileCurrencySource {
            source_id: row.try_get("source_id").unwrap_or_default(),
            coverage_complete: row
                .try_get::<Option<String>, _>("status")
                .ok()
                .flatten()
                .as_deref()
                == Some("complete"),
            verified_from_date: row
                .try_get::<Option<jiff_sqlx::Date>, _>("verified_from_date")
                .ok()
                .flatten()
                .map(|date| date.to_jiff().to_string()),
            verified_through_date: row
                .try_get::<Option<jiff_sqlx::Date>, _>("verified_through_date")
                .ok()
                .flatten()
                .map(|date| date.to_jiff().to_string()),
        })
        .collect();
    Ok(ProfileForeignCurrency {
        currency: currency.to_string(),
        default_source_id,
        sources,
    })
}

pub async fn get_profile_settings(
    pool: &sqlx::PgPool,
    profile_name: &str,
) -> Result<common::proto::komp_ac::exchange_rates::ProfileExchangeRateSettings, Status> {
    crate::capabilities::runtime::selection::require_enabled(pool, profile_name, "exchange_rates").await?;
    let accounting_currency = sqlx::query_scalar::<_, Option<String>>(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
    )
    .bind(profile_name)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?
    .flatten()
    .ok_or_else(|| Status::not_found(format!("Profile '{profile_name}' does not exist")))?;
    let enabled_source_ids = sqlx::query_scalar::<_, String>(
        r#"SELECT source_id FROM profile_enabled_rate_sources enabled
           JOIN schemas profile ON profile.id = enabled.schema_id
           WHERE profile.name = $1 ORDER BY source_id"#,
    )
    .bind(profile_name)
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    let currencies = sqlx::query_scalar::<_, String>(
        r#"SELECT DISTINCT foreign_currency FROM profile_foreign_currency_sources binding
           JOIN schemas profile ON profile.id = binding.schema_id
           WHERE profile.name = $1 ORDER BY foreign_currency"#,
    )
    .bind(profile_name)
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    let mut foreign_currencies = Vec::with_capacity(currencies.len());
    for currency in currencies {
        foreign_currencies.push(profile_currency(pool, profile_name, &currency).await?);
    }
    Ok(
        common::proto::komp_ac::exchange_rates::ProfileExchangeRateSettings {
            profile_name: profile_name.to_string(),
            accounting_currency,
            enabled_source_ids,
            foreign_currencies,
        },
    )
}

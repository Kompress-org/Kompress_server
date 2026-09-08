use std::collections::BTreeSet;

use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::CurrencyCode;

use super::settings_read::profile_currency;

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

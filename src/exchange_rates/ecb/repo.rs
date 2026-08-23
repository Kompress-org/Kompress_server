use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::{PgConnection, PgPool, Row};

use super::{
    CurrencyCode, DirectConversionContext, EcbRateObservation, ExchangeRateError,
    ecb_history_start, is_target_business_day, latest_target_business_day_on_or_before,
};

/// The single publication date a conversion is entitled to use, derived from the
/// accounting rule that applies to its context. Both the ECB observations and a
/// profile's hand-entered rates are looked up at exactly this date, so the two can never
/// disagree about *which day* was in force — only about the rate published on it.
///
/// An ordinary transaction dated D uses the last TARGET publication before D, so
/// Monday's cases use Friday's rate. A statement date uses the last publication
/// on or before D.
pub fn required_publication_date(
    context: DirectConversionContext,
) -> Result<Date, ExchangeRateError> {
    match context {
        DirectConversionContext::OrdinaryTransaction { transaction_date } => {
            let day_before =
                transaction_date
                    .yesterday()
                    .map_err(|_| ExchangeRateError::InvalidDateRange {
                        from: ecb_history_start(),
                        through: transaction_date,
                    })?;
            latest_target_business_day_on_or_before(day_before)
        }
        DirectConversionContext::FinancialStatement { statement_date } => {
            latest_target_business_day_on_or_before(statement_date)
        }
        DirectConversionContext::SpecificPublicationDate {
            basis_date,
            publication_date,
        } => {
            if !is_target_business_day(publication_date) {
                return Err(ExchangeRateError::InvalidRateSelection(format!(
                    "{publication_date} is not a TARGET publication date"
                )));
            }
            if publication_date > basis_date {
                return Err(ExchangeRateError::InvalidRateSelection(format!(
                    "specific publication date {publication_date} is after basis date {basis_date}"
                )));
            }
            Ok(publication_date)
        }
        DirectConversionContext::ManualRate {
            basis_date,
            rate_date,
        } => {
            if rate_date > basis_date {
                return Err(ExchangeRateError::InvalidRateSelection(format!(
                    "manual rate date {rate_date} is after basis date {basis_date}"
                )));
            }
            Ok(rate_date)
        }
    }
}

pub async fn latest_verified_coverage(pool: &PgPool) -> Result<Option<Date>, ExchangeRateError> {
    let mut connection = pool.acquire().await?;
    latest_verified_coverage_on_connection(&mut connection).await
}

async fn latest_verified_coverage_on_connection(
    connection: &mut PgConnection,
) -> Result<Option<Date>, ExchangeRateError> {
    sqlx::query_scalar::<_, Option<jiff_sqlx::Date>>(
        r#"SELECT MAX(verified_through_date)
           FROM ecb_import_batches
           WHERE status = 'succeeded'"#,
    )
    .fetch_one(connection)
    .await
    .map(|date| date.map(|date| date.to_jiff()))
    .map_err(ExchangeRateError::from)
}

/// The ECB observation published on `rate_date`, which the caller has already derived
/// from the conversion context. `conversion_basis_date` is carried only so a failure names the
/// basis date the user asked about rather than the publication date derived from it.
pub async fn ecb_observation_on(
    pool: &PgPool,
    rate_date: Date,
    currency: CurrencyCode,
    conversion_basis_date: Date,
) -> Result<EcbRateObservation, ExchangeRateError> {
    let mut connection = pool.acquire().await?;
    ecb_observation_on_connection(&mut connection, rate_date, currency, conversion_basis_date).await
}

pub(crate) async fn ecb_observation_on_connection(
    connection: &mut PgConnection,
    rate_date: Date,
    currency: CurrencyCode,
    conversion_basis_date: Date,
) -> Result<EcbRateObservation, ExchangeRateError> {
    require_coverage(connection, currency, rate_date).await?;
    load_observation(connection, currency, rate_date)
        .await?
        .ok_or_else(|| ExchangeRateError::UnsupportedCurrencyForDate {
            currency: currency.code().to_string(),
            date: conversion_basis_date,
        })
}

async fn require_coverage(
    connection: &mut PgConnection,
    currency: CurrencyCode,
    required_date: Date,
) -> Result<(), ExchangeRateError> {
    let covered = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM ecb_currency_coverage
               WHERE currency = $1
                 AND status = 'complete'
                 AND verified_through_date >= $2
           )"#,
    )
    .bind(currency.code())
    .bind(required_date.to_sqlx())
    .fetch_one(&mut *connection)
    .await?;
    if !covered {
        let verified_through = latest_verified_coverage_on_connection(connection).await?;
        return Err(ExchangeRateError::CoverageIncomplete {
            verified_through,
            required_through: required_date,
        });
    }
    Ok(())
}

async fn load_observation(
    connection: &mut PgConnection,
    currency: CurrencyCode,
    rate_date: Date,
) -> Result<Option<EcbRateObservation>, ExchangeRateError> {
    let row = sqlx::query(
        r#"SELECT id, rate_date, currency, units_per_eur, fetched_at,
                  source_payload_hash, observation_hash, import_batch_id
           FROM ecb_reference_rate_observations
           WHERE currency = $1 AND rate_date = $2
           ORDER BY fetched_at DESC, id DESC
           LIMIT 1"#,
    )
    .bind(currency.code())
    .bind(rate_date.to_sqlx())
    .fetch_optional(connection)
    .await?;
    row.map(row_to_observation).transpose()
}

fn row_to_observation(row: sqlx::postgres::PgRow) -> Result<EcbRateObservation, ExchangeRateError> {
    let currency_code = row.try_get::<String, _>("currency")?;
    Ok(EcbRateObservation {
        id: row.try_get("id")?,
        rate_date: row.try_get::<jiff_sqlx::Date, _>("rate_date")?.to_jiff(),
        currency: CurrencyCode::from_stored_code(&currency_code)?,
        units_per_eur: row.try_get::<Decimal, _>("units_per_eur")?,
        fetched_at: row
            .try_get::<jiff_sqlx::Timestamp, _>("fetched_at")?
            .to_jiff(),
        source_payload_hash: row.try_get("source_payload_hash")?,
        observation_hash: row.try_get("observation_hash")?,
        import_batch_id: row.try_get("import_batch_id")?,
    })
}

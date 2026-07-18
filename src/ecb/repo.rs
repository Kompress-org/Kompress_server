use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};

use super::{
    EcbCurrency, EcbError, EcbRateObservation, ecb_history_start,
    latest_target_business_day_on_or_before,
};

pub async fn latest_verified_coverage(pool: &PgPool) -> Result<Option<NaiveDate>, EcbError> {
    sqlx::query_scalar::<_, Option<NaiveDate>>(
        r#"SELECT MAX(verified_through_date)
           FROM ecb_import_batches
           WHERE status = 'succeeded'"#,
    )
    .fetch_one(pool)
    .await
    .map_err(EcbError::from)
}

pub async fn rate_before(
    pool: &PgPool,
    transaction_date: NaiveDate,
    currency: EcbCurrency,
) -> Result<EcbRateObservation, EcbError> {
    let required_through = transaction_date
        .pred_opt()
        .ok_or(EcbError::InvalidDateRange {
            from: ecb_history_start(),
            through: transaction_date,
        })?;
    let expected_rate_date = latest_target_business_day_on_or_before(required_through)?;
    require_coverage(pool, expected_rate_date).await?;
    let observation = load_observation(pool, currency, expected_rate_date)
        .await?
        .ok_or_else(|| EcbError::UnsupportedCurrencyForDate {
            currency: currency.code().to_string(),
            date: transaction_date,
        })?;
    Ok(observation)
}

pub async fn rate_on_or_before(
    pool: &PgPool,
    statement_date: NaiveDate,
    currency: EcbCurrency,
) -> Result<EcbRateObservation, EcbError> {
    let expected_rate_date = latest_target_business_day_on_or_before(statement_date)?;
    require_coverage(pool, expected_rate_date).await?;
    let observation = load_observation(pool, currency, expected_rate_date)
        .await?
        .ok_or_else(|| EcbError::UnsupportedCurrencyForDate {
            currency: currency.code().to_string(),
            date: statement_date,
        })?;
    Ok(observation)
}

async fn require_coverage(pool: &PgPool, required_date: NaiveDate) -> Result<(), EcbError> {
    let covered = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM ecb_import_batches
               WHERE status = 'succeeded'
                 AND requested_from <= $1
                 AND requested_through >= $1
           )"#,
    )
    .bind(required_date)
    .fetch_one(pool)
    .await?;
    if !covered {
        let verified_through = latest_verified_coverage(pool).await?;
        return Err(EcbError::CoverageIncomplete {
            verified_through,
            required_through: required_date,
        });
    }
    Ok(())
}

async fn load_observation(
    pool: &PgPool,
    currency: EcbCurrency,
    rate_date: NaiveDate,
) -> Result<Option<EcbRateObservation>, EcbError> {
    let row = sqlx::query(
        r#"SELECT id, rate_date, currency, units_per_eur, fetched_at,
                  source_payload_hash, observation_hash, import_batch_id
           FROM ecb_reference_rate_observations
           WHERE currency = $1 AND rate_date = $2
           ORDER BY fetched_at DESC, id DESC
           LIMIT 1"#,
    )
        .bind(currency.code())
        .bind(rate_date)
        .fetch_optional(pool)
        .await?;
    row.map(row_to_observation).transpose()
}

fn row_to_observation(row: sqlx::postgres::PgRow) -> Result<EcbRateObservation, EcbError> {
    let currency_code = row.try_get::<String, _>("currency")?;
    Ok(EcbRateObservation {
        id: row.try_get("id")?,
        rate_date: row.try_get("rate_date")?,
        currency: EcbCurrency::from_stored_code(&currency_code)?,
        units_per_eur: row.try_get::<Decimal, _>("units_per_eur")?,
        fetched_at: row.try_get::<DateTime<Utc>, _>("fetched_at")?,
        source_payload_hash: row.try_get("source_payload_hash")?,
        observation_hash: row.try_get("observation_hash")?,
        import_batch_id: row.try_get("import_batch_id")?,
    })
}

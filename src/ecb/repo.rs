use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};

use super::{
    EcbError, EcbRateObservation, ecb_history_start, latest_target_business_day_on_or_before,
};

const MAX_ORDINARY_RATE_AGE_DAYS: i64 = 5;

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
    currency: &str,
) -> Result<EcbRateObservation, EcbError> {
    let currency = normalize_currency_code(currency)?;
    let required_through = transaction_date
        .pred_opt()
        .ok_or(EcbError::InvalidDateRange {
            from: ecb_history_start(),
            through: transaction_date,
        })?;
    require_coverage(pool, required_through).await?;
    let observation = load_observation(pool, &currency, transaction_date, false)
        .await?
        .ok_or_else(|| EcbError::UnsupportedCurrencyForDate {
            currency: currency.clone(),
            date: transaction_date,
        })?;
    let age = transaction_date
        .signed_duration_since(observation.rate_date)
        .num_days();
    if age > MAX_ORDINARY_RATE_AGE_DAYS {
        return Err(EcbError::UnsupportedCurrencyForDate {
            currency,
            date: transaction_date,
        });
    }
    Ok(observation)
}

pub async fn rate_on_or_before(
    pool: &PgPool,
    statement_date: NaiveDate,
    currency: &str,
) -> Result<EcbRateObservation, EcbError> {
    let currency = normalize_currency_code(currency)?;
    require_coverage(pool, statement_date).await?;
    let expected_rate_date = latest_target_business_day_on_or_before(statement_date)?;
    let observation = load_observation(pool, &currency, statement_date, true)
        .await?
        .filter(|observation| observation.rate_date == expected_rate_date)
        .ok_or_else(|| EcbError::UnsupportedCurrencyForDate {
            currency: currency.clone(),
            date: statement_date,
        })?;
    Ok(observation)
}

pub(crate) fn normalize_currency_code(currency: &str) -> Result<String, EcbError> {
    let normalized = currency.trim().to_ascii_uppercase();
    if normalized.len() != 3
        || !normalized
            .chars()
            .all(|character| character.is_ascii_uppercase())
    {
        return Err(EcbError::InvalidCurrency(currency.to_string()));
    }
    Ok(normalized)
}

async fn require_coverage(pool: &PgPool, required_through: NaiveDate) -> Result<(), EcbError> {
    let verified_through = latest_verified_coverage(pool).await?;
    if verified_through.is_none_or(|date| date < required_through) {
        return Err(EcbError::CoverageIncomplete {
            verified_through,
            required_through,
        });
    }
    Ok(())
}

async fn load_observation(
    pool: &PgPool,
    currency: &str,
    date: NaiveDate,
    inclusive: bool,
) -> Result<Option<EcbRateObservation>, EcbError> {
    let comparison = if inclusive { "<=" } else { "<" };
    let query = format!(
        r#"SELECT id, rate_date, currency, units_per_eur, fetched_at,
                  source_payload_hash, observation_hash, import_batch_id
           FROM ecb_reference_rate_observations
           WHERE currency = $1 AND rate_date {comparison} $2
           ORDER BY rate_date DESC, fetched_at DESC, id DESC
           LIMIT 1"#
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(currency)
        .bind(date)
        .fetch_optional(pool)
        .await?;
    row.map(row_to_observation).transpose()
}

fn row_to_observation(row: sqlx::postgres::PgRow) -> Result<EcbRateObservation, EcbError> {
    Ok(EcbRateObservation {
        id: row.try_get("id")?,
        rate_date: row.try_get("rate_date")?,
        currency: row.try_get("currency")?,
        units_per_eur: row.try_get::<Decimal, _>("units_per_eur")?,
        fetched_at: row.try_get::<DateTime<Utc>, _>("fetched_at")?,
        source_payload_hash: row.try_get("source_payload_hash")?,
        observation_hash: row.try_get("observation_hash")?,
        import_batch_id: row.try_get("import_batch_id")?,
    })
}

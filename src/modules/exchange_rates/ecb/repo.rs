use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, PgPool, Row};

use super::{
    CurrencyCode, ECB_SOURCE_ID, ecb_history_start, is_target_business_day,
    latest_target_business_day_on_or_before,
};
use crate::modules::exchange_rates::{
    DirectConversionContext, DirectQuote, ExchangeRateError, OfficialRateObservation,
};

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
                return Err(ExchangeRateError::InvalidRateSelection(
                    crate::i18n::text_args(
                        "server-final-e3a5892c9b61",
                        &[("v0", format!("{}", publication_date))],
                    ),
                ));
            }
            if publication_date > basis_date {
                return Err(ExchangeRateError::InvalidRateSelection(
                    crate::i18n::text_args(
                        "server-final-26ebae37df73",
                        &[
                            ("v0", format!("{}", publication_date)),
                            ("v1", format!("{}", basis_date)),
                        ],
                    ),
                ));
            }
            Ok(publication_date)
        }
        DirectConversionContext::ManualRate {
            basis_date,
            rate_date,
        } => {
            if rate_date > basis_date {
                return Err(ExchangeRateError::InvalidRateSelection(
                    crate::i18n::text_args(
                        "server-final-1648dc694336",
                        &[
                            ("v0", format!("{}", rate_date)),
                            ("v1", format!("{}", basis_date)),
                        ],
                    ),
                ));
            }
            Ok(rate_date)
        }
    }
}

pub async fn latest_verified_coverage(pool: &PgPool) -> Result<Option<Date>, ExchangeRateError> {
    super::super::application::availability::require_operation_enabled(pool).await?;
    let mut connection = pool.acquire().await?;
    latest_verified_coverage_on_connection(&mut connection).await
}
async fn latest_verified_coverage_on_connection(
    connection: &mut PgConnection,
) -> Result<Option<Date>, ExchangeRateError> {
    sqlx::query_scalar::<_, Option<jiff_sqlx::Date>>(
        r#"SELECT MAX(verified_through_date)
        FROM exchange_rate_import_batches WHERE source_id = $1 AND status = 'succeeded'"#,
    )
    .bind(ECB_SOURCE_ID)
    .fetch_one(connection)
    .await
    .map(|date| date.map(|date| date.to_jiff()))
    .map_err(ExchangeRateError::from)
}

pub(crate) async fn ecb_observation_on_connection(
    connection: &mut PgConnection,
    rate_date: Date,
    currency: CurrencyCode,
    basis_date: Date,
) -> Result<OfficialRateObservation, ExchangeRateError> {
    require_coverage(connection, currency, rate_date).await?;
    let row = sqlx::query(
        r#"SELECT observation.id, observation.rate_date,
        observation.accounting_currency, observation.accounting_units,
        observation.foreign_currency, observation.foreign_units, observation.fetched_at,
        observation.source_record_key, observation.source_payload_hash,
        observation.observation_hash, observation.import_batch_id, batch.endpoint
        FROM official_direct_rate_observations observation
        JOIN exchange_rate_import_batches batch ON batch.id = observation.import_batch_id
        WHERE observation.source_id = $1 AND observation.accounting_currency = $2
          AND observation.foreign_currency = $3 AND observation.rate_date = $4
        ORDER BY observation.fetched_at DESC, observation.id DESC LIMIT 1"#,
    )
    .bind(ECB_SOURCE_ID)
    .bind("EUR")
    .bind(currency.code())
    .bind(rate_date.to_sqlx())
    .fetch_optional(connection)
    .await?;
    row.map(row_to_observation).transpose()?.ok_or_else(|| {
        ExchangeRateError::UnsupportedCurrencyForDate {
            currency: currency.code().to_string(),
            date: basis_date,
        }
    })
}

pub async fn observation_on(
    pool: &PgPool,
    rate_date: Date,
    currency: CurrencyCode,
    basis_date: Date,
) -> Result<OfficialRateObservation, ExchangeRateError> {
    super::super::application::availability::require_operation_enabled(pool).await?;
    let mut connection = pool.acquire().await?;
    ecb_observation_on_connection(&mut connection, rate_date, currency, basis_date).await
}

async fn require_coverage(
    connection: &mut PgConnection,
    currency: CurrencyCode,
    date: Date,
) -> Result<(), ExchangeRateError> {
    let covered = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (SELECT 1
        FROM exchange_rate_coverage WHERE source_id = $1 AND accounting_currency = $2
          AND foreign_currency = $3 AND status = 'complete'
          AND verified_from_date <= $4 AND verified_through_date >= $4)
        AND EXISTS (SELECT 1 FROM exchange_rate_import_batches
          WHERE source_id = $1 AND status = 'succeeded'
            AND requested_from <= $4 AND requested_through >= $4)"#,
    )
    .bind(ECB_SOURCE_ID)
    .bind("EUR")
    .bind(currency.code())
    .bind(date.to_sqlx())
    .fetch_one(&mut *connection)
    .await?;
    if !covered {
        return Err(ExchangeRateError::CoverageIncomplete {
            verified_through: latest_verified_coverage_on_connection(connection).await?,
            required_through: date,
        });
    }
    Ok(())
}

fn row_to_observation(
    row: sqlx::postgres::PgRow,
) -> Result<OfficialRateObservation, ExchangeRateError> {
    let accounting =
        CurrencyCode::from_stored_code(&row.try_get::<String, _>("accounting_currency")?)?;
    let foreign = CurrencyCode::from_stored_code(&row.try_get::<String, _>("foreign_currency")?)?;
    Ok(OfficialRateObservation {
        id: row.try_get("id")?,
        source_id: ECB_SOURCE_ID.to_string(),
        rate_date: row.try_get::<jiff_sqlx::Date, _>("rate_date")?.to_jiff(),
        quote: DirectQuote::new(
            accounting,
            crate::column_types::stored_decimal::read(&row, "accounting_units")?,
            foreign,
            crate::column_types::stored_decimal::read(&row, "foreign_units")?,
        )?,
        fetched_at: row
            .try_get::<jiff_sqlx::Timestamp, _>("fetched_at")?
            .to_jiff(),
        source_record_key: row.try_get("source_record_key")?,
        source_payload_hash: row.try_get("source_payload_hash")?,
        observation_hash: row.try_get("observation_hash")?,
        import_batch_id: row.try_get("import_batch_id")?,
        source_endpoint: row.try_get("endpoint")?,
    })
}

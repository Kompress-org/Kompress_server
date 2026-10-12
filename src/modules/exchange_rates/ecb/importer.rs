use std::collections::HashSet;
use std::time::Duration;

use jiff::{ToSpan, civil::Date};
use jiff_sqlx::ToSqlx;
use reqwest::Client;
use sqlx::{Acquire, PgConnection, PgPool, Postgres, QueryBuilder, Row, Transaction};

use super::{
    EcbImportOutcome, ExchangeRateError, ParsedEcbPayload, ecb_history_start,
    latest_verifiable_date, parse_ecb_csv, sha256_hex,
};

pub const ECB_DATA_ENDPOINT: &str = "https://data-api.ecb.europa.eu/service/data/EXR/D..EUR.SP00.A";

const ECB_IMPORT_ADVISORY_LOCK: i64 = 4_543_422_023_071_999_001;
const MAX_RESPONSE_BYTES: u64 = 64 * 1024 * 1024;
const INSERT_CHUNK_SIZE: usize = 5_000;
const CORRECTION_OVERLAP_DAYS: i64 = 90;

#[derive(Clone)]
pub struct EcbImporter {
    pool: PgPool,
    client: Client,
}

impl EcbImporter {
    pub fn new(pool: PgPool) -> Result<Self, ExchangeRateError> {
        let client = Client::builder()
            .timeout(Duration::from_secs(60))
            .user_agent("komp-ac-ecb-reference-rate-importer")
            // The ECB data service intermittently terminates large HTTP/2
            // responses mid-stream. Its HTTP/1.1 response for the same range
            // is complete, so keep imports on that transport.
            .http1_only()
            .build()
            .map_err(|error| ExchangeRateError::Network(error.to_string()))?;
        Ok(Self { pool, client })
    }

    pub async fn sync_catch_up(&self) -> Result<EcbImportOutcome, ExchangeRateError> {
        super::super::application::availability::require_operation_enabled(&self.pool).await?;
        let through = latest_verifiable_date()?;
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        if !acquire_import_lock(&mut connection).await? {
            return Ok(EcbImportOutcome::SkippedBecauseAnotherImporterIsRunning);
        }

        let result = self.sync_catch_up_locked(&mut connection, through).await;
        release_import_lock(&mut connection).await;
        result
    }

    pub async fn import_range(
        &self,
        from: Date,
        through: Date,
    ) -> Result<EcbImportOutcome, ExchangeRateError> {
        super::super::application::availability::require_operation_enabled(&self.pool).await?;
        if from > through || from < ecb_history_start() {
            return Err(ExchangeRateError::InvalidDateRange { from, through });
        }
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        if !acquire_import_lock(&mut connection).await? {
            return Ok(EcbImportOutcome::SkippedBecauseAnotherImporterIsRunning);
        }
        let result = self
            .import_range_locked(&mut connection, from, through)
            .await;
        release_import_lock(&mut connection).await;
        result
    }

    async fn sync_catch_up_locked(
        &self,
        connection: &mut PgConnection,
        through: Date,
    ) -> Result<EcbImportOutcome, ExchangeRateError> {
        let pending_currency = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (SELECT 1 FROM exchange_rate_coverage
               WHERE source_id = $1 AND accounting_currency = $2 AND status = 'pending')"#,
        )
        .bind(super::ECB_SOURCE_ID)
        .bind("EUR")
        .fetch_one(&mut *connection)
        .await?;
        if pending_currency {
            return self
                .import_range_locked(connection, ecb_history_start(), through)
                .await;
        }
        let verified_through = sqlx::query_scalar::<_, Option<jiff_sqlx::Date>>(
            r#"SELECT MAX(verified_through_date)
               FROM exchange_rate_import_batches
               WHERE source_id = $1 AND status = 'succeeded'"#,
        )
        .bind(super::ECB_SOURCE_ID)
        .fetch_one(&mut *connection)
        .await?
        .map(|date| date.to_jiff());
        if let Some(verified_through) = verified_through {
            if verified_through >= through {
                return Ok(EcbImportOutcome::UpToDate { verified_through });
            }
        }
        let from = verified_through
            .unwrap_or(through)
            .checked_sub(CORRECTION_OVERLAP_DAYS.days())
            .map(|date| date.max(ecb_history_start()))
            .unwrap_or_else(|_| ecb_history_start());
        self.import_range_locked(connection, from, through).await
    }

    async fn import_range_locked(
        &self,
        connection: &mut PgConnection,
        from: Date,
        through: Date,
    ) -> Result<EcbImportOutcome, ExchangeRateError> {
        let payload = match self.fetch_range(from, through).await {
            Ok(payload) => payload,
            Err(error) => {
                record_failed_batch(connection, from, through, None, &error).await?;
                return Err(error);
            }
        };
        let payload_hash = sha256_hex(&payload);
        let parsed = match parse_ecb_csv(&payload, from, through) {
            Ok(parsed) => parsed,
            Err(error) => {
                record_failed_batch(connection, from, through, Some(&payload_hash), &error).await?;
                return Err(error);
            }
        };

        match persist_successful_batch(connection, from, through, &parsed).await {
            Ok(outcome) => Ok(outcome),
            Err(error) => {
                record_failed_batch(connection, from, through, Some(&payload_hash), &error).await?;
                Err(error)
            }
        }
    }

    async fn fetch_range(&self, from: Date, through: Date) -> Result<Vec<u8>, ExchangeRateError> {
        let mut response = self
            .client
            .get(ECB_DATA_ENDPOINT)
            .query(&[
                ("startPeriod", from.to_string()),
                ("endPeriod", through.to_string()),
                ("format", "csvdata".to_string()),
                ("detail", "dataonly".to_string()),
            ])
            .send()
            .await
            .map_err(|error| ExchangeRateError::Network(error.to_string()))?
            .error_for_status()
            .map_err(|error| ExchangeRateError::Network(error.to_string()))?;
        if response
            .content_length()
            .is_some_and(|length| length > MAX_RESPONSE_BYTES)
        {
            return Err(ExchangeRateError::ProviderData(
                crate::i18n::text("server-final-f62311ab8399").to_string(),
            ));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| ExchangeRateError::Network(error.to_string()))?
        {
            if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES as usize {
                return Err(ExchangeRateError::ProviderData(
                    crate::i18n::text("server-final-f62311ab8399").to_string(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

async fn acquire_import_lock(connection: &mut PgConnection) -> Result<bool, ExchangeRateError> {
    sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
        .bind(ECB_IMPORT_ADVISORY_LOCK)
        .fetch_one(connection)
        .await
        .map_err(ExchangeRateError::from)
}

async fn release_import_lock(connection: &mut PgConnection) {
    if let Err(error) = sqlx::query_scalar::<_, bool>("SELECT pg_advisory_unlock($1)")
        .bind(ECB_IMPORT_ADVISORY_LOCK)
        .fetch_one(connection)
        .await
    {
        tracing::error!(error = %error, "Failed to release ECB importer advisory lock");
    }
}

async fn persist_successful_batch(
    connection: &mut PgConnection,
    from: Date,
    through: Date,
    payload: &ParsedEcbPayload,
) -> Result<EcbImportOutcome, ExchangeRateError> {
    validate_import_payload(from, through, payload)?;
    let mut transaction = connection.begin().await?;
    let result =
        persist_successful_batch_in_transaction(&mut transaction, from, through, payload).await;
    let outcome = match result {
        Ok(outcome) => outcome,
        Err(error) => {
            transaction.rollback().await?;
            return Err(error);
        }
    };
    transaction.commit().await?;
    Ok(outcome)
}

async fn persist_successful_batch_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    from: Date,
    through: Date,
    payload: &ParsedEcbPayload,
) -> Result<EcbImportOutcome, ExchangeRateError> {
    let batch_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO exchange_rate_import_batches
           (source_id, requested_from, requested_through, endpoint)
           VALUES ($1, $2, $3, $4)
           RETURNING id"#,
    )
    .bind(super::ECB_SOURCE_ID)
    .bind(from.to_sqlx())
    .bind(through.to_sqlx())
    .bind(ECB_DATA_ENDPOINT)
    .fetch_one(&mut **transaction)
    .await?;
    let had_existing_observations = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM official_direct_rate_observations WHERE source_id = $1 LIMIT 1)",
    )
    .bind(super::ECB_SOURCE_ID)
    .fetch_one(&mut **transaction)
    .await?;
    let enabled_currencies = sqlx::query_scalar::<_, String>(
        r#"SELECT DISTINCT binding.foreign_currency
           FROM profile_foreign_currency_sources binding
           WHERE binding.source_id = $1
           ORDER BY binding.foreign_currency"#,
    )
    .bind(super::ECB_SOURCE_ID)
    .fetch_all(&mut **transaction)
    .await?;
    let enabled_currencies = enabled_currencies.into_iter().collect::<HashSet<_>>();
    let retained = payload
        .observations
        .iter()
        .filter(|observation| enabled_currencies.contains(observation.currency.code()))
        .collect::<Vec<_>>();

    let mut inserted_observation_count = 0_u64;
    for chunk in retained.chunks(INSERT_CHUNK_SIZE) {
        let mut query = QueryBuilder::<Postgres>::new(
            r#"INSERT INTO official_direct_rate_observations
               (source_id, rate_date, accounting_currency, accounting_units,
                foreign_currency, foreign_units, source_record_key,
                source_payload_hash, observation_hash, import_batch_id) "#,
        );
        query.push_values(chunk, |mut values, observation| {
            values
                .push_bind(super::ECB_SOURCE_ID)
                .push_bind(observation.rate_date.to_sqlx())
                .push_bind("EUR")
                .push_bind(rust_decimal::Decimal::ONE)
                .push_bind(observation.currency.code())
                .push_bind(observation.units_per_eur)
                .push_bind(format!(
                    "{}:{}",
                    observation.rate_date,
                    observation.currency.code()
                ))
                .push_bind(&payload.source_payload_hash)
                .push_bind(&observation.observation_hash)
                .push_bind(batch_id);
        });
        query.push(" ON CONFLICT (source_id, rate_date, accounting_currency, foreign_currency, observation_hash) DO NOTHING");
        inserted_observation_count += query
            .build()
            .execute(&mut **transaction)
            .await?
            .rows_affected();
    }

    let correction_count = if had_existing_observations && inserted_observation_count > 0 {
        log_corrections(transaction, batch_id).await?
    } else {
        0
    };
    let observation_count = i32::try_from(payload.observations.len()).map_err(|_| {
        ExchangeRateError::ProviderData(crate::i18n::text("server-final-a8be288dbec3").to_string())
    })?;
    let inserted_count = i32::try_from(inserted_observation_count).map_err(|_| {
        ExchangeRateError::ProviderData(crate::i18n::text("server-final-ffc2bf74c2e2").to_string())
    })?;
    let stored_inserted_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*)::BIGINT FROM official_direct_rate_observations WHERE import_batch_id = $1",
    )
    .bind(batch_id)
    .fetch_one(&mut **transaction)
    .await?;
    if stored_inserted_count != i64::from(inserted_count) {
        return Err(ExchangeRateError::ProviderData(
            crate::i18n::text("server-final-f391db7532fe").to_string(),
        ));
    }
    let completion = sqlx::query(
        r#"UPDATE exchange_rate_import_batches
           SET status = 'succeeded',
               completed_at = CURRENT_TIMESTAMP,
               verified_through_date = requested_through,
               source_payload = $2,
               source_payload_hash = $3,
               observation_count = $4,
               inserted_observation_count = $5
           WHERE id = $1 AND status = 'running'"#,
    )
    .bind(batch_id)
    .bind(&payload.source_payload)
    .bind(&payload.source_payload_hash)
    .bind(observation_count)
    .bind(inserted_count)
    .execute(&mut **transaction)
    .await?;
    if completion.rows_affected() != 1 {
        return Err(ExchangeRateError::ProviderData(
            crate::i18n::text("server-final-9f0f79c84e9f").to_string(),
        ));
    }

    if from == ecb_history_start() {
        sqlx::query(
            r#"UPDATE exchange_rate_coverage coverage
               SET status = 'complete',
                   verified_from_date = observed.first_date,
                   verified_through_date = $1,
                   completed_at = CURRENT_TIMESTAMP
               FROM (
                   SELECT foreign_currency, MIN(rate_date) AS first_date
                   FROM official_direct_rate_observations
                   WHERE source_id = $2 AND accounting_currency = $3
                     AND foreign_currency = ANY($4)
                   GROUP BY foreign_currency
               ) observed
               WHERE coverage.source_id = $2 AND coverage.accounting_currency = $3
                 AND coverage.foreign_currency = observed.foreign_currency"#,
        )
        .bind(through.to_sqlx())
        .bind(super::ECB_SOURCE_ID)
        .bind("EUR")
        .bind(enabled_currencies.iter().cloned().collect::<Vec<_>>())
        .execute(&mut **transaction)
        .await?;
    } else {
        sqlx::query(
            r#"UPDATE exchange_rate_coverage
               SET verified_through_date = GREATEST(verified_through_date, $1)
               WHERE source_id = $2 AND accounting_currency = $3
                 AND status = 'complete' AND foreign_currency = ANY($4)"#,
        )
        .bind(through.to_sqlx())
        .bind(super::ECB_SOURCE_ID)
        .bind("EUR")
        .bind(enabled_currencies.iter().cloned().collect::<Vec<_>>())
        .execute(&mut **transaction)
        .await?;
    }

    Ok(EcbImportOutcome::Imported {
        batch_id,
        requested_from: from,
        requested_through: through,
        observation_count: payload.observations.len(),
        inserted_observation_count,
        correction_count,
    })
}

fn validate_import_payload(
    from: Date,
    through: Date,
    payload: &ParsedEcbPayload,
) -> Result<(), ExchangeRateError> {
    if from > through || from < ecb_history_start() {
        return Err(ExchangeRateError::InvalidDateRange { from, through });
    }
    if !is_sha256_hex(&payload.source_payload_hash) {
        return Err(ExchangeRateError::ProviderData(
            crate::i18n::text("server-final-ed6bbc40443c").to_string(),
        ));
    }
    let mut observations = HashSet::new();
    for observation in &payload.observations {
        if observation.rate_date < from || observation.rate_date > through {
            return Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
                "server-final-6e32c8991f55",
                &[
                    ("v0", format!("{}", observation.rate_date)),
                    ("v1", format!("{}", observation.currency.code())),
                ],
            )));
        }
        if observation.units_per_eur <= rust_decimal::Decimal::ZERO {
            return Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
                "server-final-1eaebece3987",
                &[
                    ("v0", format!("{}", observation.rate_date)),
                    ("v1", format!("{}", observation.currency.code())),
                ],
            )));
        }
        if !is_sha256_hex(&observation.observation_hash) {
            return Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
                "server-final-d49b5d8b8beb",
                &[
                    ("v0", format!("{}", observation.rate_date)),
                    ("v1", format!("{}", observation.currency.code())),
                ],
            )));
        }
        if !observations.insert((observation.rate_date, observation.currency)) {
            return Err(ExchangeRateError::ProviderData(crate::i18n::text_args(
                "server-final-30aeb9a128ad",
                &[
                    ("v0", format!("{}", observation.currency.code())),
                    ("v1", format!("{}", observation.rate_date)),
                ],
            )));
        }
    }
    Ok(())
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

async fn log_corrections(
    transaction: &mut Transaction<'_, Postgres>,
    batch_id: i64,
) -> Result<usize, ExchangeRateError> {
    let rows = sqlx::query(
        r#"SELECT current_observation.id AS new_id,
                  current_observation.rate_date,
                  current_observation.foreign_currency AS currency,
                  current_observation.foreign_units AS new_units_per_eur,
                  current_observation.observation_hash AS new_hash,
                  previous_observation.id AS previous_id,
                  previous_observation.foreign_units AS previous_units_per_eur,
                  previous_observation.observation_hash AS previous_hash
           FROM official_direct_rate_observations current_observation
           JOIN LATERAL (
               SELECT previous.id, previous.foreign_units, previous.observation_hash
               FROM official_direct_rate_observations previous
               WHERE previous.rate_date = current_observation.rate_date
                 AND previous.source_id = current_observation.source_id
                 AND previous.accounting_currency = current_observation.accounting_currency
                 AND previous.foreign_currency = current_observation.foreign_currency
                 AND previous.id <> current_observation.id
               ORDER BY previous.fetched_at DESC, previous.id DESC
               LIMIT 1
           ) previous_observation ON TRUE
           WHERE current_observation.import_batch_id = $1
           ORDER BY current_observation.rate_date, current_observation.foreign_currency"#,
    )
    .bind(batch_id)
    .fetch_all(&mut **transaction)
    .await?;
    for row in &rows {
        tracing::warn!(
            batch_id,
            rate_date = %row.try_get::<jiff_sqlx::Date, _>("rate_date")?.to_jiff(),
            currency = %row.try_get::<String, _>("currency")?,
            previous_observation_id = row.try_get::<i64, _>("previous_id")?,
            new_observation_id = row.try_get::<i64, _>("new_id")?,
            previous_units_per_eur = %crate::column_types::stored_decimal::read(&row, "previous_units_per_eur")?,
            new_units_per_eur = %crate::column_types::stored_decimal::read(&row, "new_units_per_eur")?,
            previous_hash = %row.try_get::<String, _>("previous_hash")?,
            new_hash = %row.try_get::<String, _>("new_hash")?,
            "ECB reference-rate correction imported"
        );
    }
    Ok(rows.len())
}

async fn record_failed_batch(
    connection: &mut PgConnection,
    from: Date,
    through: Date,
    payload_hash: Option<&str>,
    error: &ExchangeRateError,
) -> Result<(), ExchangeRateError> {
    let mut message = error.to_string();
    if message.len() > 4_096 {
        let boundary = message
            .char_indices()
            .map(|(index, _)| index)
            .take_while(|index| *index <= 4_096)
            .last()
            .unwrap_or_default();
        message.truncate(boundary);
    }
    sqlx::query(
        r#"INSERT INTO exchange_rate_import_batches (
               source_id, requested_from, requested_through, endpoint, status,
               completed_at, source_payload_hash, error_message
           )
           VALUES ($1, $2, $3, $4, 'failed', CURRENT_TIMESTAMP, $5, $6)"#,
    )
    .bind(super::ECB_SOURCE_ID)
    .bind(from.to_sqlx())
    .bind(through.to_sqlx())
    .bind(ECB_DATA_ENDPOINT)
    .bind(payload_hash)
    .bind(message)
    .execute(connection)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;
    use crate::modules::exchange_rates::CurrencyCode;
    use crate::modules::exchange_rates::ecb::ParsedEcbObservation;

    fn date(day: i8) -> Date {
        jiff::civil::date(2026, 7, day)
    }

    fn payload() -> ParsedEcbPayload {
        ParsedEcbPayload {
            source_payload: b"fixture".to_vec(),
            source_payload_hash: "a".repeat(64),
            observations: vec![ParsedEcbObservation {
                rate_date: date(3),
                currency: CurrencyCode::from_user_input("USD").unwrap(),
                units_per_eur: dec!(1.17),
                observation_hash: "b".repeat(64),
            }],
        }
    }

    #[test]
    fn accepts_consistent_import_payload() {
        validate_import_payload(date(1), date(5), &payload()).unwrap();
    }

    #[test]
    fn rejects_invalid_hashes_and_observation_values() {
        let mut invalid_payload_hash = payload();
        invalid_payload_hash.source_payload_hash = "A".repeat(64);
        assert!(matches!(
            validate_import_payload(date(1), date(5), &invalid_payload_hash),
            Err(ExchangeRateError::ProviderData(_))
        ));

        let mut invalid_observation_hash = payload();
        invalid_observation_hash.observations[0].observation_hash = "invalid".to_string();
        assert!(matches!(
            validate_import_payload(date(1), date(5), &invalid_observation_hash),
            Err(ExchangeRateError::ProviderData(_))
        ));

        let mut invalid_rate = payload();
        invalid_rate.observations[0].units_per_eur = dec!(0);
        assert!(matches!(
            validate_import_payload(date(1), date(5), &invalid_rate),
            Err(ExchangeRateError::ProviderData(_))
        ));
    }

    #[test]
    fn rejects_out_of_range_and_duplicate_observations() {
        let mut outside_range = payload();
        outside_range.observations[0].rate_date = date(6);
        assert!(matches!(
            validate_import_payload(date(1), date(5), &outside_range),
            Err(ExchangeRateError::ProviderData(_))
        ));

        let mut duplicate = payload();
        duplicate
            .observations
            .push(duplicate.observations[0].clone());
        assert!(matches!(
            validate_import_payload(date(1), date(5), &duplicate),
            Err(ExchangeRateError::ProviderData(_))
        ));
    }
}

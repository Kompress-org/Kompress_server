//! Health of the reference-rate import pipeline.
//!
//! Everything here is read from the provider-neutral import audit tables.
//! audit log the importer writes as it runs, plus the observations that log
//! produced. Nothing is recomputed from the ECB endpoint: the question this
//! answers is "what does the local store actually hold", which is also the
//! question every conversion asks before it is allowed to proceed.
//!
//! Health is coverage against the calendar, not against the clock. A pipeline
//! that has not run today is fine if today has no publication; one that is a
//! business day behind is not, because a conversion dated today will be
//! refused by [`super::repo`] for want of coverage.

use jiff::{Timestamp, civil::Date};
use jiff_sqlx::ToSqlx;
use sqlx::{PgPool, Row};

use super::{
    ExchangeRateError, expected_publication_dates, latest_verifiable_date,
    latest_verified_coverage, next_import_at, next_target_business_day_after,
};

const DEFAULT_BATCH_LIMIT: i32 = 20;
const MAX_BATCH_LIMIT: i32 = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
pub enum ImportBatchStatus {
    Running,
    Succeeded,
    Failed,
}

impl From<ImportBatchStatus> for common::proto::komp_ac::ecb::ImportBatchStatus {
    fn from(status: ImportBatchStatus) -> Self {
        match status {
            ImportBatchStatus::Running => Self::Running,
            ImportBatchStatus::Succeeded => Self::Succeeded,
            ImportBatchStatus::Failed => Self::Failed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
pub(crate) enum CurrencyCoverageStatus {
    Pending,
    Complete,
}

impl From<CurrencyCoverageStatus> for common::proto::komp_ac::ecb::CurrencyCoverageStatus {
    fn from(status: CurrencyCoverageStatus) -> Self {
        match status {
            CurrencyCoverageStatus::Pending => Self::Pending,
            CurrencyCoverageStatus::Complete => Self::Complete,
        }
    }
}

/// One import attempt, as the audit log recorded it.
#[derive(Clone, Debug)]
pub struct EcbImportBatchRow {
    pub batch_id: i64,
    pub status: ImportBatchStatus,
    pub requested_from: Date,
    pub requested_through: Date,
    pub endpoint: String,
    pub started_at: Timestamp,
    pub completed_at: Option<Timestamp>,
    pub verified_through_date: Option<Date>,
    pub observation_count: Option<i32>,
    pub inserted_observation_count: Option<i32>,
    pub error_message: Option<String>,
}

/// What the pipeline looks like right now.
#[derive(Clone, Debug)]
pub struct EcbPipelineStatus {
    pub verified_through_date: Option<Date>,
    pub latest_verifiable_date: Date,
    pub healthy: bool,
    pub days_behind: i32,
    pub import_running: bool,
    pub next_import_at: Timestamp,
    pub batches: Vec<EcbImportBatchRow>,
    pub covered_currencies: Vec<String>,
    pub transactions_postable_through: Option<Date>,
    pub statements_postable_through: Option<Date>,
}

pub async fn ecb_pipeline_status(
    pool: &PgPool,
    batch_limit: i32,
) -> Result<EcbPipelineStatus, ExchangeRateError> {
    super::super::application::availability::require_operation_enabled(pool).await?;
    let limit = match batch_limit {
        limit if limit <= 0 => DEFAULT_BATCH_LIMIT,
        limit => limit.min(MAX_BATCH_LIMIT),
    };

    let verified_through_date = latest_verified_coverage(pool).await?;
    let latest = latest_verifiable_date()?;
    let all_enabled_currency_coverage_complete = sqlx::query_scalar::<_, bool>(
        r#"SELECT NOT EXISTS (
               SELECT 1
               FROM currency_rate_sources enabled
               JOIN schemas profile ON profile.id = enabled.schema_id
               LEFT JOIN exchange_rate_coverage coverage
                 ON coverage.source_id = enabled.source_id
                AND coverage.accounting_currency = profile.accounting_currency
                AND coverage.foreign_currency = enabled.foreign_currency
               WHERE enabled.source_id = $2 AND enabled.deleted = FALSE
                 AND (coverage.status IS DISTINCT FROM 'complete'
                      OR coverage.verified_through_date < $1)
           )"#,
    )
    .bind(latest.to_sqlx())
    .bind(super::ECB_SOURCE_ID)
    .fetch_one(pool)
    .await?;

    // Publication days, not calendar days: a weekend behind is not a gap,
    // because the ECB publishes nothing on one. Counted strictly after the
    // covered date, which is itself a publication date.
    //
    // Left at zero when nothing has ever succeeded: there is no coverage to
    // measure a distance from, and `healthy` being false with no
    // `verified_through_date` already says the pipeline has never run.
    let days_behind = match verified_through_date {
        Some(covered) if covered < latest => i32::try_from(
            expected_publication_dates(covered, latest)?
                .iter()
                .filter(|date| **date > covered)
                .count(),
        )
        .unwrap_or(i32::MAX),
        _ => 0,
    };

    let batches = load_batches(pool, limit).await?;
    let import_running = batches
        .iter()
        .any(|batch| batch.status == ImportBatchStatus::Running);

    let covered_currencies = match verified_through_date {
        Some(date) => load_covered_currencies(pool, date).await?,
        None => Vec::new(),
    };

    // Coverage restated as postable basis dates. Both bounds hang off the
    // first publication day the store does *not* hold: every basis date whose
    // rule resolves to an earlier publication is covered, and that one is the
    // first that is not.
    //
    // A statement or decisive date uses the publication on or before itself,
    // so it is postable up to the day before that uncovered publication. An
    // ordinary transaction looks strictly before itself, so it gets one day
    // more -- the uncovered publication day itself still converts at the
    // previous day's rate.
    let (transactions_postable_through, statements_postable_through) = match verified_through_date {
        Some(covered) => {
            let uncovered = next_target_business_day_after(covered)?;
            let statements =
                uncovered
                    .yesterday()
                    .map_err(|_| ExchangeRateError::InvalidDateRange {
                        from: covered,
                        through: uncovered,
                    })?;
            (Some(uncovered), Some(statements))
        }
        None => (None, None),
    };

    Ok(EcbPipelineStatus {
        healthy: verified_through_date.is_some_and(|covered| covered >= latest)
            && all_enabled_currency_coverage_complete,
        verified_through_date,
        latest_verifiable_date: latest,
        days_behind,
        import_running,
        next_import_at: next_import_at()?,
        batches,
        covered_currencies,
        transactions_postable_through,
        statements_postable_through,
    })
}

async fn load_batches(
    pool: &PgPool,
    limit: i32,
) -> Result<Vec<EcbImportBatchRow>, ExchangeRateError> {
    let rows = sqlx::query(
        r#"SELECT id, status, requested_from, requested_through, endpoint,
                  started_at, completed_at, verified_through_date,
                  observation_count, inserted_observation_count, error_message
           FROM exchange_rate_import_batches
           WHERE source_id = $2
           ORDER BY started_at DESC, id DESC
           LIMIT $1"#,
    )
    .bind(i64::from(limit))
    .bind(super::ECB_SOURCE_ID)
    .fetch_all(pool)
    .await?;

    rows.into_iter()
        .map(|row| {
            Ok(EcbImportBatchRow {
                batch_id: row.try_get("id")?,
                status: row.try_get("status")?,
                requested_from: row
                    .try_get::<jiff_sqlx::Date, _>("requested_from")?
                    .to_jiff(),
                requested_through: row
                    .try_get::<jiff_sqlx::Date, _>("requested_through")?
                    .to_jiff(),
                endpoint: row.try_get("endpoint")?,
                started_at: row
                    .try_get::<jiff_sqlx::Timestamp, _>("started_at")?
                    .to_jiff(),
                completed_at: row
                    .try_get::<Option<jiff_sqlx::Timestamp>, _>("completed_at")?
                    .map(|value| value.to_jiff()),
                verified_through_date: row
                    .try_get::<Option<jiff_sqlx::Date>, _>("verified_through_date")?
                    .map(|value| value.to_jiff()),
                observation_count: row.try_get("observation_count")?,
                inserted_observation_count: row.try_get("inserted_observation_count")?,
                error_message: row.try_get("error_message")?,
            })
        })
        .collect()
}

async fn load_covered_currencies(
    pool: &PgPool,
    date: Date,
) -> Result<Vec<String>, ExchangeRateError> {
    sqlx::query_scalar::<_, String>(
        r#"SELECT DISTINCT foreign_currency
           FROM official_direct_rate_observations
           WHERE source_id = $1 AND accounting_currency = $2 AND rate_date = $3
           ORDER BY foreign_currency"#,
    )
    .bind(super::ECB_SOURCE_ID)
    .bind("EUR")
    .bind(date.to_sqlx())
    .fetch_all(pool)
    .await
    .map_err(ExchangeRateError::from)
}

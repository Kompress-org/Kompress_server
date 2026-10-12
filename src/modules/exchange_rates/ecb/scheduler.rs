use std::time::Duration;

use jiff::{Timestamp, civil::Date, tz::TimeZone};
use sqlx::PgPool;
use tokio::task::JoinHandle;

use super::{EcbImporter, ExchangeRateError};

const BRATISLAVA_TIME_ZONE: &str = "Europe/Bratislava";
const IMPORT_HOUR: i8 = 17;
const RETRY_DELAYS_SECONDS: [u64; 3] = [60, 300, 900];

pub fn latest_verifiable_date() -> Result<Date, ExchangeRateError> {
    latest_verifiable_date_at(Timestamp::now())
}

/// When the importer next wakes. Derived from the same cutoff the loop below
/// sleeps against, so a status report and the schedule can never disagree.
pub fn next_import_at() -> Result<Timestamp, ExchangeRateError> {
    let now = Timestamp::now();
    Ok(now + duration_until_next_import(now)?)
}

pub fn spawn_ecb_importer(pool: PgPool) -> Result<JoinHandle<()>, ExchangeRateError> {
    let importer = EcbImporter::new(pool.clone())?;
    Ok(tokio::spawn(async move {
        run_with_retries(&importer, &pool).await;
        loop {
            let delay = match duration_until_next_import(Timestamp::now()) {
                Ok(delay) => delay,
                Err(error) => {
                    tracing::error!(error = %error, "Failed to schedule the next ECB import");
                    Duration::from_secs(60 * 60)
                }
            };
            tokio::time::sleep(delay).await;
            run_with_retries(&importer, &pool).await;
        }
    }))
}

fn latest_verifiable_date_at(now: Timestamp) -> Result<Date, ExchangeRateError> {
    let time_zone = TimeZone::get(BRATISLAVA_TIME_ZONE)
        .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?;
    let zoned_now = now.to_zoned(time_zone.clone());
    let local_date = zoned_now.date();
    let cutoff = local_date
        .at(IMPORT_HOUR, 0, 0, 0)
        .to_zoned(time_zone)
        .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?;
    let verifiable = if zoned_now >= cutoff {
        local_date
    } else {
        local_date
            .yesterday()
            .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?
    };
    Ok(verifiable)
}

fn duration_until_next_import(now: Timestamp) -> Result<Duration, ExchangeRateError> {
    let time_zone = TimeZone::get(BRATISLAVA_TIME_ZONE)
        .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?;
    let zoned_now = now.to_zoned(time_zone.clone());
    let local_date = zoned_now.date();
    let today_cutoff = local_date
        .at(IMPORT_HOUR, 0, 0, 0)
        .to_zoned(time_zone.clone())
        .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?;
    let next = if zoned_now < today_cutoff {
        today_cutoff
    } else {
        local_date
            .tomorrow()
            .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?
            .at(IMPORT_HOUR, 0, 0, 0)
            .to_zoned(time_zone)
            .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?
    };
    Ok(next.timestamp().duration_since(now).unsigned_abs())
}

async fn run_with_retries(importer: &EcbImporter, pool: &PgPool) {
    if !module_enabled(pool).await {
        return;
    }
    match importer.sync_catch_up().await {
        Ok(outcome) => {
            tracing::info!(?outcome, "ECB reference-rate synchronization completed");
            return;
        }
        Err(error) => {
            tracing::error!(error = %error, "ECB reference-rate synchronization failed");
        }
    }

    for delay_seconds in RETRY_DELAYS_SECONDS {
        tokio::time::sleep(Duration::from_secs(delay_seconds)).await;
        if !module_enabled(pool).await {
            return;
        }
        match importer.sync_catch_up().await {
            Ok(outcome) => {
                tracing::info!(
                    ?outcome,
                    "ECB reference-rate synchronization retry completed"
                );
                return;
            }
            Err(error) => {
                tracing::error!(
                    error = %error,
                    delay_seconds,
                    "ECB reference-rate synchronization retry failed"
                );
            }
        }
    }
}

async fn module_enabled(pool: &PgPool) -> bool {
    match sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM profile_modules WHERE module_id = 'exchange_rates')",
    )
    .fetch_one(pool)
    .await
    {
        Ok(enabled) => enabled,
        Err(error) => {
            tracing::error!(error = %error, "Failed to resolve exchange-rate module selection");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use jiff::civil::date;

    use super::*;

    #[test]
    fn publication_cutoff_uses_bratislava_civil_time() {
        let before: Timestamp = "2026-07-18T14:59:59Z".parse().unwrap();
        let after: Timestamp = "2026-07-18T15:00:00Z".parse().unwrap();
        assert_eq!(
            latest_verifiable_date_at(before).unwrap(),
            date(2026, 7, 17)
        );
        assert_eq!(latest_verifiable_date_at(after).unwrap(), date(2026, 7, 18));
    }
}

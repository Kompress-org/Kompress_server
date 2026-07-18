use std::time::Duration;

use chrono::NaiveDate;
use jiff::{Timestamp, civil::Date as JiffDate, tz::TimeZone};
use sqlx::PgPool;
use tokio::task::JoinHandle;

use super::{EcbError, EcbImporter};

const BRATISLAVA_TIME_ZONE: &str = "Europe/Bratislava";
const IMPORT_HOUR: i8 = 17;
const RETRY_DELAYS_SECONDS: [u64; 3] = [60, 300, 900];

pub fn latest_verifiable_date() -> Result<NaiveDate, EcbError> {
    latest_verifiable_date_at(Timestamp::now())
}

pub fn spawn_ecb_importer(pool: PgPool) -> Result<JoinHandle<()>, EcbError> {
    let importer = EcbImporter::new(pool)?;
    Ok(tokio::spawn(async move {
        run_with_retries(&importer).await;
        loop {
            let delay = match duration_until_next_import(Timestamp::now()) {
                Ok(delay) => delay,
                Err(error) => {
                    tracing::error!(error = %error, "Failed to schedule the next ECB import");
                    Duration::from_secs(60 * 60)
                }
            };
            tokio::time::sleep(delay).await;
            run_with_retries(&importer).await;
        }
    }))
}

fn latest_verifiable_date_at(now: Timestamp) -> Result<NaiveDate, EcbError> {
    let time_zone = TimeZone::get(BRATISLAVA_TIME_ZONE)
        .map_err(|error| EcbError::Scheduling(error.to_string()))?;
    let zoned_now = now.to_zoned(time_zone.clone());
    let local_date = zoned_now.date();
    let cutoff = local_date
        .at(IMPORT_HOUR, 0, 0, 0)
        .to_zoned(time_zone)
        .map_err(|error| EcbError::Scheduling(error.to_string()))?;
    let verifiable = if zoned_now >= cutoff {
        local_date
    } else {
        local_date
            .yesterday()
            .map_err(|error| EcbError::Scheduling(error.to_string()))?
    };
    jiff_to_chrono_date(verifiable)
}

fn duration_until_next_import(now: Timestamp) -> Result<Duration, EcbError> {
    let time_zone = TimeZone::get(BRATISLAVA_TIME_ZONE)
        .map_err(|error| EcbError::Scheduling(error.to_string()))?;
    let zoned_now = now.to_zoned(time_zone.clone());
    let local_date = zoned_now.date();
    let today_cutoff = local_date
        .at(IMPORT_HOUR, 0, 0, 0)
        .to_zoned(time_zone.clone())
        .map_err(|error| EcbError::Scheduling(error.to_string()))?;
    let next = if zoned_now < today_cutoff {
        today_cutoff
    } else {
        local_date
            .tomorrow()
            .map_err(|error| EcbError::Scheduling(error.to_string()))?
            .at(IMPORT_HOUR, 0, 0, 0)
            .to_zoned(time_zone)
            .map_err(|error| EcbError::Scheduling(error.to_string()))?
    };
    Ok(next
        .timestamp()
        .duration_since(now)
        .unsigned_abs())
}

fn jiff_to_chrono_date(date: JiffDate) -> Result<NaiveDate, EcbError> {
    let month = u32::try_from(date.month())
        .map_err(|error| EcbError::Scheduling(error.to_string()))?;
    let day = u32::try_from(date.day())
        .map_err(|error| EcbError::Scheduling(error.to_string()))?;
    NaiveDate::from_ymd_opt(
        i32::from(date.year()),
        month,
        day,
    )
    .ok_or_else(|| EcbError::Scheduling(format!("Jiff produced invalid date {date}")))
}

async fn run_with_retries(importer: &EcbImporter) {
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
        match importer.sync_catch_up().await {
            Ok(outcome) => {
                tracing::info!(?outcome, "ECB reference-rate synchronization retry completed");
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publication_cutoff_uses_bratistlava_civil_time() {
        let before: Timestamp = "2026-07-18T14:59:59Z".parse().unwrap();
        let after: Timestamp = "2026-07-18T15:00:00Z".parse().unwrap();
        assert_eq!(
            latest_verifiable_date_at(before).unwrap(),
            NaiveDate::from_ymd_opt(2026, 7, 17).unwrap()
        );
        assert_eq!(
            latest_verifiable_date_at(after).unwrap(),
            NaiveDate::from_ymd_opt(2026, 7, 18).unwrap()
        );
    }
}

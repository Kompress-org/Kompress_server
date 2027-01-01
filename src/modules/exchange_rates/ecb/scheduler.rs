use std::time::Duration;

use jiff::{Timestamp, civil::Date, tz::TimeZone};
use sqlx::PgPool;
use sqlx::postgres::{PgListener, PgPoolOptions};
use tokio::{sync::Notify, task::JoinHandle};

use super::{EcbImporter, ExchangeRateError};
use crate::modules::exchange_rates::application::settings::RATES_REQUESTED;

const BRATISLAVA_TIME_ZONE: &str = "Europe/Bratislava";
const IMPORT_HOUR: i8 = 17;
const RETRY_DELAYS_SECONDS: [u64; 3] = [60, 300, 900];
const RECONNECT_DELAY: Duration = Duration::from_secs(5);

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
        let requested = Notify::new();
        tokio::join!(listen(&pool, &requested), import(&importer, &pool, &requested));
    }))
}

async fn import(importer: &EcbImporter, pool: &PgPool, requested: &Notify) {
    run_with_retries(importer, pool).await;
    loop {
        let delay = match duration_until_next_import(Timestamp::now()) {
            Ok(delay) => delay,
            Err(error) => {
                tracing::error!(error = %error, "Failed to schedule the next ECB import");
                Duration::from_secs(60 * 60)
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = requested.notified() => {}
        }
        run_with_retries(importer, pool).await;
    }
}

/// Wakes the importer when a currency is added or the module is switched on.
/// A new connection counts as a request too, because a notice may have been
/// missed before it. An import with nothing to do ends at once.
async fn listen(pool: &PgPool, requested: &Notify) {
    // LISTEN holds a connection for its lifetime, so it stays out of the application pool.
    let connections = PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy_with((*pool.connect_options()).clone());
    loop {
        if let Err(error) = forward_requests(&connections, requested).await {
            tracing::warn!(%error, "ECB importer lost its database notices; reconnecting");
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

async fn forward_requests(connections: &PgPool, requested: &Notify) -> Result<(), sqlx::Error> {
    let mut listener = PgListener::connect_with(connections).await?;
    listener.listen(RATES_REQUESTED).await?;
    loop {
        requested.notify_one();
        listener.try_recv().await?;
    }
}

fn latest_verifiable_date_at(now: Timestamp) -> Result<Date, ExchangeRateError> {
    let time_zone = TimeZone::get(BRATISLAVA_TIME_ZONE)
        .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?;
    let zoned_now = now.to_zoned_datetime(time_zone.clone());
    let local_date = zoned_now.date();
    let cutoff = local_date
        .at(IMPORT_HOUR, 0, 0, 0)
        .to_zoned_datetime(time_zone)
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
    let zoned_now = now.to_zoned_datetime(time_zone.clone());
    let local_date = zoned_now.date();
    let today_cutoff = local_date
        .at(IMPORT_HOUR, 0, 0, 0)
        .to_zoned_datetime(time_zone.clone())
        .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?;
    let next = if zoned_now < today_cutoff {
        today_cutoff
    } else {
        local_date
            .tomorrow()
            .map_err(|error| ExchangeRateError::Scheduling(error.to_string()))?
            .at(IMPORT_HOUR, 0, 0, 0)
            .to_zoned_datetime(time_zone)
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
    match crate::catalog::repo::profile_modules::any_profile_selects(pool, "exchange_rates").await {
        Ok(enabled) => enabled,
        Err(error) => {
            tracing::error!(error = %error, "Failed to resolve exchange-rate module selection");
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use common::proto::kompress::table_definition::{
        ModuleScope, SetModuleConfigurationRequest, module_scope,
    };
    use jiff::civil::date;

    use super::*;
    use crate::capabilities::runtime::configuration::set_configuration;
    use crate::modules::exchange_rates::application::settings::ensure_coverage_requested;

    #[sqlx::test(migrations = false)]
    async fn an_enabled_module_and_an_added_currency_wake_the_importer(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        sqlx::query("INSERT INTO schemas (name) VALUES ('books')").execute(&pool).await.unwrap();
        let requested = Notify::new();
        let woken = async |limit| tokio::time::timeout(limit, requested.notified()).await.is_ok();
        let soon = Duration::from_secs(10);
        let checks = async {
            assert!(woken(soon).await, "connecting looks for requests missed before it");

            let db = crate::db::DatabaseContext::uncached(pool.clone());
            set_configuration(&db, SetModuleConfigurationRequest {
                scope: Some(ModuleScope { target: Some(module_scope::Target::ProfileName("books".into())) }),
                enabled_modules: vec!["exchange_rates".into()],
                ..Default::default()
            }).await.unwrap();
            assert!(woken(soon).await, "switching the module on");

            let mut tx = pool.begin().await.unwrap();
            ensure_coverage_requested(&mut tx, "ecb", "EUR", "USD").await.unwrap();
            assert!(!woken(Duration::from_millis(300)).await, "nothing is asked for before the commit");
            tx.commit().await.unwrap();
            assert!(woken(soon).await, "adding a currency");
        };
        tokio::select! {
            _ = listen(&pool, &requested) => unreachable!(),
            _ = checks => {}
        }
    }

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

    /// Clocks go forward in the night to 29 March 2026 and back in the night to
    /// 25 October 2026. The import stays at 17:00 in Bratislava.
    #[test]
    fn the_next_import_keeps_its_hour_over_a_clock_change() {
        for (now, next) in [
            ("2026-03-28T15:59:59Z", "2026-03-28T16:00:00Z"),
            ("2026-03-28T16:00:00Z", "2026-03-29T15:00:00Z"),
            ("2026-10-24T15:00:00Z", "2026-10-25T16:00:00Z"),
        ] {
            let now: Timestamp = now.parse().unwrap();
            let wait = duration_until_next_import(now).unwrap();
            assert_eq!((now + wait).to_string(), next);
        }
    }
}

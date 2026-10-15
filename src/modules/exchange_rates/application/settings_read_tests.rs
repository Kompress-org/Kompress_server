use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use common::proto::komp_ac::exchange_rates::{
    ProfileCurrencySource, ProfileExchangeRateSettings, ProfileForeignCurrency,
};
use sqlx::{ConnectOptions, PgPool};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::prelude::*;

use super::settings_read::{get_profile_settings, profile_currency};

async fn setup(pool: &PgPool) {
    crate::db::MIGRATOR.run(pool).await.unwrap();
    crate::db::migrate_modules(pool, &["exchange_rates".into()])
        .await
        .unwrap();
}

async fn profile(pool: &PgPool, name: &str, currency: Option<&str>, enabled: bool) -> i64 {
    let id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO schemas (name, accounting_currency) VALUES ($1, $2) RETURNING id",
    )
    .bind(name)
    .bind(currency)
    .fetch_one(pool)
    .await
    .unwrap();
    if enabled {
        sqlx::query(
            "INSERT INTO profile_modules (scope_name, module_id) VALUES ($1, 'exchange_rates')",
        )
        .bind(name)
        .execute(pool)
        .await
        .unwrap();
    }
    id
}

fn source(id: &str, dates: Option<(&str, &str)>) -> ProfileCurrencySource {
    ProfileCurrencySource {
        source_id: id.into(),
        coverage_complete: dates.is_some(),
        verified_from_date: dates.map(|(from, _)| from.into()),
        verified_through_date: dates.map(|(_, through)| through.into()),
    }
}

#[sqlx::test(migrations = false)]
async fn settings_preserve_order_defaults_coverage_and_profile_isolation(pool: PgPool) {
    setup(&pool).await;
    let books = profile(&pool, "books", Some("EUR"), true).await;
    let other = profile(&pool, "other", Some("GBP"), true).await;
    sqlx::query(
        "INSERT INTO profile_enabled_rate_sources (schema_id, source_id)
         VALUES ($1, 'zulu'), ($1, 'unused'), ($1, 'alpha'), ($2, 'other')",
    )
    .bind(books)
    .bind(other)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO profile_foreign_currency_sources (schema_id, foreign_currency, source_id)
         VALUES ($1, 'USD', 'zulu'), ($1, 'JPY', 'alpha'), ($1, 'USD', 'alpha'),
                ($1, 'CHF', 'alpha'), ($2, 'USD', 'other')",
    )
    .bind(books)
    .bind(other)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO profile_foreign_currency_source_defaults
             (schema_id, foreign_currency, source_id, selected_at)
         VALUES ($1, 'USD', 'alpha', '2026-09-08T00:00:00Z'),
                ($1, 'CHF', 'alpha', '2026-09-08T00:00:00Z'),
                ($2, 'USD', 'other', '2026-09-08T00:00:00Z')",
    )
    .bind(books)
    .bind(other)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO profile_foreign_currency_source_defaults
             (schema_id, foreign_currency, source_id, selected_at)
         VALUES ($1, 'USD', 'zulu', '2026-01-01T00:00:00Z')",
    )
    .bind(books)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO exchange_rate_coverage
             (source_id, accounting_currency, foreign_currency, status,
              verified_from_date, verified_through_date, completed_at)
         VALUES ('alpha', 'EUR', 'CHF', 'complete', '2026-01-02', '2026-09-04', NOW()),
                ('zulu', 'EUR', 'USD', 'complete', '2025-01-02', '2026-09-07', NOW()),
                ('alpha', 'GBP', 'JPY', 'complete', '2020-01-02', '2026-09-07', NOW()),
                ('alpha', 'EUR', 'USD', 'pending', NULL, NULL, NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();

    let expected = ProfileExchangeRateSettings {
        profile_name: "books".into(),
        accounting_currency: "EUR".into(),
        enabled_source_ids: vec!["alpha".into(), "unused".into(), "zulu".into()],
        foreign_currencies: vec![
            ProfileForeignCurrency {
                currency: "CHF".into(),
                default_source_id: "alpha".into(),
                sources: vec![source("alpha", Some(("2026-01-02", "2026-09-04")))],
            },
            ProfileForeignCurrency {
                currency: "JPY".into(),
                default_source_id: String::new(),
                sources: vec![source("alpha", None)],
            },
            ProfileForeignCurrency {
                currency: "USD".into(),
                default_source_id: "zulu".into(),
                sources: vec![
                    source("alpha", None),
                    source("zulu", Some(("2025-01-02", "2026-09-07"))),
                ],
            },
        ],
    };
    assert_eq!(
        get_profile_settings(&pool, "books").await.unwrap(),
        expected
    );
    assert_eq!(
        profile_currency(&pool, "books", "USD").await.unwrap(),
        expected.foreign_currencies[2]
    );
    assert_eq!(
        profile_currency(&pool, "books", "CAD").await.unwrap(),
        ProfileForeignCurrency {
            currency: "CAD".into(),
            default_source_id: String::new(),
            sources: Vec::new(),
        }
    );
    let other = get_profile_settings(&pool, "other").await.unwrap();
    assert_eq!(other.accounting_currency, "GBP");
    assert_eq!(
        other.foreign_currencies,
        vec![ProfileForeignCurrency {
            currency: "USD".into(),
            default_source_id: "other".into(),
            sources: vec![source("other", None)],
        }]
    );
}

#[sqlx::test(migrations = false)]
async fn settings_preserve_empty_profiles_and_error_precedence(pool: PgPool) {
    setup(&pool).await;
    let empty = profile(&pool, "empty", Some("EUR"), true).await;
    profile(&pool, "no_sources", Some("EUR"), true).await;
    profile(&pool, "disabled", Some("EUR"), false).await;
    profile(&pool, "no_currency", None, true).await;
    sqlx::query(
        "INSERT INTO profile_enabled_rate_sources (schema_id, source_id) VALUES ($1, 'alpha')",
    )
    .bind(empty)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        get_profile_settings(&pool, "empty").await.unwrap(),
        ProfileExchangeRateSettings {
            profile_name: "empty".into(),
            accounting_currency: "EUR".into(),
            enabled_source_ids: vec!["alpha".into()],
            foreign_currencies: Vec::new(),
        }
    );
    assert_eq!(
        get_profile_settings(&pool, "no_sources").await.unwrap(),
        ProfileExchangeRateSettings {
            profile_name: "no_sources".into(),
            accounting_currency: "EUR".into(),
            enabled_source_ids: Vec::new(),
            foreign_currencies: Vec::new(),
        }
    );
    for name in ["disabled", "missing"] {
        let error = get_profile_settings(&pool, name).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            format!("Module 'exchange_rates' is not enabled for '{name}'")
        );
    }
    let error = get_profile_settings(&pool, "no_currency")
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    assert_eq!(error.message(), "Profile 'no_currency' does not exist");
    sqlx::query("INSERT INTO module_defaults (module_id) VALUES ('exchange_rates')")
        .execute(&pool)
        .await
        .unwrap();
    let error = get_profile_settings(&pool, "missing").await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "Module 'exchange_rates' is not enabled for 'missing'"
    );
}

#[derive(Clone, Default)]
struct CurrencyQueries(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CurrencyQueries {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn max_level_hint(&self) -> Option<tracing::metadata::LevelFilter> {
        Some(tracing::metadata::LevelFilter::TRACE)
    }

    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() != "sqlx::query" {
            return;
        }
        #[derive(Default)]
        struct Statement(String);
        impl tracing::field::Visit for Statement {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                if field.name() == "db.statement" {
                    self.0 = value.into();
                }
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "db.statement" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut statement = Statement::default();
        event.record(&mut statement);
        if statement.0.contains("profile_foreign_currency_sources") {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[sqlx::test(migrations = false)]
async fn currency_query_count_is_constant_as_the_profile_grows(pool: PgPool) {
    setup(&pool).await;
    let books = profile(&pool, "books", Some("EUR"), true).await;
    sqlx::query(
        "INSERT INTO profile_enabled_rate_sources (schema_id, source_id) VALUES ($1, 'alpha')",
    )
    .bind(books)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO profile_foreign_currency_sources (schema_id, foreign_currency, source_id)
         VALUES ($1, 'USD', 'alpha')",
    )
    .bind(books)
    .execute(&pool)
    .await
    .unwrap();
    let options = pool
        .connect_options()
        .as_ref()
        .clone()
        .log_statements("debug".parse().unwrap());
    let measured_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    let queries = CurrencyQueries::default();
    let subscriber = tracing::Dispatch::new(tracing_subscriber::registry().with(queries.clone()));
    for expected_count in [1, 21] {
        if expected_count > 1 {
            sqlx::query(
                "INSERT INTO profile_foreign_currency_sources (schema_id, foreign_currency, source_id)
                 SELECT $1, currency, 'alpha' FROM unnest(ARRAY[
                     'AUD', 'CAD', 'CHF', 'CNY', 'CZK', 'DKK', 'GBP', 'HKD', 'HUF', 'IDR',
                     'ILS', 'INR', 'ISK', 'JPY', 'KRW', 'MXN', 'MYR', 'NOK', 'NZD', 'PLN'
                 ]) AS currency",
            ).bind(books).execute(&pool).await.unwrap();
        }
        queries.0.store(0, Ordering::Relaxed);
        let settings = get_profile_settings(&measured_pool, "books")
            .with_subscriber(subscriber.clone())
            .await
            .unwrap();
        assert_eq!(settings.foreign_currencies.len(), expected_count);
        assert_eq!(
            queries.0.load(Ordering::Relaxed),
            1,
            "Currency reads must not grow with the number of currencies"
        );
    }
    measured_pool.close().await;
}

use common::proto::kompress::exchange_rates::{
    ProfileCurrencySource, ProfileExchangeRateSettings, ProfileForeignCurrency,
};
use sqlx::PgPool;

use super::settings_read::get_profile_settings;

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
        "INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default)
         VALUES ($1, 'USD', 'zulu', TRUE), ($1, 'JPY', 'alpha', TRUE), ($1, 'USD', 'alpha', FALSE),
                ($1, 'CHF', 'alpha', TRUE), ($2, 'USD', 'other', TRUE)",
    )
    .bind(books)
    .bind(other)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rate_sources
             (schema_id, foreign_currency, source_id, is_default, deleted)
         VALUES ($1, 'USD', 'removed', FALSE, TRUE), ($1, 'GBP', 'removed', TRUE, TRUE)",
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
        enabled_source_ids: vec!["alpha".into(), "zulu".into()],
        foreign_currencies: vec![
            ProfileForeignCurrency {
                currency: "CHF".into(),
                default_source_id: "alpha".into(),
                sources: vec![source("alpha", Some(("2026-01-02", "2026-09-04")))],
            },
            ProfileForeignCurrency {
                currency: "JPY".into(),
                default_source_id: "alpha".into(),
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
    profile(&pool, "no_sources", Some("EUR"), true).await;
    profile(&pool, "disabled", Some("EUR"), false).await;
    profile(&pool, "no_currency", None, true).await;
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

#[sqlx::test(migrations = false)]
async fn currency_query_count_is_constant_as_the_profile_grows(pool: PgPool) {
    setup(&pool).await;
    let books = profile(&pool, "books", Some("EUR"), true).await;
    sqlx::query(
        "INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default)
         VALUES ($1, 'USD', 'alpha', TRUE)",
    )
    .bind(books)
    .execute(&pool)
    .await
    .unwrap();
    // Prepared statement counters are local to the connection that ran the queries.
    let options = pool.connect_options().as_ref().clone().statement_cache_capacity(100);
    let measured_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .idle_timeout(None)
        .max_lifetime(None)
        .connect_with(options)
        .await
        .unwrap();
    let mut previous_count = 0;
    for expected_count in [1, 21] {
        if expected_count > 1 {
            sqlx::query(
                "INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default)
                 SELECT $1, currency, 'alpha', TRUE FROM unnest(ARRAY[
                     'AUD', 'CAD', 'CHF', 'CNY', 'CZK', 'DKK', 'GBP', 'HKD', 'HUF', 'IDR',
                     'ILS', 'INR', 'ISK', 'JPY', 'KRW', 'MXN', 'MYR', 'NOK', 'NZD', 'PLN'
                 ]) AS currency",
            ).bind(books).execute(&pool).await.unwrap();
        }
        let settings = get_profile_settings(&measured_pool, "books").await.unwrap();
        assert_eq!(settings.foreign_currencies.len(), expected_count);
        let count = sqlx::query_scalar::<_, i64>(
            "SELECT COALESCE(SUM(generic_plans + custom_plans), 0)::bigint
             FROM pg_prepared_statements WHERE strpos(statement, $1) > 0",
        )
        .bind("rate_sources")
        .fetch_one(&measured_pool)
        .await
        .unwrap();
        assert_eq!(
            count - previous_count,
            2,
            "Currency reads must not grow with the number of currencies"
        );
        previous_count = count;
    }
    measured_pool.close().await;
}

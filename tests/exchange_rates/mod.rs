use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource, PreviewDirectConversionRequest,
};
use jiff::civil::Date;
use server::modules::exchange_rates::{
    CurrencyCode, DirectConversionContext, DirectRateRequest, DirectRateSource, ExchangeRateError,
    OfficialRateObservation, install_sources, preview_direct_conversion,
};
use sqlx::PgConnection;

use crate::common::{setup_isolated_db, test_profile_name};

struct MonthlyRareCurrencySource;
static MONTHLY_SOURCE: MonthlyRareCurrencySource = MonthlyRareCurrencySource;
static MONTHLY_SOURCES: [&'static dyn DirectRateSource; 1] = [&MONTHLY_SOURCE];

#[tonic::async_trait]
impl DirectRateSource for MonthlyRareCurrencySource {
    fn id(&self) -> &'static str {
        "monthly-test"
    }

    fn supports_pair(
        &self,
        accounting_currency: CurrencyCode,
        foreign_currency: CurrencyCode,
    ) -> bool {
        accounting_currency.code() == "EUR" && matches!(foreign_currency.code(), "USD" | "XOF")
    }

    fn required_rate_date(
        &self,
        context: DirectConversionContext,
    ) -> Result<Date, ExchangeRateError> {
        Ok(context.conversion_basis_date())
    }

    async fn resolve_official(
        &self,
        _connection: &mut PgConnection,
        _request: DirectRateRequest,
    ) -> Result<OfficialRateObservation, ExchangeRateError> {
        Err(ExchangeRateError::ProviderData(
            "monthly test source has no fixture observation".to_string(),
        ))
    }

    async fn validate_official(
        &self,
        _connection: &mut PgConnection,
        _observation: &OfficialRateObservation,
        _context: DirectConversionContext,
    ) -> Result<(), ExchangeRateError> {
        Ok(())
    }
}

#[tokio::test]
async fn profile_keeps_multiple_sources_and_append_only_default_history() {
    let pool = setup_isolated_db().await;
    install_sources(&MONTHLY_SOURCES).unwrap();
    let profile_name = test_profile_name(&pool).await;

    server::modules::exchange_rates::application::settings::add_currency_source(
        &pool,
        &profile_name,
        "USD",
        "monthly-test",
        false,
    )
    .await
    .unwrap();
    server::modules::exchange_rates::application::settings::add_currency_source(
        &pool,
        &profile_name,
        "XOF",
        "monthly-test",
        false,
    )
    .await
    .unwrap();

    let settings =
        server::modules::exchange_rates::application::settings_read::get_profile_settings(
            &pool,
            &profile_name,
        )
        .await
        .unwrap();
    assert_eq!(settings.enabled_source_ids, ["ecb", "monthly-test"]);
    let usd = settings
        .foreign_currencies
        .iter()
        .find(|item| item.currency == "USD")
        .unwrap();
    assert_eq!(usd.default_source_id, "ecb");
    assert_eq!(
        usd.sources
            .iter()
            .map(|source| source.source_id.as_str())
            .collect::<Vec<_>>(),
        ["ecb", "monthly-test"]
    );
    let xof = settings
        .foreign_currencies
        .iter()
        .find(|item| item.currency == "XOF")
        .unwrap();
    assert_eq!(xof.default_source_id, "monthly-test");

    server::modules::exchange_rates::application::settings::add_currency_source(
        &pool,
        &profile_name,
        "USD",
        "monthly-test",
        true,
    )
    .await
    .unwrap();
    let selected = sqlx::query_scalar::<_, String>(
        r#"SELECT source_id FROM profile_foreign_currency_source_defaults defaults
           JOIN schemas profile ON profile.id = defaults.schema_id
           WHERE profile.name = $1 AND foreign_currency = 'USD'
           ORDER BY defaults.id"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(selected, ["ecb", "monthly-test"]);
}

#[tokio::test]
async fn non_default_source_override_requires_an_audited_reason() {
    let pool = setup_isolated_db().await;
    install_sources(&MONTHLY_SOURCES).unwrap();
    let profile_name = test_profile_name(&pool).await;
    server::modules::exchange_rates::application::settings::add_currency_source(
        &pool,
        &profile_name,
        "USD",
        "monthly-test",
        false,
    )
    .await
    .unwrap();

    let error = preview_direct_conversion(
        &pool,
        PreviewDirectConversionRequest {
            profile_name,
            original_amount: "100".to_string(),
            original_currency: "USD".to_string(),
            conversion_basis_date: "2026-08-20".to_string(),
            exchange_rate_selection: Some(ExchangeRateSelection {
                date_rule: ExchangeRateDateRule::PreviousPublication as i32,
                source: ExchangeRateSource::Official as i32,
                specific_rate_date: None,
                manual_foreign_units: None,
                reason: String::new(),
                rate_source_id: Some("monthly-test".to_string()),
            }),
        },
    )
    .await
    .unwrap_err();
    assert!(error.message().contains("requires a reason"), "{error}");
}

#[tokio::test]
async fn direct_configuration_deletion_is_blocked_but_profile_cascade_is_allowed() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("cascade_{}", uuid::Uuid::new_v4().simple());
    let schema_id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO schemas (name, accounting_currency) VALUES ($1, 'EUR') RETURNING id",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO profile_enabled_rate_sources (schema_id, source_id) VALUES ($1, 'ecb')",
    )
    .bind(schema_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO profile_foreign_currency_sources
           (schema_id, foreign_currency, source_id) VALUES ($1, 'USD', 'ecb')"#,
    )
    .bind(schema_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO profile_foreign_currency_source_defaults
           (schema_id, foreign_currency, source_id) VALUES ($1, 'USD', 'ecb')"#,
    )
    .bind(schema_id)
    .execute(&pool)
    .await
    .unwrap();

    let direct_delete = sqlx::query(
        "DELETE FROM profile_enabled_rate_sources WHERE schema_id = $1 AND source_id = 'ecb'",
    )
    .bind(schema_id)
    .execute(&pool)
    .await
    .unwrap_err();
    assert!(
        direct_delete
            .to_string()
            .contains("exchange-rate configuration is append-only")
    );

    let deleted = sqlx::query("DELETE FROM schemas WHERE id = $1")
        .bind(schema_id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(deleted.rows_affected(), 1);
    let remaining = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM profile_enabled_rate_sources WHERE schema_id = $1",
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(remaining, 0);
}

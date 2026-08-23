use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource, PreviewDirectConversionRequest,
};
use jiff::civil::Date;
use server::exchange_rates::{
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

    server::exchange_rates::settings::add_currency_source(
        &pool,
        &profile_name,
        "USD",
        "monthly-test",
        false,
    )
    .await
    .unwrap();
    server::exchange_rates::settings::add_currency_source(
        &pool,
        &profile_name,
        "XOF",
        "monthly-test",
        false,
    )
    .await
    .unwrap();

    let settings = server::exchange_rates::settings::get_profile_settings(&pool, &profile_name)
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

    server::exchange_rates::settings::add_currency_source(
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
    server::exchange_rates::settings::add_currency_source(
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

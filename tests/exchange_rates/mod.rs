
use common::proto::kompress::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource, PreviewDirectConversionRequest,
};
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use jiff::civil::Date;
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use server::db::DatabaseContext;
use server::modules::exchange_rates::{
    CurrencyCode, DirectConversionContext, DirectRateRequest, DirectRateSource, ExchangeRateError,
    OfficialRateObservation, install_sources, preview_direct_conversion,
};
use server::tables_data::{delete_table_data, post_table_data, put_table_data};
use sqlx::PgConnection;
use std::collections::HashMap;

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

async fn post_source(
    pool: &DatabaseContext,
    profile: &str,
    currency: &str,
    source: &str,
    is_default: Option<bool>,
) -> Result<i64, tonic::Status> {
    let mut data = HashMap::from([
        ("foreign_currency".to_string(), text(currency)),
        ("source_id".to_string(), text(source)),
    ]);
    if let Some(is_default) = is_default {
        data.insert("is_default".into(), flag(is_default));
    }
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    Ok(post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: profile.into(),
            table_name: "rate_sources".into(),
            data: common::cell_input::value_writes(data),
        },
        &indexer,
    )
    .await?
    .inserted_id)
}

async fn revision(pool: &DatabaseContext, id: i64) -> i64 {
    sqlx::query_scalar("SELECT row_revision FROM rate_sources WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn make_default(
    pool: &DatabaseContext,
    profile: &str,
    id: i64,
) -> Result<(), tonic::Status> {
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    put_table_data(
        pool,
        PutTableDataRequest {
            profile_name: profile.into(),
            table_name: "rate_sources".into(),
            id,
            data: common::cell_input::value_writes([("is_default".to_string(), flag(true))]),
            expected_revision: revision(pool, id).await,
        },
        &indexer,
    )
    .await
    .map(|_| ())
}

async fn delete_source(
    pool: &DatabaseContext,
    profile: &str,
    id: i64,
) -> Result<(), tonic::Status> {
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    delete_table_data(
        pool,
        DeleteTableDataRequest {
            profile_name: profile.into(),
            table_name: "rate_sources".into(),
            record_id: id,
            expected_revision: revision(pool, id).await,
        },
        &indexer,
        None,
    )
    .await
    .map(|_| ())
}

async fn source_id(pool: &DatabaseContext, profile: &str, currency: &str, source: &str) -> i64 {
    sqlx::query_scalar(
        r#"SELECT binding.id FROM rate_sources binding
           JOIN schemas profile ON profile.id = binding.schema_id
           WHERE profile.name = $1 AND binding.foreign_currency = $2
             AND binding.source_id = $3 AND binding.deleted = FALSE"#,
    )
    .bind(profile)
    .bind(currency)
    .bind(source)
    .fetch_one(pool)
    .await
    .unwrap()
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.into())),
    }
}

fn flag(value: bool) -> Value {
    Value {
        kind: Some(Kind::Boolean(value)),
    }
}

async fn default_source(pool: &DatabaseContext, profile: &str, currency: &str) -> String {
    server::modules::exchange_rates::application::settings_read::get_profile_settings(pool, profile)
        .await
        .unwrap()
        .foreign_currencies
        .into_iter()
        .find(|item| item.currency == currency)
        .unwrap()
        .default_source_id
}

#[tokio::test]
async fn profile_sources_are_editable_records_with_one_default_per_currency() {
    let pool = setup_isolated_db().await;
    install_sources(&MONTHLY_SOURCES).unwrap();
    let profile_name = test_profile_name(&pool).await;

    let usd_monthly = post_source(&pool, &profile_name, "USD", "monthly-test", None)
        .await
        .unwrap();
    let xof_monthly = post_source(&pool, &profile_name, "XOF", "monthly-test", Some(false))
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
    assert_eq!(
        default_source(&pool, &profile_name, "XOF").await,
        "monthly-test"
    );

    make_default(&pool, &profile_name, usd_monthly).await.unwrap();
    assert_eq!(
        default_source(&pool, &profile_name, "USD").await,
        "monthly-test"
    );
    assert_eq!(
        delete_source(&pool, &profile_name, usd_monthly)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        post_source(&pool, &profile_name, "USD", "monthly-test", None)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
    for (currency, source) in [("GBP", "monthly-test"), ("USD", "missing"), ("EUR", "ecb")] {
        assert_eq!(
            post_source(&pool, &profile_name, currency, source, None)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument,
            "{currency}/{source}"
        );
    }

    let usd_ecb = source_id(&pool, &profile_name, "USD", "ecb").await;
    make_default(&pool, &profile_name, usd_ecb).await.unwrap();
    delete_source(&pool, &profile_name, usd_monthly).await.unwrap();
    delete_source(&pool, &profile_name, xof_monthly).await.unwrap();
    let settings =
        server::modules::exchange_rates::application::settings_read::get_profile_settings(
            &pool,
            &profile_name,
        )
        .await
        .unwrap();
    assert_eq!(settings.enabled_source_ids, ["ecb"]);
    assert!(
        settings
            .foreign_currencies
            .iter()
            .all(|item| item.currency != "XOF")
    );
    assert_eq!(default_source(&pool, &profile_name, "USD").await, "ecb");
}

#[tokio::test]
async fn non_default_source_override_requires_an_audited_reason() {
    let pool = setup_isolated_db().await;
    install_sources(&MONTHLY_SOURCES).unwrap();
    let profile_name = test_profile_name(&pool).await;
    post_source(&pool, &profile_name, "USD", "monthly-test", None)
        .await
        .unwrap();

    let error = preview_direct_conversion(
        &pool,
        PreviewDirectConversionRequest {
            target_currency: None,
            profile_name,
            original: Some(common::proto::kompress::common::Money { amount: "100".to_string(), currency: "USD".to_string() }),
            conversion_basis_date: "2026-08-20".to_string(),
            exchange_rate_selection: Some(ExchangeRateSelection {
                date_rule: ExchangeRateDateRule::PreviousPublication as i32,
                source: ExchangeRateSource::Official as i32,
                specific_rate_date: None,
                custom_rate_record_id: None,
                custom_rate_version: None,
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
async fn active_sources_are_unique_and_profile_cascade_removes_them() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("cascade_{}", uuid::Uuid::new_v4().simple());
    let schema_id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO schemas (name, accounting_currency) VALUES ($1, 'EUR') RETURNING id",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    let insert = |is_default: bool, deleted: bool| {
        sqlx::query(
            r#"INSERT INTO rate_sources
               (schema_id, foreign_currency, source_id, is_default, deleted)
               VALUES ($1, 'USD', 'ecb', $2, $3)"#,
        )
        .bind(schema_id)
        .bind(is_default)
        .bind(deleted)
    };
    insert(true, false).execute(&pool).await.unwrap();
    insert(true, true).execute(&pool).await.unwrap();
    let duplicate = insert(false, false).execute(&pool).await.unwrap_err();
    assert!(
        duplicate
            .to_string()
            .contains("currency_rate_sources_active_source")
    );

    let deleted = sqlx::query("DELETE FROM schemas WHERE id = $1")
        .bind(schema_id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(deleted.rows_affected(), 1);
    let remaining = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM rate_sources WHERE schema_id = $1",
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(remaining, 0);
}

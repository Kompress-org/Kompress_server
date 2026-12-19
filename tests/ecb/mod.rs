use server::currency_conversion::{
    self, ConversionContext, ConversionRequest, ConversionTarget, RecordReference,
};
use server::db::DatabaseContext;
use server::modules::exchange_rates::preview_direct_conversion;
mod custom_rate_test;

use common::proto::kompress::exchange_rates::{
    ListConversionEvidenceRequest, PreviewDirectConversionRequest,
};
use jiff::civil::{Date, date};
use jiff_sqlx::ToSqlx;
use rust_decimal_macros::dec;
use server::modules::exchange_rates::ecb::{
    ECB_DATA_ENDPOINT, ecb_pipeline_status, observation_on as ecb_observation_on, parse_ecb_csv,
    required_publication_date,
};
use server::modules::exchange_rates::list_conversion_evidence;
use server::modules::exchange_rates::{
    CurrencyCode, DirectConversion, DirectConversionContext, ExchangeRateError,
    OfficialRateObservation, convert_official,
};
use sha2::{Digest, Sha256};
use sqlx::Row;

use crate::common::{provision_accounting, setup_isolated_db, test_profile_name};

fn currency(code: &str) -> CurrencyCode {
    CurrencyCode::from_user_input(code).unwrap()
}

/// The ECB observation an ordinary transaction on `transaction_date` is entitled to.
async fn ordinary_rate(
    pool: &DatabaseContext,
    transaction_date: Date,
    currency: CurrencyCode,
) -> Result<OfficialRateObservation, ExchangeRateError> {
    let context = DirectConversionContext::OrdinaryTransaction { transaction_date };
    ecb_observation_on(
        pool,
        required_publication_date(context)?,
        currency,
        transaction_date,
    )
    .await
}

/// The ECB observation a statement drawn up on `statement_date` is entitled to.
async fn statement_rate(
    pool: &DatabaseContext,
    statement_date: Date,
    currency: CurrencyCode,
) -> Result<OfficialRateObservation, ExchangeRateError> {
    let context = DirectConversionContext::FinancialStatement { statement_date };
    ecb_observation_on(
        pool,
        required_publication_date(context)?,
        currency,
        statement_date,
    )
    .await
}

async fn convert_to_eur(
    pool: &DatabaseContext,
    money: server::column_types::IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    convert_official(pool, "ecb", currency("EUR"), money, context).await
}

fn assert_ecb_immutability_error(error: sqlx::Error) {
    let code = error
        .as_database_error()
        .and_then(|database_error| database_error.code())
        .map(|code| code.into_owned());
    assert_eq!(code.as_deref(), Some("55000"));
}

#[tokio::test]
#[ignore = "calls the live ECB data API"]
async fn live_ecb_response_matches_the_import_contract() {
    let rate_date = date(2025, 1, 2);
    let response = reqwest::Client::new()
        .get(ECB_DATA_ENDPOINT)
        .query(&[
            ("startPeriod", rate_date.to_string()),
            ("endPeriod", rate_date.to_string()),
            ("format", "csvdata".to_string()),
            ("detail", "dataonly".to_string()),
        ])
        .send()
        .await
        .expect("ECB data request must succeed")
        .error_for_status()
        .expect("ECB data request must return a success status");
    let payload = response
        .bytes()
        .await
        .expect("ECB response body must be readable");
    let parsed = parse_ecb_csv(&payload, rate_date, rate_date)
        .expect("live ECB CSV must satisfy the importer contract");

    assert_eq!(
        parsed.source_payload_hash,
        format!("{:x}", Sha256::digest(&payload))
    );
    assert!(parsed.observations.len() >= 20);
    assert!(
        parsed
            .observations
            .iter()
            .all(|observation| observation.rate_date == rate_date
                && observation.units_per_eur > rust_decimal::Decimal::ZERO)
    );
}

async fn import_observations(
    pool: &DatabaseContext,
    from: Date,
    through: Date,
    payload_marker: char,
    observations: &[(Date, &str, rust_decimal::Decimal)],
) {
    let payload_hash = payload_marker.to_string().repeat(64);
    let mut transaction = pool.begin().await.unwrap();
    let batch_id = sqlx::query(
        r#"INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
           VALUES ('ecb', $1, $2, 'test')
           RETURNING id"#,
    )
    .bind(from.to_sqlx())
    .bind(through.to_sqlx())
    .fetch_one(&mut *transaction)
    .await
    .unwrap()
    .get::<i64, _>("id");

    for (index, (rate_date, currency, units_per_eur)) in observations.iter().enumerate() {
        let observation_hash = format!("{index:064x}");
        sqlx::query(
            r#"INSERT INTO official_rates (
                   source_id, rate_date, accounting_currency, accounting_units,
                   foreign_currency, foreign_units, source_record_key,
                   source_payload_hash, observation_hash, import_batch_id
               )
               VALUES ('ecb', $1, 'EUR', 1, $2, $3, $1::TEXT || ':' || $2, $4, $5, $6)"#,
        )
        .bind(rate_date.to_sqlx())
        .bind(currency)
        .bind(units_per_eur)
        .bind(&payload_hash)
        .bind(observation_hash)
        .bind(batch_id)
        .execute(&mut *transaction)
        .await
        .unwrap();
    }

    sqlx::query(
        r#"UPDATE rate_imports
           SET status = 'succeeded',
               completed_at = CURRENT_TIMESTAMP,
               verified_through_date = requested_through,
               source_payload_hash = $2,
               observation_count = $3,
               inserted_observation_count = $3
           WHERE id = $1"#,
    )
    .bind(batch_id)
    .bind(payload_hash)
    .bind(i32::try_from(observations.len()).unwrap())
    .execute(&mut *transaction)
    .await
    .unwrap();
    transaction.commit().await.unwrap();
}

/// The dashboard tells a reader which dates they may post. That promise is
/// only worth anything if it agrees with what the conversion path actually
/// accepts, so it is checked against the conversion path rather than against
/// the arithmetic that produced it.
///
/// Coverage ends Friday, so the next publication the store does not hold is
/// Monday. A statement dated Sunday still resolves back to Friday and posts; a
/// transaction dated Monday looks strictly before itself and also lands on
/// Friday, which is why its bound is a day later than the statement's. One day
/// past each is refused.
#[tokio::test]
async fn the_reported_postable_bounds_are_the_dates_conversions_actually_accept() {
    let pool = setup_isolated_db().await;
    let friday = date(2026, 7, 3);
    import_observations(&pool, friday, friday, 'a', &[(friday, "USD", dec!(1.17))]).await;

    let status = ecb_pipeline_status(&pool, 10).await.unwrap();
    assert_eq!(status.verified_through_date, Some(friday));
    assert_eq!(status.transactions_postable_through, Some(date(2026, 7, 6)));
    assert_eq!(status.statements_postable_through, Some(date(2026, 7, 5)));

    // Everything up to each bound converts.
    for transaction_date in [date(2026, 7, 4), date(2026, 7, 5), date(2026, 7, 6)] {
        assert!(
            ordinary_rate(&pool, transaction_date, currency("USD"))
                .await
                .is_ok(),
            "a transaction dated {transaction_date} is inside the reported bound"
        );
    }
    for statement_date in [friday, date(2026, 7, 4), date(2026, 7, 5)] {
        assert!(
            statement_rate(&pool, statement_date, currency("USD"))
                .await
                .is_ok(),
            "a statement dated {statement_date} is inside the reported bound"
        );
    }

    // And the first date past each bound is refused, not repriced.
    assert!(
        ordinary_rate(&pool, date(2026, 7, 7), currency("USD"))
            .await
            .is_err()
    );
    assert!(
        statement_rate(&pool, date(2026, 7, 6), currency("USD"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn robust_database_enforces_ecb_append_only_records() {
    let pool = setup_isolated_db().await;
    let friday = date(2026, 7, 3);
    import_observations(&pool, friday, friday, 'a', &[(friday, "USD", dec!(2))]).await;

    let batch_id = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM rate_imports WHERE status = 'succeeded'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let observation_id = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM official_rates WHERE import_batch_id = $1",
    )
    .bind(batch_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    let batch_update =
        sqlx::query("UPDATE rate_imports SET endpoint = 'tampered' WHERE id = $1")
            .bind(batch_id)
            .execute(&pool)
            .await
            .unwrap_err();
    assert_ecb_immutability_error(batch_update);
    let batch_delete = sqlx::query("DELETE FROM rate_imports WHERE id = $1")
        .bind(batch_id)
        .execute(&pool)
        .await
        .unwrap_err();
    assert_ecb_immutability_error(batch_delete);

    let observation_update =
        sqlx::query("UPDATE official_rates SET foreign_units = 3 WHERE id = $1")
            .bind(observation_id)
            .execute(&pool)
            .await
            .unwrap_err();
    assert_ecb_immutability_error(observation_update);
    let observation_delete =
        sqlx::query("DELETE FROM official_rates WHERE id = $1")
            .bind(observation_id)
            .execute(&pool)
            .await
            .unwrap_err();
    assert_ecb_immutability_error(observation_delete);

    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(test_profile_name(&pool).await)
        .fetch_one(&pool)
        .await
        .unwrap();
    let metadata_id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO rate_evidence (
            schema_id, module_id, basis_date, context, method, rounding, reason,
            usage, requested_selection, provider_evidence
         ) VALUES ($1, 'exchange_rates', $2, 'manual_rate', 'manual', 'none', 'fixture', '{}', '{}', '{}')
         RETURNING id",
    ).bind(schema_id).bind(friday.to_sqlx()).fetch_one(&pool).await.unwrap();
    let evidence_id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO conversions (
            schema_id, original_amount, original_currency, converted_amount, converted_currency,
            selected_by_user_id, rate_source, metadata_id
         ) VALUES ($1, 250, 'CZK', 10, 'EUR',
            (SELECT id FROM users WHERE username = 'superadmin'), 'ecb', $2) RETURNING id",
    )
    .bind(schema_id)
    .bind(metadata_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    for (statement, id) in [
        (
            "UPDATE conversions SET converted_amount = 11 WHERE id = $1",
            evidence_id,
        ),
        (
            "DELETE FROM conversions WHERE id = $1",
            evidence_id,
        ),
        (
            "UPDATE rate_evidence SET reason = 'changed' WHERE id = $1",
            metadata_id,
        ),
        (
            "DELETE FROM rate_evidence WHERE id = $1",
            metadata_id,
        ),
    ] {
        assert_ecb_immutability_error(
            sqlx::query(statement)
                .bind(id)
                .execute(&pool)
                .await
                .unwrap_err(),
        );
    }
}

#[tokio::test]
async fn robust_database_allows_only_running_batch_completion() {
    let pool = setup_isolated_db().await;
    let friday = date(2026, 7, 3);
    let batch_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
           VALUES ('ecb', $1, $1, 'test')
           RETURNING id"#,
    )
    .bind(friday.to_sqlx())
    .fetch_one(&pool)
    .await
    .unwrap();

    let running_update =
        sqlx::query("UPDATE rate_imports SET endpoint = endpoint WHERE id = $1")
            .bind(batch_id)
            .execute(&pool)
            .await
            .unwrap_err();
    assert_ecb_immutability_error(running_update);

    let running_delete = sqlx::query("DELETE FROM rate_imports WHERE id = $1")
        .bind(batch_id)
        .execute(&pool)
        .await
        .unwrap_err();
    assert_ecb_immutability_error(running_delete);

    let completion_with_identity_change = sqlx::query(
        r#"UPDATE rate_imports
           SET status = 'failed', endpoint = 'tampered'
           WHERE id = $1"#,
    )
    .bind(batch_id)
    .execute(&pool)
    .await
    .unwrap_err();
    assert_ecb_immutability_error(completion_with_identity_change);

    sqlx::query(
        r#"UPDATE rate_imports
           SET status = 'failed', completed_at = CURRENT_TIMESTAMP,
               error_message = 'test failure'
           WHERE id = $1"#,
    )
    .bind(batch_id)
    .execute(&pool)
    .await
    .unwrap();

    let terminal_update = sqlx::query(
        "UPDATE rate_imports SET error_message = 'tampered' WHERE id = $1",
    )
    .bind(batch_id)
    .execute(&pool)
    .await
    .unwrap_err();
    assert_ecb_immutability_error(terminal_update);
}

#[tokio::test]
async fn robust_database_rejects_truncating_every_ecb_audit_table() {
    let pool = setup_isolated_db().await;

    for (table_name, trigger_name, truncate_statement) in [
        (
            "conversions",
            "currency_conversions_no_truncate",
            "TRUNCATE TABLE conversions CASCADE",
        ),
        (
            "rate_evidence",
            "currency_conversion_metadata_no_truncate",
            "TRUNCATE TABLE rate_evidence CASCADE",
        ),
        (
            "official_rates",
            "official_direct_rate_observations_no_truncate",
            "TRUNCATE TABLE official_rates CASCADE",
        ),
        (
            "rate_imports",
            "exchange_rate_import_batches_no_truncate",
            "TRUNCATE TABLE rate_imports CASCADE",
        ),
    ] {
        let trigger_table = sqlx::query_scalar::<_, String>(
            r#"SELECT table_class.relname
               FROM pg_trigger trigger_definition
               JOIN pg_class table_class
                 ON table_class.oid = trigger_definition.tgrelid
               JOIN pg_namespace table_namespace
                 ON table_namespace.oid = table_class.relnamespace
               WHERE trigger_definition.tgname = $1
                 AND table_namespace.nspname = current_schema()
                 AND NOT trigger_definition.tgisinternal"#,
        )
        .bind(trigger_name)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(trigger_table, table_name);

        let truncate = sqlx::query(truncate_statement)
            .execute(&pool)
            .await
            .unwrap_err();
        assert_ecb_immutability_error(truncate);
    }
}

#[tokio::test]
async fn ordinary_and_statement_lookups_use_different_date_boundaries() {
    let pool = setup_isolated_db().await;
    let friday = date(2026, 7, 3);
    let monday = date(2026, 7, 6);
    let tuesday = date(2026, 7, 7);
    import_observations(
        &pool,
        friday,
        monday,
        'a',
        &[(friday, "USD", dec!(1.17)), (monday, "USD", dec!(1.18))],
    )
    .await;

    assert_eq!(
        ordinary_rate(&pool, monday, currency("USD"))
            .await
            .unwrap()
            .rate_date,
        friday
    );
    assert_eq!(
        ordinary_rate(&pool, tuesday, currency("USD"))
            .await
            .unwrap()
            .rate_date,
        monday
    );
    assert_eq!(
        statement_rate(&pool, monday, currency("USD"))
            .await
            .unwrap()
            .rate_date,
        monday
    );
}

#[tokio::test]
async fn currency_missing_from_expected_fixture_does_not_fall_back() {
    let pool = setup_isolated_db().await;
    let old_rate_date = date(2026, 7, 3);
    let expected_rate_date = date(2026, 7, 6);
    let transaction_date = date(2026, 7, 7);
    import_observations(
        &pool,
        old_rate_date,
        expected_rate_date,
        'b',
        &[(old_rate_date, "USD", dec!(1.17))],
    )
    .await;

    let error = ordinary_rate(&pool, transaction_date, currency("USD"))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ExchangeRateError::UnsupportedCurrencyForDate { .. }
    ));
}

#[tokio::test]
async fn coverage_gap_from_manual_import_fails_instead_of_serving_stale_rate() {
    let pool = setup_isolated_db().await;
    let old_date = date(2026, 7, 6);
    let later_date = date(2026, 7, 10);
    // First batch covers through Monday 7/6; second manual batch covers only
    // Friday 7/10, so 7/7–7/9 were never imported even though
    // MAX(verified_through_date) now claims coverage through 7/10.
    import_observations(
        &pool,
        old_date,
        old_date,
        'e',
        &[(old_date, "USD", dec!(1.10))],
    )
    .await;
    import_observations(
        &pool,
        later_date,
        later_date,
        'f',
        &[(later_date, "USD", dec!(1.20))],
    )
    .await;

    // Transaction on Thursday 7/9 needs Wednesday 7/8's rate, which is in the
    // hole. A later disjoint batch must not count as coverage for that date.
    let transaction_date = date(2026, 7, 9);
    let error = ordinary_rate(&pool, transaction_date, currency("USD"))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ExchangeRateError::CoverageIncomplete { .. }
    ));
}

#[tokio::test]
async fn new_year_holiday_falls_back_to_last_december_business_day() {
    let pool = setup_isolated_db().await;
    let december_31 = date(2025, 12, 31);
    let january_2 = date(2026, 1, 2);
    import_observations(
        &pool,
        december_31,
        date(2026, 1, 1),
        '1',
        &[(december_31, "CZK", dec!(25.0))],
    )
    .await;

    // Transaction on Jan 2: the preceding day (Jan 1) is a TARGET holiday, so
    // the applicable rate is Dec 31's.
    assert_eq!(
        ordinary_rate(&pool, january_2, currency("CZK"))
            .await
            .unwrap()
            .rate_date,
        december_31
    );
}

#[tokio::test]
async fn sunday_statement_date_uses_friday_rate() {
    let pool = setup_isolated_db().await;
    let friday = date(2026, 7, 3);
    let sunday = date(2026, 7, 5);
    import_observations(&pool, friday, friday, '2', &[(friday, "USD", dec!(1.17))]).await;

    assert_eq!(
        statement_rate(&pool, sunday, currency("USD"))
            .await
            .unwrap()
            .rate_date,
        friday
    );
}

#[tokio::test]
async fn eur_amounts_pass_through_untouched_without_coverage() {
    let pool = setup_isolated_db().await;
    // No imports at all: EUR must not require rate coverage.
    let conversion = convert_to_eur(
        &pool,
        server::column_types::IsoMoney::from_decimal(dec!(123.456), rusty_money::iso::EUR),
        DirectConversionContext::OrdinaryTransaction {
            transaction_date: date(2026, 7, 6),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        *conversion.converted_money().amount(),
        dec!(123.456)
    );
    assert_eq!(conversion.original_currency().code(), "EUR");
    assert!(conversion.official_observation().is_none());
}

#[tokio::test]
async fn missing_coverage_is_reported_before_any_rate_is_used() {
    let pool = setup_isolated_db().await;
    let error = convert_to_eur(
        &pool,
        server::column_types::IsoMoney::from_decimal(dec!(100), rusty_money::iso::USD),
        DirectConversionContext::OrdinaryTransaction {
            transaction_date: date(2026, 7, 6),
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error,
        ExchangeRateError::CoverageIncomplete { .. }
    ));
}

#[tokio::test]
async fn preview_rejects_malformed_amounts_and_dates() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    let bad_amount = preview_direct_conversion(
        &pool,
        PreviewDirectConversionRequest {
            target_currency: None,
            profile_name: profile_name.clone(),
            original: Some(common::proto::kompress::common::Money { amount: "not-a-number".to_string(), currency: "USD".to_string() }),
            conversion_basis_date: "2026-07-06".to_string(),
            exchange_rate_selection: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(bad_amount.code(), tonic::Code::InvalidArgument);

    let bad_date = preview_direct_conversion(
        &pool,
        PreviewDirectConversionRequest {
            target_currency: None,
            profile_name: profile_name.clone(),
            original: Some(common::proto::kompress::common::Money { amount: "100".to_string(), currency: "USD".to_string() }),
            conversion_basis_date: "2026-7-6".to_string(),
            exchange_rate_selection: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(bad_date.code(), tonic::Code::InvalidArgument);

    for original_amount in [" 100", "100 "] {
        let error = preview_direct_conversion(
            &pool,
            PreviewDirectConversionRequest {
                target_currency: None,
                profile_name: profile_name.clone(),
                original: Some(common::proto::kompress::common::Money { amount: original_amount.to_string(), currency: "USD".to_string() }),
                conversion_basis_date: "2026-07-06".to_string(),
                exchange_rate_selection: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    for original_currency in [" USD", "USD "] {
        let error = preview_direct_conversion(
            &pool,
            PreviewDirectConversionRequest {
                target_currency: None,
                profile_name: profile_name.clone(),
                original: Some(common::proto::kompress::common::Money { amount: "100".to_string(), currency: original_currency.to_string() }),
                conversion_basis_date: "2026-07-06".to_string(),
                exchange_rate_selection: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    for conversion_basis_date in [" 2026-07-06", "2026-07-06 "] {
        let error = preview_direct_conversion(
            &pool,
            PreviewDirectConversionRequest {
                target_currency: None,
                profile_name: profile_name.clone(),
                original: Some(common::proto::kompress::common::Money { amount: "100".to_string(), currency: "USD".to_string() }),
                conversion_basis_date: conversion_basis_date.to_string(),
                exchange_rate_selection: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
}

#[tokio::test]
async fn preview_returns_exact_conversion_without_persisting_evidence() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile_name).await;
    let friday = date(2026, 7, 3);
    let monday = date(2026, 7, 6);
    import_observations(&pool, friday, friday, 'd', &[(friday, "USD", dec!(2))]).await;

    let response = preview_direct_conversion(
        &pool,
        PreviewDirectConversionRequest {
            target_currency: None,
            profile_name: profile_name.clone(),
            original: Some(common::proto::kompress::common::Money { amount: "100".to_string(), currency: "USD".to_string() }),
            conversion_basis_date: monday.to_string(),
            exchange_rate_selection: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(response.original.as_ref().unwrap().amount, "100.00");
    assert_eq!(response.original.as_ref().unwrap().currency, "USD");
    assert_eq!(response.converted.as_ref().unwrap().amount, "50.00");
    assert_eq!(response.rate_date.as_deref(), Some("2026-07-03"));
    assert_eq!(response.foreign_units.as_deref(), Some("2"));
    assert_eq!(response.source_endpoint.as_deref(), Some("test"));
    assert_eq!(
        response.rounding_method,
        i32::from(common::money::MoneyRounding::None)
    );
    let evidence_count =
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM (SELECT * FROM public.conversions WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}'))",
        )))
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(evidence_count, 0);
}

#[tokio::test]
async fn a_column_preview_rounds_and_targets_like_the_row_save() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile_name).await;
    let friday = date(2026, 7, 3);
    let monday = date(2026, 7, 6);
    import_observations(&pool, friday, friday, 'd', &[(friday, "USD", dec!(3))]).await;
    let request = |target: Option<&str>| PreviewDirectConversionRequest {
        target_currency: target.map(str::to_string),
        profile_name: profile_name.clone(),
        original: Some(common::proto::kompress::common::Money { amount: "100".to_string(), currency: "USD".to_string() }),
        conversion_basis_date: monday.to_string(),
        exchange_rate_selection: None,
    };

    let posting = preview_direct_conversion(&pool, request(None)).await.unwrap();
    let column = preview_direct_conversion(&pool, request(Some("EUR"))).await.unwrap();

    assert!(posting.converted.unwrap().amount.starts_with("33.333"));
    assert_eq!(column.converted.unwrap().amount, "33.33");
    assert_eq!(column.rounding_method, i32::from(common::money::MoneyRounding::HalfUp));
}

#[tokio::test]
async fn evidence_api_returns_the_exact_recorded_ecb_observation() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile_name).await;
    let friday = date(2026, 7, 3);
    let monday = date(2026, 7, 6);
    import_observations(&pool, friday, friday, 'c', &[(friday, "USD", dec!(2))]).await;

    let table_definition_id = sqlx::query(
        r#"INSERT INTO table_definitions (
               table_name, columns, indexes, schema_id
           )
           SELECT 'invoice', '[]'::JSONB, '[]'::JSONB, id
           FROM schemas
           WHERE name = $1
           RETURNING id"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap()
    .get::<i64, _>("id");
    sqlx::query(
        r#"INSERT INTO table_definition_columns (
               table_definition_id, ordinal, physical_name, display_name, canonical_display_name,
               field_type, rounding, currency
           )
           VALUES ($1, 0, 'column_0', 'total_eur', 'total_eur', 'money', 'none', 'EUR')"#,
    )
    .bind(table_definition_id)
    .execute(&pool)
    .await
    .unwrap();

    let observation = sqlx::query(
        r#"SELECT id, source_payload_hash, observation_hash
           FROM official_rates
           WHERE rate_date = $1 AND foreign_currency = 'USD'"#,
    )
    .bind(friday.to_sqlx())
    .fetch_one(&pool)
    .await
    .unwrap();
    let observation_id = observation.get::<i64, _>("id");
    let expected_observation_hash = observation.get::<String, _>("observation_hash");
    let expected_source_payload_hash = observation.get::<String, _>("source_payload_hash");

    let selected_by_user_id =
        sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut transaction = pool.begin().await.unwrap();
    let target = RecordReference {
        table_definition_id,
        record_id: 42,
        row_revision: 7,
        column_physical_name: "column_0".to_string(),
    };
    let conversion = currency_conversion::convert(
        &mut transaction,
        &ConversionRequest {
            profile_name: profile_name.clone(),
            original: server::column_types::IsoMoney::from_decimal(
                dec!(100),
                rusty_money::iso::USD,
            ),
            target_currency: rusty_money::iso::EUR,
            basis_date: monday,
            rounding: common::proto::kompress::table_definition::MoneyRounding::None,
            purpose: server::currency_conversion::ConversionPurpose::Posting,
            options: None,
        },
        ConversionContext {
            actor: selected_by_user_id,
            target: ConversionTarget::Record(target),
        },
    )
    .await
    .unwrap();
    let evidence_id = conversion.evidence_id;
    transaction.commit().await.unwrap();

    let history_table: String =
        sqlx::query_scalar("SELECT table_name FROM table_definitions WHERE id = $1")
            .bind(conversion.table_definition_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(history_table, "conversions");
    let indexed: i64 = sqlx::query_scalar(
        r#"SELECT COUNT(*)
        FROM search_index_outbox
        WHERE profile_name = $1
            AND table_name IN ('conversions', 'rate_evidence')"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(indexed, 2);

    sqlx::query("DELETE FROM profile_modules WHERE module_id = 'exchange_rates'")
        .execute(&pool)
        .await
        .unwrap();

    let stored = server::tables_data::get_table_data(
        &pool,
        common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "conversions".to_string(),
            id: evidence_id,
        },
    )
    .await
    .expect("managed conversions remain readable after provider disable");
    assert_eq!(stored.data["original_currency"], "USD");
    assert_eq!(stored.data["converted_currency"], "EUR");
    let metadata_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT metadata_id FROM (SELECT * FROM public.conversions WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) WHERE id = $1"#,
    ))).bind(evidence_id).fetch_one(&pool).await.unwrap();
    let metadata = server::tables_data::get_table_data(
        &pool,
        common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "rate_evidence".to_string(),
            id: metadata_id,
        },
    )
    .await
    .expect("managed conversion metadata remains readable after provider disable");
    assert_eq!(metadata.data["module_id"], "exchange_rates");
    let snapshot: serde_json::Value =
        serde_json::from_str(&metadata.data["provider_evidence"]).unwrap();
    assert_eq!(snapshot["observation_hash"], expected_observation_hash);

    let unavailable = list_conversion_evidence(
        &pool,
        ListConversionEvidenceRequest {
            profile_name: profile_name.clone(),
            table_name: "invoice".into(),
            record_id: 42,
            column_name: "total_eur".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(unavailable.code(), tonic::Code::FailedPrecondition);
    sqlx::query(
        "INSERT INTO profile_modules (scope_name, module_id) VALUES ($1, 'exchange_rates')",
    )
    .bind(&profile_name)
    .execute(&pool)
    .await
    .unwrap();

    let response = list_conversion_evidence(
        &pool,
        ListConversionEvidenceRequest {
            profile_name,
            table_name: "invoice".to_string(),
            record_id: 42,
            column_name: "total_eur".to_string(),
            limit: 0,
            before_evidence_id: None,
            evidence_id: None,
        },
    )
    .await
    .unwrap();

    assert!(response.has_exchange);
    assert!(!response.has_more);
    assert_eq!(response.evidence.len(), 1);
    let evidence = &response.evidence[0];
    assert_eq!(evidence.module_id, "exchange_rates");
    let provider_evidence: serde_json::Value =
        serde_json::from_str(&evidence.provider_evidence_json).unwrap();
    assert_eq!(
        provider_evidence["observation_hash"],
        expected_observation_hash
    );
    assert_eq!(evidence.evidence_id, evidence_id);
    assert_eq!(evidence.row_revision, 7);
    assert_eq!(evidence.original.as_ref().unwrap().amount, "100.00");
    assert_eq!(evidence.original.as_ref().unwrap().currency, "USD");
    assert_eq!(evidence.converted.as_ref().unwrap().amount, "50.00");
    assert_eq!(evidence.rate_date.as_deref(), Some("2026-07-03"));
    assert_eq!(evidence.foreign_units, "2");
    assert_eq!(evidence.official_observation_id, Some(observation_id));
    assert_eq!(
        evidence.observation_hash.as_deref(),
        Some(expected_observation_hash.as_str())
    );
    assert_eq!(
        evidence.source_payload_hash.as_deref(),
        Some(expected_source_payload_hash.as_str())
    );
}

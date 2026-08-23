mod custom_rate_test;

use common::proto::komp_ac::ecb::{
    ListEcbConversionEvidenceRequest, PreviewEcbConversionRequest,
};
use jiff::civil::{Date, date};
use jiff_sqlx::ToSqlx;
use rust_decimal_macros::dec;
use server::ecb::{
    ECB_DATA_ENDPOINT, EcbConversionContext, EcbCurrency, EcbError, EcbRateObservation,
    PostedValueReference, convert_to_eur, ecb_observation_on, ecb_pipeline_status, parse_ecb_csv,
    preview_ecb_conversion, required_publication_date, save_conversion_evidence_in_transaction,
    sha256_hex,
};
use server::tables_data::list_ecb_conversion_evidence;
use sqlx::{PgPool, Row};

use crate::common::{provision_accounting, setup_isolated_db, test_profile_name};

fn currency(code: &str) -> EcbCurrency {
    EcbCurrency::from_user_input(code).unwrap()
}

/// The ECB observation an ordinary transaction on `transaction_date` is entitled to.
async fn ordinary_rate(
    pool: &PgPool,
    transaction_date: Date,
    currency: EcbCurrency,
) -> Result<EcbRateObservation, EcbError> {
    let context = EcbConversionContext::OrdinaryTransaction { transaction_date };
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
    pool: &PgPool,
    statement_date: Date,
    currency: EcbCurrency,
) -> Result<EcbRateObservation, EcbError> {
    let context = EcbConversionContext::FinancialStatement { statement_date };
    ecb_observation_on(
        pool,
        required_publication_date(context)?,
        currency,
        statement_date,
    )
    .await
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

    assert_eq!(parsed.source_payload_hash, sha256_hex(&payload));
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
    pool: &PgPool,
    from: Date,
    through: Date,
    payload_marker: char,
    observations: &[(Date, &str, rust_decimal::Decimal)],
) {
    let payload_hash = payload_marker.to_string().repeat(64);
    let mut transaction = pool.begin().await.unwrap();
    let batch_id = sqlx::query(
        r#"INSERT INTO ecb_import_batches (requested_from, requested_through, endpoint)
           VALUES ($1, $2, 'test')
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
            r#"INSERT INTO ecb_reference_rate_observations (
                   rate_date, currency, units_per_eur, source_payload_hash,
                   observation_hash, import_batch_id
               )
               VALUES ($1, $2, $3, $4, $5, $6)"#,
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
        r#"UPDATE ecb_import_batches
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
        "SELECT id FROM ecb_import_batches WHERE status = 'succeeded'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let observation_id = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM ecb_reference_rate_observations WHERE import_batch_id = $1",
    )
    .bind(batch_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    let batch_update =
        sqlx::query("UPDATE ecb_import_batches SET endpoint = 'tampered' WHERE id = $1")
            .bind(batch_id)
            .execute(&pool)
            .await
            .unwrap_err();
    assert_ecb_immutability_error(batch_update);
    let batch_delete = sqlx::query("DELETE FROM ecb_import_batches WHERE id = $1")
        .bind(batch_id)
        .execute(&pool)
        .await
        .unwrap_err();
    assert_ecb_immutability_error(batch_delete);

    let observation_update =
        sqlx::query("UPDATE ecb_reference_rate_observations SET units_per_eur = 3 WHERE id = $1")
            .bind(observation_id)
            .execute(&pool)
            .await
            .unwrap_err();
    assert_ecb_immutability_error(observation_update);
    let observation_delete =
        sqlx::query("DELETE FROM ecb_reference_rate_observations WHERE id = $1")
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
    let table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO table_definitions (schema_id, table_name, columns, indexes)
           VALUES ($1, 'ecb_evidence_fixture', '[]', '[]')
           RETURNING id"#,
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let evidence_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO ecb_conversion_evidence (
               table_definition_id, record_id, row_revision, column_physical_name,
               original_amount, original_currency, converted_amount, converted_currency,
               pivot_currency,
               conversion_context, conversion_basis_date, determination_method, rounding_method,
               selection_reason, selected_by_user_id
           )
           VALUES ($1, 1, 1, 'column_0', 10, 'EUR', 10, 'EUR',
                   'EUR',
                   'financial_statement', $2, 'already_same_currency', 'none', '',
                   (SELECT id FROM users WHERE username = 'superadmin'))
           RETURNING id"#,
    )
    .bind(table_definition_id)
    .bind(friday.to_sqlx())
    .fetch_one(&pool)
    .await
    .unwrap();
    let evidence_update =
        sqlx::query("UPDATE ecb_conversion_evidence SET converted_amount = 11 WHERE id = $1")
            .bind(evidence_id)
            .execute(&pool)
            .await
            .unwrap_err();
    assert_ecb_immutability_error(evidence_update);
    let evidence_delete = sqlx::query("DELETE FROM ecb_conversion_evidence WHERE id = $1")
        .bind(evidence_id)
        .execute(&pool)
        .await
        .unwrap_err();
    assert_ecb_immutability_error(evidence_delete);
}

#[tokio::test]
async fn robust_database_allows_only_running_batch_completion() {
    let pool = setup_isolated_db().await;
    let friday = date(2026, 7, 3);
    let batch_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO ecb_import_batches (requested_from, requested_through, endpoint)
           VALUES ($1, $1, 'test')
           RETURNING id"#,
    )
    .bind(friday.to_sqlx())
    .fetch_one(&pool)
    .await
    .unwrap();

    let running_update =
        sqlx::query("UPDATE ecb_import_batches SET endpoint = endpoint WHERE id = $1")
            .bind(batch_id)
            .execute(&pool)
            .await
            .unwrap_err();
    assert_ecb_immutability_error(running_update);

    let running_delete = sqlx::query("DELETE FROM ecb_import_batches WHERE id = $1")
        .bind(batch_id)
        .execute(&pool)
        .await
        .unwrap_err();
    assert_ecb_immutability_error(running_delete);

    let completion_with_identity_change = sqlx::query(
        r#"UPDATE ecb_import_batches
           SET status = 'failed', endpoint = 'tampered'
           WHERE id = $1"#,
    )
    .bind(batch_id)
    .execute(&pool)
    .await
    .unwrap_err();
    assert_ecb_immutability_error(completion_with_identity_change);

    sqlx::query(
        r#"UPDATE ecb_import_batches
           SET status = 'failed', completed_at = CURRENT_TIMESTAMP,
               error_message = 'test failure'
           WHERE id = $1"#,
    )
    .bind(batch_id)
    .execute(&pool)
    .await
    .unwrap();

    let terminal_update =
        sqlx::query("UPDATE ecb_import_batches SET error_message = 'tampered' WHERE id = $1")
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
            "ecb_conversion_evidence",
            "ecb_conversion_evidence_no_truncate",
            "TRUNCATE TABLE ecb_conversion_evidence CASCADE",
        ),
        (
            "ecb_reference_rate_observations",
            "ecb_reference_rate_observations_no_truncate",
            "TRUNCATE TABLE ecb_reference_rate_observations CASCADE",
        ),
        (
            "ecb_import_batches",
            "ecb_import_batches_no_truncate",
            "TRUNCATE TABLE ecb_import_batches CASCADE",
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
        &[(old_rate_date, "HRK", dec!(7.5345))],
    )
    .await;

    let error = ordinary_rate(&pool, transaction_date, currency("HRK"))
        .await
        .unwrap_err();
    assert!(matches!(error, EcbError::UnsupportedCurrencyForDate { .. }));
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
    assert!(matches!(error, EcbError::CoverageIncomplete { .. }));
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
        rusty_money::Money::from_decimal(dec!(123.456), rusty_money::iso::EUR),
        EcbConversionContext::OrdinaryTransaction {
            transaction_date: date(2026, 7, 6),
        },
    )
    .await
    .unwrap();
    assert_eq!(*conversion.pivot_money().amount(), dec!(123.456));
    assert_eq!(conversion.original_currency().code(), "EUR");
    assert!(conversion.rate_observation().is_none());
}

#[tokio::test]
async fn missing_coverage_is_reported_before_any_rate_is_used() {
    let pool = setup_isolated_db().await;
    let error = convert_to_eur(
        &pool,
        rusty_money::Money::from_decimal(dec!(100), rusty_money::iso::USD),
        EcbConversionContext::OrdinaryTransaction {
            transaction_date: date(2026, 7, 6),
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, EcbError::CoverageIncomplete { .. }));
}

#[tokio::test]
async fn preview_rejects_malformed_amounts_and_dates() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    let bad_amount = preview_ecb_conversion(
        &pool,
        PreviewEcbConversionRequest {
            profile_name: profile_name.clone(),
            original_amount: "not-a-number".to_string(),
            original_currency: "USD".to_string(),
            conversion_basis_date: "2026-07-06".to_string(),
            exchange_rate_selection: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(bad_amount.code(), tonic::Code::InvalidArgument);

    let bad_date = preview_ecb_conversion(
        &pool,
        PreviewEcbConversionRequest {
            profile_name: profile_name.clone(),
            original_amount: "100".to_string(),
            original_currency: "USD".to_string(),
            conversion_basis_date: "2026-7-6".to_string(),
            exchange_rate_selection: None,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(bad_date.code(), tonic::Code::InvalidArgument);

    for original_amount in [" 100", "100 "] {
        let error = preview_ecb_conversion(
            &pool,
            PreviewEcbConversionRequest {
                profile_name: profile_name.clone(),
                original_amount: original_amount.to_string(),
                original_currency: "USD".to_string(),
                conversion_basis_date: "2026-07-06".to_string(),
                exchange_rate_selection: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    for original_currency in [" USD", "USD "] {
        let error = preview_ecb_conversion(
            &pool,
            PreviewEcbConversionRequest {
                profile_name: profile_name.clone(),
                original_amount: "100".to_string(),
                original_currency: original_currency.to_string(),
                conversion_basis_date: "2026-07-06".to_string(),
                exchange_rate_selection: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    for conversion_basis_date in [" 2026-07-06", "2026-07-06 "] {
        let error = preview_ecb_conversion(
            &pool,
            PreviewEcbConversionRequest {
                profile_name: profile_name.clone(),
                original_amount: "100".to_string(),
                original_currency: "USD".to_string(),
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

    let response = preview_ecb_conversion(
        &pool,
        PreviewEcbConversionRequest {
            profile_name: profile_name.clone(),
            original_amount: "100".to_string(),
            original_currency: "USD".to_string(),
            conversion_basis_date: monday.to_string(),
            exchange_rate_selection: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(response.original_amount, "100");
    assert_eq!(response.original_currency, "USD");
    assert_eq!(response.converted_amount, "50");
    assert_eq!(response.rate_date.as_deref(), Some("2026-07-03"));
    assert_eq!(response.units_per_pivot.as_deref(), Some("2"));
    assert_eq!(response.source_endpoint.as_deref(), Some("test"));
    assert_eq!(response.rounding_method, "none");
    let evidence_count =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM ecb_conversion_evidence")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(evidence_count, 0);
}

/// ECB's pivot is EUR, full stop -- it can never be the source pinned for a
/// native currency other than EUR, because ECB has no rate quoted against
/// anything else. Choosing an authoritative provider is accounting policy,
/// not something the generic engine should infer by composing rates from an
/// unrelated source. Provisioning a CZK-native profile must therefore be
/// refused today (no CZK-pivot source is registered yet), not silently served
/// through ECB.
#[tokio::test]
async fn a_native_currency_ecb_does_not_pivot_on_is_refused_at_provisioning() {
    use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};

    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;

    let error = server::table_definition::post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
            accounting_currency: "CZK".to_string(),
            columns: vec![ColumnDefinition {
                name: "account".to_string(),
                field_type: "account".to_string(),
                ..Default::default()
            }],
            row_display_columns: vec!["account".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect_err("a CZK-native profile must be refused: no source is pinned to the CZK pivot");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error.message().contains("CZK"),
        "the refusal must name the unsupported currency, got: {}",
        error.message()
    );

    let policy_row_exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1 FROM profile_rate_source_policy policy
               JOIN schemas profile ON profile.id = policy.schema_id
               WHERE profile.name = $1
           )"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        !policy_row_exists,
        "a refused provisioning attempt must not leave a half-pinned rate-source policy behind"
    );
}

/// A profile natively kept in EUR is unaffected by any of this: ECB's pivot is
/// EUR, so pinning succeeds exactly as it always did, and a foreign currency
/// ECB does publish (USD, say) still converts with the single existing hop.
#[tokio::test]
async fn a_eur_native_profile_still_pins_and_converts_as_before() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile_name).await;

    let (native_currency, source_id) = sqlx::query_as::<_, (String, String)>(
        r#"SELECT policy.native_currency, policy.source_id
           FROM profile_rate_source_policy policy
           JOIN schemas profile ON profile.id = policy.schema_id
           WHERE profile.name = $1"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("a provisioned EUR-native profile must have a pinned rate-source policy");
    assert_eq!(native_currency, "EUR");
    assert_eq!(source_id, "ecb");

    let friday = date(2026, 7, 3);
    let monday = date(2026, 7, 6);
    import_observations(&pool, friday, friday, 'e', &[(friday, "USD", dec!(1.1))]).await;

    let converted = preview_ecb_conversion(
        &pool,
        PreviewEcbConversionRequest {
            profile_name: profile_name.clone(),
            original_amount: "110".to_string(),
            original_currency: "USD".to_string(),
            conversion_basis_date: monday.to_string(),
            exchange_rate_selection: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(converted.converted_amount, "100");
    assert_eq!(converted.converted_currency, "EUR");
    assert!(!converted.via_two_hop_conversion);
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
               table_definition_id, ordinal, physical_name, display_name,
               field_type, rounding, currency
           )
           VALUES ($1, 0, 'column_0', 'total_eur', 'money', 'none', 'EUR')"#,
    )
    .bind(table_definition_id)
    .execute(&pool)
    .await
    .unwrap();

    let observation = sqlx::query(
        r#"SELECT id, source_payload_hash, observation_hash
           FROM ecb_reference_rate_observations
           WHERE rate_date = $1 AND currency = 'USD'"#,
    )
    .bind(friday.to_sqlx())
    .fetch_one(&pool)
    .await
    .unwrap();
    let observation_id = observation.get::<i64, _>("id");
    let expected_observation_hash = observation.get::<String, _>("observation_hash");
    let expected_source_payload_hash = observation.get::<String, _>("source_payload_hash");

    let conversion = convert_to_eur(
        &pool,
        rusty_money::Money::from_decimal(dec!(100), rusty_money::iso::USD),
        EcbConversionContext::OrdinaryTransaction {
            transaction_date: monday,
        },
    )
    .await
    .unwrap();
    let selected_by_user_id = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut transaction = pool.begin().await.unwrap();
    let evidence_id = save_conversion_evidence_in_transaction(
        &mut transaction,
        &PostedValueReference {
            table_definition_id,
            record_id: 42,
            row_revision: 7,
            column_physical_name: "column_0".to_string(),
        },
        &conversion,
        selected_by_user_id,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let response = list_ecb_conversion_evidence(
        &pool,
        ListEcbConversionEvidenceRequest {
            profile_name: profile_name.clone(),
            table_name: "invoice".to_string(),
            record_id: 42,
            column_name: "total_eur".to_string(),
            limit: 0,
            before_evidence_id: None,
        },
    )
    .await
    .unwrap();

    assert!(response.has_exchange);
    assert!(!response.has_more);
    assert_eq!(response.evidence.len(), 1);
    let evidence = &response.evidence[0];
    let expected_policy_id = sqlx::query_scalar::<_, i64>(
        r#"SELECT policy.id
           FROM profile_rate_source_policy policy
           JOIN schemas profile ON profile.id = policy.schema_id
           WHERE profile.name = $1
           ORDER BY policy.effective_from DESC
           LIMIT 1"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(evidence.evidence_id, evidence_id);
    assert_eq!(evidence.row_revision, 7);
    assert_eq!(evidence.original_amount, "100");
    assert_eq!(evidence.original_currency, "USD");
    assert_eq!(evidence.converted_amount, "50");
    assert_eq!(evidence.rate_date.as_deref(), Some("2026-07-03"));
    assert_eq!(evidence.units_per_pivot.as_deref(), Some("2"));
    assert_eq!(evidence.rate_observation_id, Some(observation_id));
    assert_eq!(evidence.policy_source_id.as_deref(), Some("ecb"));
    assert_eq!(evidence.observation_source_id.as_deref(), Some("ecb"));
    assert_eq!(evidence.rate_source_policy_id, Some(expected_policy_id));
    assert_eq!(
        evidence.observation_hash.as_deref(),
        Some(expected_observation_hash.as_str())
    );
    assert_eq!(
        evidence.source_payload_hash.as_deref(),
        Some(expected_source_payload_hash.as_str())
    );
}

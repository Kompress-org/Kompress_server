//! Hand-entered exchange rates. A profile overrides the ECB reference rate by writing a
//! row for the publication date the conversion is entitled to, and by no other means.

use chrono::NaiveDate;
use common::proto::komp_ac::accounting::{JournalLineInput, JournalSide, PostJournalRequest};
use common::proto::komp_ac::ecb::{
    EcbConversionContext as ProtoConversionContext, ListEcbConversionEvidenceRequest,
    PreviewEcbConversionRequest,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use server::accounting::post_journal;
use server::ecb::{
    EcbConversionContext, EcbError, PostedValueReference, convert_to_eur,
    preview_ecb_conversion, save_conversion_evidence_in_transaction,
};
use server::tables_data::handlers::list_ecb_conversion_evidence;
use sqlx::{PgPool, Row};

use crate::common::{provision_accounting, setup_isolated_db, test_profile_name};

const FRIDAY: (i32, u32, u32) = (2026, 7, 3);
const MONDAY: (i32, u32, u32) = (2026, 7, 6);
const TUESDAY: (i32, u32, u32) = (2026, 7, 7);

fn date((year, month, day): (i32, u32, u32)) -> NaiveDate {
    NaiveDate::from_ymd_opt(year, month, day).unwrap()
}

fn usd(amount: Decimal) -> rusty_money::Money<'static, rusty_money::iso::Currency> {
    rusty_money::Money::from_decimal(amount, rusty_money::iso::USD)
}

fn ordinary(transaction_date: NaiveDate) -> EcbConversionContext {
    EcbConversionContext::OrdinaryTransaction { transaction_date }
}

/// A profile with the accounting bundle, which is what carries the custom rate table.
async fn setup_profile_with_custom_rates() -> (PgPool, String) {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile_name).await;
    (pool, profile_name)
}

async fn enter_custom_rate(
    pool: &PgPool,
    profile_name: &str,
    rate_date: NaiveDate,
    currency: &str,
    units_per_eur: Decimal,
    note: &str,
) -> i64 {
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile_name}".custom_exchange_rates
               (rate_date, currency, units_per_eur, note)
           VALUES ($1, $2, $3, $4)
           RETURNING id"#
    )))
    .bind(rate_date)
    .bind(currency)
    .bind(units_per_eur)
    .bind(note)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// One succeeded ECB batch covering `rate_date`, so the fallback path has something to
/// find when a custom rate is deliberately absent. `marker` must be a lowercase hex
/// digit: it is repeated into a payload hash the database validates as SHA-256.
async fn import_ecb_rate(
    pool: &PgPool,
    rate_date: NaiveDate,
    currency: &str,
    units_per_eur: Decimal,
    marker: char,
) {
    assert!(marker.is_ascii_hexdigit() && !marker.is_ascii_uppercase());
    let payload_hash = marker.to_string().repeat(64);
    let batch_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO ecb_import_batches (requested_from, requested_through, endpoint)
           VALUES ($1, $1, 'test')
           RETURNING id"#,
    )
    .bind(rate_date)
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO ecb_reference_rate_observations (
               rate_date, currency, units_per_eur, source_payload_hash,
               observation_hash, import_batch_id
           )
           VALUES ($1, $2, $3, $4, $5, $6)"#,
    )
    .bind(rate_date)
    .bind(currency)
    .bind(units_per_eur)
    .bind(&payload_hash)
    .bind(format!("{:064x}", batch_id))
    .bind(batch_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        r#"UPDATE ecb_import_batches
           SET status = 'succeeded',
               completed_at = CURRENT_TIMESTAMP,
               verified_through_date = requested_through,
               source_payload_hash = $2,
               observation_count = 1,
               inserted_observation_count = 1
           WHERE id = $1"#,
    )
    .bind(batch_id)
    .bind(payload_hash)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn friday_custom_rate_serves_monday_without_any_ecb_data() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let rate_id = enter_custom_rate(
        &pool,
        &profile_name,
        date(FRIDAY),
        "USD",
        dec!(1.10),
        "contract rate",
    )
    .await;

    // Nothing was ever imported from ECB: the user supplied the rate, so the conversion
    // does not additionally demand ECB coverage of that date.
    let conversion = convert_to_eur(&pool, &profile_name, usd(dec!(110)), ordinary(date(MONDAY)))
        .await
        .unwrap();

    assert_eq!(conversion.determination_method(), "custom_rate");
    assert_eq!(conversion.rate_date(), Some(date(FRIDAY)));
    assert_eq!(conversion.units_per_eur(), Some(dec!(1.10)));
    assert_eq!(*conversion.eur_money().amount(), dec!(100));
    let custom = conversion.custom_rate().unwrap();
    assert_eq!(custom.record_id, rate_id);
    assert_eq!(custom.note, "contract rate");
}

#[tokio::test]
async fn friday_custom_rate_is_not_reached_back_for_from_tuesday() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(1.10), "").await;
    import_ecb_rate(&pool, date(MONDAY), "USD", dec!(2), 'a').await;

    // Tuesday is entitled to Monday's publication. Friday's custom rate is not the
    // nearest usable thing to fall back on; it is simply not Monday's rate.
    let conversion = convert_to_eur(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(TUESDAY)),
    )
    .await
    .unwrap();

    assert_eq!(conversion.determination_method(), "ecb_reference_rate");
    assert_eq!(conversion.rate_date(), Some(date(MONDAY)));
    assert_eq!(*conversion.eur_money().amount(), dec!(50));
}

#[tokio::test]
async fn custom_rate_wins_over_the_ecb_observation_for_the_same_date() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'b').await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;

    let conversion = convert_to_eur(&pool, &profile_name, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap();

    assert_eq!(conversion.determination_method(), "custom_rate");
    assert_eq!(*conversion.eur_money().amount(), dec!(25));
}

#[tokio::test]
async fn soft_deleted_custom_rate_returns_the_conversion_to_ecb() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'c').await;
    let rate_id =
        enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE "{profile_name}".custom_exchange_rates SET deleted = TRUE WHERE id = $1"#
    )))
    .bind(rate_id)
    .execute(&pool)
    .await
    .unwrap();

    let conversion = convert_to_eur(&pool, &profile_name, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap();

    assert_eq!(conversion.determination_method(), "ecb_reference_rate");
    assert_eq!(*conversion.eur_money().amount(), dec!(50));
}

#[tokio::test]
async fn a_profile_only_sees_its_own_custom_rates() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'd').await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;

    // A second, equally well configured profile has entered nothing, so it converts at
    // the official rate rather than borrowing its neighbour's.
    let other_profile = format!("{profile_name}_second");
    provision_accounting(&pool, &other_profile).await;

    let conversion = convert_to_eur(&pool, &other_profile, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap();

    assert_eq!(conversion.determination_method(), "ecb_reference_rate");
    assert_eq!(*conversion.eur_money().amount(), dec!(50));
}

#[tokio::test]
async fn an_unknown_profile_is_a_configuration_error_not_a_fallback() {
    let (pool, _profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), '8').await;

    // Converting at the official rate here would hide the fact that nobody ever looked
    // for the profile's own rates.
    let error = convert_to_eur(
        &pool,
        "no_such_profile",
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();

    assert!(matches!(error, EcbError::UnknownProfile { .. }));
}

#[tokio::test]
async fn a_profile_without_the_rate_table_is_reported_rather_than_converted() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    // The profile exists but was never given the accounting bundle.
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), '7').await;

    let error = convert_to_eur(&pool, &profile_name, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap_err();

    assert!(matches!(error, EcbError::CustomRateTableMissing { .. }));
}

#[tokio::test]
async fn euro_needs_no_profile_configuration_at_all() {
    let pool = setup_isolated_db().await;

    // Euro is not converted, so it must not fail over rate configuration that could not
    // have changed its outcome.
    let conversion = convert_to_eur(
        &pool,
        "no_such_profile",
        rusty_money::Money::from_decimal(dec!(100), rusty_money::iso::EUR),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap();

    assert_eq!(conversion.determination_method(), "already_eur");
    assert_eq!(*conversion.eur_money().amount(), dec!(100));
}

#[tokio::test]
async fn two_active_rates_for_one_day_and_currency_are_refused() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(1.10), "").await;

    let duplicate = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile_name}".custom_exchange_rates
               (rate_date, currency, units_per_eur, note)
           VALUES ($1, 'USD', 1.20, '')"#
    )))
    .bind(date(FRIDAY))
    .execute(&pool)
    .await
    .unwrap_err();

    assert_eq!(
        duplicate
            .as_database_error()
            .and_then(|error| error.constraint()),
        Some("custom_exchange_rates_active_rate")
    );
}

#[tokio::test]
async fn a_euro_rate_cannot_be_entered() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;

    let rejected = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{profile_name}".custom_exchange_rates
               (rate_date, currency, units_per_eur, note)
           VALUES ($1, 'EUR', 1, '')"#
    )))
    .bind(date(FRIDAY))
    .execute(&pool)
    .await
    .unwrap_err();

    assert_eq!(
        rejected
            .as_database_error()
            .and_then(|error| error.constraint()),
        Some("custom_exchange_rates_currency_not_eur")
    );
}

#[tokio::test]
async fn preview_shows_the_custom_rate_the_profile_would_actually_post_with() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'e').await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "board minute 12").await;

    let response = preview_ecb_conversion(
        &pool,
        PreviewEcbConversionRequest {
            profile_name: profile_name.clone(),
            original_amount: "100".to_string(),
            original_currency: "USD".to_string(),
            conversion_context: ProtoConversionContext::OrdinaryTransaction as i32,
            anchor_date: date(MONDAY).to_string(),
        },
    )
    .await
    .unwrap();

    assert_eq!(response.determination_method, "custom_rate");
    assert_eq!(response.eur_amount, "25");
    assert_eq!(response.units_per_eur.as_deref(), Some("4"));
    assert_eq!(response.rate_date.as_deref(), Some("2026-07-03"));
    assert_eq!(response.custom_rate_note.as_deref(), Some("board minute 12"));
    assert!(response.rate_observation_id.is_none());
}

#[tokio::test]
async fn evidence_keeps_the_applied_rate_after_the_row_is_edited() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let rate_id =
        enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "as agreed").await;

    let table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO table_definitions (schema_id, table_name, columns, indexes, base_currency)
           SELECT id, 'invoice', '[]'::JSONB, '[]'::JSONB, 'EUR'
           FROM schemas WHERE name = $1
           RETURNING id"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO table_definition_columns (
               table_definition_id, ordinal, physical_name, display_name, field_type, rounding
           )
           VALUES ($1, 0, 'column_0', 'total_eur', 'money', 'none')"#,
    )
    .bind(table_definition_id)
    .execute(&pool)
    .await
    .unwrap();

    let conversion = convert_to_eur(&pool, &profile_name, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let evidence_id = save_conversion_evidence_in_transaction(
        &mut tx,
        &PostedValueReference {
            table_definition_id,
            record_id: 42,
            row_revision: 1,
            column_physical_name: "column_0".to_string(),
        },
        &conversion,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // The rate row is ordinary user data and stays editable. What was posted must not
    // move with it.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE "{profile_name}".custom_exchange_rates
           SET units_per_eur = 999, note = 'rewritten'
           WHERE id = $1"#
    )))
    .bind(rate_id)
    .execute(&pool)
    .await
    .unwrap();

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
    let evidence = &response.evidence[0];
    assert_eq!(evidence.evidence_id, evidence_id);
    assert_eq!(evidence.determination_method, "custom_rate");
    assert_eq!(evidence.units_per_eur.as_deref(), Some("4"));
    assert_eq!(evidence.eur_amount, "25");
    assert_eq!(evidence.rate_date.as_deref(), Some("2026-07-03"));
    assert_eq!(evidence.custom_rate_record_id, Some(rate_id));
    assert_eq!(evidence.custom_rate_row_revision, Some(1));
    assert_eq!(evidence.custom_rate_note.as_deref(), Some("as agreed"));
    assert!(evidence.rate_observation_id.is_none());
}

#[tokio::test]
async fn posting_a_foreign_journal_uses_the_custom_rate_end_to_end() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "invoice rate").await;

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "USD".to_string(),
            description: "foreign purchase".to_string(),
            journal_name: "FX1".to_string(),
            accounting_date: date(MONDAY).to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit as i32,
                account_code: "501".to_string(),
                amount: "100".to_string(),
                description: String::new(),
            }],
        },
    )
    .await
    .unwrap();

    // The line is stored in euros at the hand-entered rate, with the original preserved.
    let line = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT amount, original_amount, original_currency, conversion_evidence_id
           FROM "{profile_name}".journal_lines
           WHERE journal_entry_id = $1"#
    )))
    .bind(journal.id)
    .fetch_one(&pool)
    .await
    .unwrap();

    assert_eq!(line.get::<Decimal, _>("amount"), dec!(25));
    assert_eq!(line.get::<Decimal, _>("original_amount"), dec!(100));
    assert_eq!(line.get::<String, _>("original_currency"), "USD");

    let determination_method = sqlx::query_scalar::<_, String>(
        "SELECT determination_method FROM ecb_conversion_evidence WHERE id = $1",
    )
    .bind(line.get::<i64, _>("conversion_evidence_id"))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(determination_method, "custom_rate");
}

#[tokio::test]
async fn a_rate_entered_for_a_non_publication_day_is_never_selected() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let saturday = NaiveDate::from_ymd_opt(2026, 7, 4).unwrap();
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'f').await;
    // Saturday is not a TARGET publication day, so no conversion is ever entitled to it.
    enter_custom_rate(&pool, &profile_name, saturday, "USD", dec!(4), "").await;

    let conversion = convert_to_eur(&pool, &profile_name, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap();

    assert_eq!(conversion.determination_method(), "ecb_reference_rate");
    assert_eq!(*conversion.eur_money().amount(), dec!(50));
}

#[tokio::test]
async fn a_custom_rate_for_another_currency_does_not_apply() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), '9').await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "CZK", dec!(25), "").await;

    let conversion = convert_to_eur(&pool, &profile_name, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap();

    assert_eq!(conversion.determination_method(), "ecb_reference_rate");
    assert_eq!(*conversion.eur_money().amount(), dec!(50));
}

#[tokio::test]
async fn euro_amounts_ignore_custom_rates_entirely() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;

    let conversion = convert_to_eur(
        &pool,
        &profile_name,
        rusty_money::Money::from_decimal(dec!(100), rusty_money::iso::EUR),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap();

    assert_eq!(conversion.determination_method(), "already_eur");
    assert_eq!(conversion.rate_date(), None);
    assert_eq!(*conversion.eur_money().amount(), dec!(100));
}

#[tokio::test]
async fn a_statement_date_uses_its_own_publication_day() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    // A statement drawn up on Monday uses Monday's publication, not Friday's.
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;
    enter_custom_rate(&pool, &profile_name, date(MONDAY), "USD", dec!(5), "").await;

    let conversion = convert_to_eur(
        &pool,
        &profile_name,
        usd(dec!(100)),
        EcbConversionContext::FinancialStatement {
            statement_date: date(MONDAY),
        },
    )
    .await
    .unwrap();

    assert_eq!(conversion.rate_date(), Some(date(MONDAY)));
    assert_eq!(*conversion.eur_money().amount(), dec!(20));
}


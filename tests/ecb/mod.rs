use chrono::NaiveDate;
use rust_decimal_macros::dec;
use server::ecb::{EcbError, rate_before, rate_on_or_before};
use sqlx::{PgPool, Row};

use crate::common::setup_isolated_db;

async fn import_observations(
    pool: &PgPool,
    from: NaiveDate,
    through: NaiveDate,
    payload_marker: char,
    observations: &[(NaiveDate, &str, rust_decimal::Decimal)],
) {
    let payload_hash = payload_marker.to_string().repeat(64);
    let mut transaction = pool.begin().await.unwrap();
    let batch_id = sqlx::query(
        r#"INSERT INTO ecb_import_batches (requested_from, requested_through, endpoint)
           VALUES ($1, $2, 'test')
           RETURNING id"#,
    )
    .bind(from)
    .bind(through)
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
        .bind(rate_date)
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

#[tokio::test]
async fn ordinary_and_statement_lookups_use_different_date_boundaries() {
    let pool = setup_isolated_db().await;
    let friday = NaiveDate::from_ymd_opt(2026, 7, 3).unwrap();
    let monday = NaiveDate::from_ymd_opt(2026, 7, 6).unwrap();
    let tuesday = NaiveDate::from_ymd_opt(2026, 7, 7).unwrap();
    import_observations(
        &pool,
        friday,
        monday,
        'a',
        &[(friday, "USD", dec!(1.17)), (monday, "USD", dec!(1.18))],
    )
    .await;

    assert_eq!(rate_before(&pool, monday, "USD").await.unwrap().rate_date, friday);
    assert_eq!(rate_before(&pool, tuesday, "USD").await.unwrap().rate_date, monday);
    assert_eq!(
        rate_on_or_before(&pool, monday, "USD").await.unwrap().rate_date,
        monday
    );
}

#[tokio::test]
async fn currency_missing_from_expected_fixture_does_not_fall_back() {
    let pool = setup_isolated_db().await;
    let old_rate_date = NaiveDate::from_ymd_opt(2026, 7, 3).unwrap();
    let expected_rate_date = NaiveDate::from_ymd_opt(2026, 7, 6).unwrap();
    let transaction_date = NaiveDate::from_ymd_opt(2026, 7, 7).unwrap();
    import_observations(
        &pool,
        old_rate_date,
        expected_rate_date,
        'b',
        &[(old_rate_date, "HRK", dec!(7.5345))],
    )
    .await;

    let error = rate_before(&pool, transaction_date, "HRK")
        .await
        .unwrap_err();
    assert!(matches!(error, EcbError::UnsupportedCurrencyForDate { .. }));
}

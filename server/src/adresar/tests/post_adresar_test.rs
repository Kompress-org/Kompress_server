// src/adresar/tests/post_adresar_test.rs
use super::super::handlers::post_adresar;
use common::proto::multieko2::adresar::PostAdresarRequest;
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::env;

async fn setup_test_db() -> PgPool {
    dotenvy::from_filename(".env_test").ok();
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&env::var("TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();

    sqlx::migrate!()
        .run(&pool)
        .await
        .expect("Migrations failed");

    pool
}

#[tokio::test]
async fn test_create_adresar_success() {
    let pool = setup_test_db().await;

    let request = PostAdresarRequest {
        firma: "Test Company".into(),
        kz: "KZ123".into(),
        drc: "DRC456".into(),
        ulica: "Test Street".into(),
        psc: "12345".into(),
        mesto: "Test City".into(),
        stat: "Test Country".into(),
        banka: "Test Bank".into(),
        ucet: "123456789".into(),
        skladm: "Warehouse M".into(),
        ico: "12345678".into(),
        kontakt: "John Doe".into(),
        telefon: "+421123456789".into(),
        skladu: "Warehouse U".into(),
        fax: "+421123456700".into(),
    };

    let response = post_adresar(&pool, request).await.unwrap();

    // Verify response
    assert!(response.id > 0);
    assert_eq!(response.firma, "Test Company");
    assert_eq!(response.kz, "KZ123");
    assert_eq!(response.drc, "DRC456");
    assert_eq!(response.ulica, "Test Street");
    assert_eq!(response.psc, "12345");
    assert_eq!(response.mesto, "Test City");
    assert_eq!(response.stat, "Test Country");
    assert_eq!(response.banka, "Test Bank");
    assert_eq!(response.ucet, "123456789");
    assert_eq!(response.skladm, "Warehouse M");
    assert_eq!(response.ico, "12345678");
    assert_eq!(response.kontakt, "John Doe");
    assert_eq!(response.telefon, "+421123456789");
    assert_eq!(response.skladu, "Warehouse U");
    assert_eq!(response.fax, "+421123456700");

    // Verify database state
    let record = sqlx::query!("SELECT deleted FROM adresar WHERE id = $1", response.id)
        .fetch_one(&pool)
        .await
        .unwrap();

    assert!(!record.deleted);  // Verify deleted is false
}

#[tokio::test]
async fn test_create_adresar_required_fields() {
    let pool = setup_test_db().await;

    let request = PostAdresarRequest {
        firma: "Required Only".into(),
        ..Default::default()
    };

    let response = post_adresar(&pool, request).await.unwrap();

    assert!(response.id > 0);
    assert_eq!(response.firma, "Required Only");

    // Verify optional fields are empty
    assert_eq!(response.kz, "");
    assert_eq!(response.drc, "");
    assert_eq!(response.ulica, "");
    assert_eq!(response.psc, "");
    assert_eq!(response.mesto, "");
    assert_eq!(response.stat, "");
    assert_eq!(response.banka, "");
    assert_eq!(response.ucet, "");
    assert_eq!(response.skladm, "");
    assert_eq!(response.ico, "");
    assert_eq!(response.kontakt, "");
    assert_eq!(response.telefon, "");
    assert_eq!(response.skladu, "");
    assert_eq!(response.fax, "");
}

#[tokio::test]
async fn test_create_adresar_empty_firma() {
    let pool = setup_test_db().await;

    let request = PostAdresarRequest {
        firma: "".into(),
        ..Default::default()
    };

    let result = post_adresar(&pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn test_create_adresar_database_error() {
    // Create a valid pool but close it immediately to simulate a broken connection
    let pool = setup_test_db().await;
    pool.close().await;

    let request = PostAdresarRequest {
        firma: "Test".into(),
        ..Default::default()
    };

    let result = post_adresar(&pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
}

#[tokio::test]
async fn test_create_adresar_max_length_fields() {
    let pool = setup_test_db().await;

    let request = PostAdresarRequest {
        firma: "a".repeat(255),  // Assuming 255 is max length
        kz: "a".repeat(100),
        drc: "a".repeat(100),
        ulica: "a".repeat(100),
        psc: "a".repeat(20),
        mesto: "a".repeat(100),
        stat: "a".repeat(100),
        banka: "a".repeat(100),
        ucet: "a".repeat(100),
        skladm: "a".repeat(100),
        ico: "a".repeat(20),
        kontakt: "a".repeat(100),
        telefon: "a".repeat(20),
        skladu: "a".repeat(100),
        fax: "a".repeat(20),
    };

    let response = post_adresar(&pool, request).await.unwrap();

    assert!(response.id > 0);
    // Verify all fields were stored correctly
    assert_eq!(response.firma.len(), 255);
    assert_eq!(response.kz.len(), 100);
    // ... add similar assertions for other fields
}

#[tokio::test]
async fn test_create_adresar_special_characters() {
    let pool = setup_test_db().await;

    let request = PostAdresarRequest {
        firma: "Test & Company ©".into(),
        kz: "KZ-123/456".into(),
        drc: "Dr. Černý".into(),
        ulica: "Náměstí 28. října".into(),
        psc: "123 45".into(),
        mesto: "Praha 1".into(),
        stat: "Česká republika".into(),
        banka: "Banka & Spol.".into(),
        ucet: "123456-789/0100".into(),
        skladm: "Sklad #1".into(),
        ico: "12345678".into(),
        kontakt: "Jan Novák <jnovak@test.com>".into(),
        telefon: "+420 123 456 789".into(),
        skladu: "Sklad Ústí".into(),
        fax: "+420 123 456 700".into(),
    };

    let response = post_adresar(&pool, request).await.unwrap();

    assert!(response.id > 0);
    assert_eq!(response.firma, "Test & Company ©");
    assert_eq!(response.kz, "KZ-123/456");
    // ... verify other special character fields
}

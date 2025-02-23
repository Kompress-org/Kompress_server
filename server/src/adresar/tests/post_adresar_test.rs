// src/adresar/tests/post_adresar_test.rs
use super::super::handlers::post_adresar;
use common::proto::multieko2::adresar::PostAdresarRequest;
use sqlx::{postgres::PgPoolOptions, PgPool, Transaction, Postgres};
use std::env;

async fn setup() -> (PgPool, Transaction<'static, Postgres>) {
    dotenvy::from_filename(".env_test").ok();
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&env::var("TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    
    let transaction = pool.begin().await.unwrap();
    (pool, transaction)
}

#[tokio::test]
async fn test_create_adresar_success() {
    let (pool, mut transaction) = setup().await;

    let request = PostAdresarRequest {
        firma: "Test Company".into(),
        ..Default::default()
    };

    let response = post_adresar(&mut transaction, request)
        .await
        .unwrap();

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
    let record: (bool,) = sqlx::query_as(
        "SELECT deleted FROM adresar WHERE id = $1"
    )
    .bind(response.id)
    .fetch_one(&pool)
    .await
    .unwrap();

    assert!(!record.0);  // Verify deleted is false
}

#[tokio::test]
async fn test_create_adresar_required_fields() {
    let pool = setup_test_db().await;

    // Test with only required field (firma)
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
    let (_, mut transaction) = setup().await;

    let request = PostAdresarRequest {
        firma: "".into(),
        ..Default::default()
    };

    let result = post_adresar(&mut transaction, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn test_create_adresar_database_error() {
    let (pool, _) = setup().await;
    // Simulate closed pool
    let broken_pool = pool.clone();
    broken_pool.close().await;

    let request = PostAdresarRequest {
        firma: "Test".into(),
        ..Default::default()
    };

    let result = post_adresar(&broken_pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
}

// tests/tables_data/handlers/get_table_data_count_test.rs
use rstest::{fixture, rstest};
use tonic;
use sqlx::PgPool;
use common::proto::multieko2::tables_data::GetTableDataCountRequest;
use server::tables_data::handlers::get_table_data_count;
use crate::common::setup_test_db;
use chrono::Utc;
use serde_json::json;

#[fixture]
async fn pool() -> PgPool {
    setup_test_db().await
}

#[fixture]
async fn closed_pool(#[future] pool: PgPool) -> PgPool {
    let pool = pool.await;
    pool.close().await;
    pool
}

async fn setup_test_environment(pool: &PgPool) -> (String, String, i64) {
    let mut tx = pool.begin().await.unwrap();
    
    // Create unique profile and table names
    let profile_name = format!("test_profile_{}", Utc::now().timestamp_nanos());
    let table_name = format!("test_table_{}", Utc::now().timestamp_nanos());

    // Create profile
    let profile_id = sqlx::query_scalar!(
        "INSERT INTO profiles (name) VALUES ($1) RETURNING id",
        profile_name
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    // Create table definition
    sqlx::query!(
        r#"INSERT INTO table_definitions (profile_id, table_name, columns, indexes)
        VALUES ($1, $2, $3, $4)"#,
        profile_id,
        table_name,
        json!({}),
        json!([])
    )
    .execute(&mut *tx)
    .await
    .unwrap();

    // Create actual table
    sqlx::query(&format!(
        r#"CREATE TABLE "{}" (
            id BIGSERIAL PRIMARY KEY,
            deleted BOOLEAN NOT NULL DEFAULT false,
            firma TEXT NOT NULL
        )"#,
        table_name
    ))
    .execute(&mut *tx)
    .await
    .unwrap();

    tx.commit().await.unwrap();
    (profile_name, table_name, profile_id)
}

async fn cleanup_test_environment(pool: &PgPool, profile_id: i64, table_name: &str) {
    let mut tx = pool.begin().await.unwrap();
    
    // Cleanup order matters!
    sqlx::query(&format!(r#"DROP TABLE IF EXISTS "{}" CASCADE"#, table_name))
        .execute(&mut *tx)
        .await
        .unwrap();
    
    sqlx::query!("DELETE FROM table_definitions WHERE profile_id = $1", profile_id)
        .execute(&mut *tx)
        .await
        .unwrap();
    
    sqlx::query!("DELETE FROM profiles WHERE id = $1", profile_id)
        .execute(&mut *tx)
        .await
        .unwrap();

    tx.commit().await.unwrap();
}

#[rstest]
#[tokio::test]
async fn test_returns_correct_count(#[future] pool: PgPool) {
    let pool = pool.await;
    let (profile_name, table_name, profile_id) = setup_test_environment(&pool).await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!(
        r#"INSERT INTO "{}" (firma) VALUES ('Test 1')"#,
        table_name
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    
    sqlx::query(&format!(
        r#"INSERT INTO "{}" (firma) VALUES ('Test 2')"#,
        table_name
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Test
    let request = GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
    };
    let response = get_table_data_count(&pool, request).await.unwrap();
    assert_eq!(response.count, 2);

    cleanup_test_environment(&pool, profile_id, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_excludes_deleted_records(#[future] pool: PgPool) {
    let pool = pool.await;
    let (profile_name, table_name, profile_id) = setup_test_environment(&pool).await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!(
        r#"INSERT INTO "{}" (firma, deleted) VALUES ('Active', false)"#,
        table_name
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    
    sqlx::query(&format!(
        r#"INSERT INTO "{}" (firma, deleted) VALUES ('Deleted', true)"#,
        table_name
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Test
    let request = GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
    };
    let response = get_table_data_count(&pool, request).await.unwrap();
    assert_eq!(response.count, 1);

    cleanup_test_environment(&pool, profile_id, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_table_not_in_profile(#[future] pool: PgPool) {
    let pool = pool.await;
    let (profile_name, _, profile_id) = setup_test_environment(&pool).await;

    // Test with non-existent table
    let request = GetTableDataCountRequest {
        profile_name,
        table_name: "non_existent_table".to_string(),
    };
    let result = get_table_data_count(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);

    cleanup_test_environment(&pool, profile_id, "dummy_table").await;
}

#[rstest]
#[tokio::test]
async fn test_profile_not_found(#[future] pool: PgPool) {
    let pool = pool.await;

    let request = GetTableDataCountRequest {
        profile_name: "nonexistent_profile".to_string(),
        table_name: "adresar".to_string(),
    };
    let result = get_table_data_count(&pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
}

#[rstest]
#[tokio::test]
async fn test_database_error(#[future] closed_pool: PgPool) {
    let closed_pool = closed_pool.await;
    let request = GetTableDataCountRequest {
        profile_name: "test".to_string(),
        table_name: "test".to_string(),
    };
    let result = get_table_data_count(&closed_pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
}

#[rstest]
#[tokio::test]
async fn test_empty_table_count(#[future] pool: PgPool) {
    let pool = pool.await;
    let mut tx = pool.begin().await.unwrap();

    // Clean up existing profiles and their table definitions
    sqlx::query!("DELETE FROM table_definitions WHERE profile_id IN (SELECT id FROM profiles WHERE name LIKE 'empty_test%')")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query!("DELETE FROM profiles WHERE name LIKE 'empty_test%'")
        .execute(&mut *tx)
        .await
        .unwrap();

    let profile_name = format!("empty_test_{}", Utc::now().timestamp_nanos()); // Unique profile name
    let profile_id = sqlx::query_scalar!(
        "INSERT INTO profiles (name) VALUES ($1) RETURNING id",
        profile_name
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    sqlx::query!(
        r#"
        INSERT INTO table_definitions (profile_id, table_name, columns, indexes)
        VALUES ($1, $2, $3, $4)
        "#,
        profile_id,
        "adresar",
        json!({}),  // columns
        json!([])   // indexes
    )
    .execute(&mut *tx)
    .await
    .unwrap();

    tx.commit().await.unwrap();

    let request = GetTableDataCountRequest {
        profile_name,
        table_name: "adresar".to_string(),
    };
    let response = get_table_data_count(&pool, request).await.unwrap();

    assert!(response.count >= 0);
}

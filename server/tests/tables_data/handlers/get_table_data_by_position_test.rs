// tests/tables_data/handlers/get_table_data_by_position_test.rs
use rstest::{fixture, rstest};
use tonic;
use sqlx::PgPool;
use common::proto::multieko2::tables_data::GetTableDataByPositionRequest;
use server::tables_data::handlers::get_table_data_by_position;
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
    let now = Utc::now();
    let profile_name = format!("test_profile_{}", now.timestamp_nanos_opt().unwrap());
    let table_name = format!("test_table_{}", now.timestamp_nanos_opt().unwrap());
    
    // Start transaction
    let mut tx = pool.begin().await.unwrap();

    // Create profile
    let profile_id = sqlx::query_scalar!(
        "INSERT INTO profiles (name) VALUES ($1) RETURNING id",
        profile_name
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    // Create table definition with proper columns
    let columns_json = serde_json::json!([
        r#""id" BIGSERIAL PRIMARY KEY"#,
        r#""deleted" BOOLEAN NOT NULL DEFAULT FALSE"#,
        r#""firma" TEXT NOT NULL"#
    ]);

    sqlx::query!(
        r#"INSERT INTO table_definitions (profile_id, table_name, columns, indexes)
        VALUES ($1, $2, $3, $4)"#,
        profile_id,
        table_name,
        columns_json,  // Use proper columns array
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
async fn test_retrieves_correct_record_by_position(
    #[future] pool: PgPool,
) {
    let pool = pool.await;
    let (profile_name, table_name, profile_id) = setup_test_environment(&pool).await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    let id1: i64 = sqlx::query_scalar(&format!(
        r#"INSERT INTO "{}" (firma) VALUES ('Test 1') RETURNING id"#,
        table_name
    ))
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    let id2: i64 = sqlx::query_scalar(&format!(
        r#"INSERT INTO "{}" (firma) VALUES ('Test 2') RETURNING id"#,
        table_name
    ))
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Test position 1
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 1,
    };
    let response = get_table_data_by_position(&pool, request).await.unwrap();
    assert_eq!(response.data["id"], id1.to_string());

    // Test position 2
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 2,
    };
    let response = get_table_data_by_position(&pool, request).await.unwrap();
    assert_eq!(response.data["id"], id2.to_string());

    cleanup_test_environment(&pool, profile_id, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_excludes_deleted_records(
    #[future] pool: PgPool,
) {
    let pool = pool.await;
    let (profile_name, table_name, profile_id) = setup_test_environment(&pool).await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    let id1: i64 = sqlx::query_scalar(&format!(
        r#"INSERT INTO "{}" (firma) VALUES ('Test 1') RETURNING id"#,
        table_name
    ))
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    // Insert and delete a record
    let deleted_id: i64 = sqlx::query_scalar(&format!(
        r#"INSERT INTO "{}" (firma) VALUES ('Deleted') RETURNING id"#,
        table_name
    ))
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    let id2: i64 = sqlx::query_scalar(&format!(
        r#"INSERT INTO "{}" (firma) VALUES ('Test 2') RETURNING id"#,
        table_name
    ))
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    
    sqlx::query(&format!(
        r#"UPDATE "{}" SET deleted = true WHERE id = $1"#,
        table_name
    ))
    .bind(deleted_id)
    .execute(&mut *tx)
    .await
    .unwrap();

    tx.commit().await.unwrap();

    // Test positions
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 1,
    };
    let response = get_table_data_by_position(&pool, request).await.unwrap();
    assert_eq!(response.data["id"], id1.to_string());

    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 2,
    };
    let response = get_table_data_by_position(&pool, request).await.unwrap();
    assert_eq!(response.data["id"], id2.to_string());

    cleanup_test_environment(&pool, profile_id, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_invalid_position(
    #[future] pool: PgPool,
) {
    let pool = pool.await;
    let (profile_name, table_name, profile_id) = setup_test_environment(&pool).await;

    // Test position 0
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 0,
    };
    let result = get_table_data_by_position(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);

    // Test negative position
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: -1,
    };
    let result = get_table_data_by_position(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);

    cleanup_test_environment(&pool, profile_id, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_position_out_of_bounds(
    #[future] pool: PgPool,
) {
    let pool = pool.await;
    let (profile_name, table_name, profile_id) = setup_test_environment(&pool).await;

    // Insert one record
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!(
        r#"INSERT INTO "{}" (firma) VALUES ('Test 1')"#,
        table_name
    ))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Test position beyond count
    let request = GetTableDataByPositionRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        position: 2,
    };
    let result = get_table_data_by_position(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);

    cleanup_test_environment(&pool, profile_id, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_table_not_in_profile(
    #[future] pool: PgPool,
) {
    let pool = pool.await;
    let (profile_name, _, profile_id) = setup_test_environment(&pool).await;

    // Test with non-existent table
    let request = GetTableDataByPositionRequest {
        profile_name,
        table_name: "non_existent_table".to_string(),
        position: 1,
    };
    let result = get_table_data_by_position(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);

    cleanup_test_environment(&pool, profile_id, "dummy_table").await;
}

#[rstest]
#[tokio::test]
async fn test_profile_not_found(
    #[future] pool: PgPool,
) {
    let pool = pool.await;

    let request = GetTableDataByPositionRequest {
        profile_name: "nonexistent_profile".to_string(),
        table_name: "adresar".to_string(),
        position: 1,
    };
    let result = get_table_data_by_position(&pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
}

#[rstest]
#[tokio::test]
async fn test_database_error(
    #[future] closed_pool: PgPool,
) {
    let closed_pool = closed_pool.await;
    let request = GetTableDataByPositionRequest {
        profile_name: "test".to_string(),
        table_name: "test".to_string(),
        position: 1,
    };
    let result = get_table_data_by_position(&closed_pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
}

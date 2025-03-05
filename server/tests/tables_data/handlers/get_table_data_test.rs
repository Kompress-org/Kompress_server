// tests/tables_data/handlers/get_table_data_test.rs
use rstest::{fixture, rstest};
use server::tables_data::handlers::get_table_data;
use common::proto::multieko2::tables_data::{GetTableDataRequest, GetTableDataResponse};
use crate::common::setup_test_db;
use sqlx::{PgPool, Row};
use tonic;
use chrono::Utc;
use serde_json::json;
use std::collections::HashMap;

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

#[fixture]
async fn profile(#[future] pool: PgPool) -> (PgPool, String, i64) {
    let pool = pool.await;
    let profile_name = format!("TestProfile_{}", Utc::now().timestamp_nanos_opt().unwrap_or_default());
    
    let profile = sqlx::query!(
        "INSERT INTO profiles (name) VALUES ($1) RETURNING id",
        profile_name
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    
    (pool, profile_name, profile.id)
}

#[fixture]
async fn table_definition(#[future] profile: (PgPool, String, i64)) -> (PgPool, String, String, i64) {
    let (pool, profile_name, profile_id) = profile.await;
    let table_name = format!("test_table_{}", Utc::now().timestamp_nanos_opt().unwrap_or_default());

    // Define columns and indexes for the table
    let columns = json!([
        "\"name\" VARCHAR(255)",
        "\"age\" INTEGER",
        "\"email\" VARCHAR(100)",
        "\"is_active\" BOOLEAN"
    ]);
    let indexes = json!([]); // Add empty indexes array

    let table_def = sqlx::query!(
        "INSERT INTO table_definitions (profile_id, table_name, columns, indexes) VALUES ($1, $2, $3, $4) RETURNING id",
        profile_id,
        table_name,
        columns,
        indexes  // Add indexes to the insert
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    // Create actual table
    let create_table = format!(
        r#"
        CREATE TABLE "{}" (
            id BIGSERIAL PRIMARY KEY,
            deleted BOOLEAN NOT NULL DEFAULT false,
            firma TEXT NOT NULL,
            name VARCHAR(255),
            age INTEGER,
            email VARCHAR(100),
            is_active BOOLEAN
        )
        "#,
        table_name
    );

    sqlx::query(&create_table)
        .execute(&pool)
        .await
        .unwrap();

    (pool, profile_name, table_name, table_def.id)
}

#[fixture]
async fn regular_record(#[future] table_definition: (PgPool, String, String, i64)) -> (PgPool, String, String, i64) {
    let (pool, profile_name, table_name, _) = table_definition.await;

    // Insert a record with all fields
    let query = format!(
        r#"INSERT INTO "{}" (firma, name, age, email, is_active)
        VALUES ($1, $2, $3, $4, $5)
        RETURNING id"#,
        table_name
    );

    let record = sqlx::query(&query)
        .bind("Test Company")
        .bind("John Doe")
        .bind(30)
        .bind("john@example.com")
        .bind(true)
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");
    (pool, profile_name, table_name, id)
}

#[fixture]
async fn null_fields_record(#[future] table_definition: (PgPool, String, String, i64)) -> (PgPool, String, String, i64) {
    let (pool, profile_name, table_name, _) = table_definition.await;

    // Insert a record with only required fields
    let query = format!(
        r#"INSERT INTO "{}" (firma)
        VALUES ($1)
        RETURNING id"#,
        table_name
    );

    let record = sqlx::query(&query)
        .bind("Null Fields Company")
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");
    (pool, profile_name, table_name, id)
}

#[fixture]
async fn deleted_record(#[future] table_definition: (PgPool, String, String, i64)) -> (PgPool, String, String, i64) {
    let (pool, profile_name, table_name, _) = table_definition.await;

    // Insert a deleted record
    let query = format!(
        r#"INSERT INTO "{}" (firma, deleted)
        VALUES ($1, true)
        RETURNING id"#,
        table_name
    );

    let record = sqlx::query(&query)
        .bind("Deleted Company")
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");
    (pool, profile_name, table_name, id)
}

async fn assert_response_matches(pool: &PgPool, table_name: &str, id: i64, response: &HashMap<String, String>) {
    let columns = format!(
        "id, deleted, firma, name, age, email, is_active"
    );
    let query = format!(r#"SELECT {} FROM "{}" WHERE id = $1"#, columns, table_name);
    
    let row = sqlx::query(&query)
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap();

    assert_eq!(row.get::<i64, _>("id").to_string(), response["id"]);
    assert_eq!(row.get::<bool, _>("deleted").to_string(), response["deleted"]);
    assert_eq!(row.get::<String, _>("firma"), response["firma"]);
    
    // Check optional fields
    let name: Option<String> = row.try_get("name").unwrap_or(None);
    assert_eq!(name.unwrap_or_default(), response["name"]);
    
    let age: Option<i32> = row.try_get("age").unwrap_or(None);
    assert_eq!(age.map(|v| v.to_string()).unwrap_or_default(), response["age"]);
    
    let email: Option<String> = row.try_get("email").unwrap_or(None);
    assert_eq!(email.unwrap_or_default(), response["email"]);
    
    let is_active: Option<bool> = row.try_get("is_active").unwrap_or(None);
    assert_eq!(is_active.map(|v| v.to_string()).unwrap_or_default(), response["is_active"]);
}

async fn cleanup_test_data(pool: &PgPool, table_name: &str) {
    let _ = sqlx::query(&format!(r#"DROP TABLE IF EXISTS "{}" CASCADE"#, table_name))
        .execute(pool)
        .await;
        
    let _ = sqlx::query!("DELETE FROM table_definitions WHERE table_name = $1", table_name)
        .execute(pool)
        .await;
}

#[rstest]
#[tokio::test]
async fn test_get_table_data_success(
    #[future] regular_record: (PgPool, String, String, i64),
) {
    let (pool, profile_name, table_name, id) = regular_record.await;
    
    let request = GetTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        id,
    };
    
    let response = get_table_data(&pool, request).await.unwrap();

    assert_eq!(response.data["id"], id.to_string());
    assert_eq!(response.data["firma"], "Test Company");
    assert_eq!(response.data["name"], "John Doe");
    assert_eq!(response.data["age"], "30");
    assert_eq!(response.data["email"], "john@example.com");
    assert_eq!(response.data["is_active"], "true");
    assert_eq!(response.data["deleted"], "false");
    
    assert_response_matches(&pool, &table_name, id, &response.data).await;
    
    cleanup_test_data(&pool, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_get_optional_fields_null(
    #[future] null_fields_record: (PgPool, String, String, i64),
) {
    let (pool, profile_name, table_name, id) = null_fields_record.await;
    
    let request = GetTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let response = get_table_data(&pool, request).await.unwrap();

    assert_eq!(response.data["name"], "");
    assert_eq!(response.data["age"], "");
    assert_eq!(response.data["email"], "");
    assert_eq!(response.data["is_active"], "");
    assert_eq!(response.data["deleted"], "false");
    
    assert_response_matches(&pool, &table_name, id, &response.data).await;
    
    cleanup_test_data(&pool, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_get_nonexistent_id(
    #[future] table_definition: (PgPool, String, String, i64),
) {
    let (pool, profile_name, table_name, _) = table_definition.await;
    
    let request = GetTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        id: 9999,
    };

    let result = get_table_data(&pool, request).await;
    
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
    
    cleanup_test_data(&pool, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_get_deleted_record(
    #[future] deleted_record: (PgPool, String, String, i64),
) {
    let (pool, profile_name, table_name, id) = deleted_record.await;
    
    let request = GetTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let result = get_table_data(&pool, request).await;
    
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
    
    cleanup_test_data(&pool, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_get_database_error(
    #[future] closed_pool: PgPool,
) {
    let closed_pool = closed_pool.await;
    
    let request = GetTableDataRequest {
        profile_name: "test".into(),
        table_name: "test".into(),
        id: 1,
    };

    let result = get_table_data(&closed_pool, request).await;
    
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
}

#[rstest]
#[tokio::test]
async fn test_get_special_characters(
    #[future] table_definition: (PgPool, String, String, i64),
) {
    let (pool, profile_name, table_name, _) = table_definition.await;

    let query = format!(
        r#"INSERT INTO "{}" (firma, name, email)
        VALUES ($1, $2, $3)
        RETURNING id"#,
        table_name
    );

    let record = sqlx::query(&query)
        .bind("Test Company")
        .bind("Náměstí ČR")
        .bind("čšěř@example.com")
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");

    let request = GetTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let response = get_table_data(&pool, request).await.unwrap();

    assert_eq!(response.data["name"], "Náměstí ČR");
    assert_eq!(response.data["email"], "čšěř@example.com");
    
    assert_response_matches(&pool, &table_name, id, &response.data).await;
    
    cleanup_test_data(&pool, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_get_max_length_fields(
    #[future] table_definition: (PgPool, String, String, i64),
) {
    let (pool, profile_name, table_name, _) = table_definition.await;

    let long_name = "a".repeat(255);
    let query = format!(
        r#"INSERT INTO "{}" (firma, name)
        VALUES ($1, $2)
        RETURNING id"#,
        table_name
    );

    let record = sqlx::query(&query)
        .bind("Test Company")
        .bind(&long_name)
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");

    let request = GetTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let response = get_table_data(&pool, request).await.unwrap();

    assert_eq!(response.data["name"], long_name);
    assert_eq!(response.data["name"].len(), 255);
    
    assert_response_matches(&pool, &table_name, id, &response.data).await;
    
    cleanup_test_data(&pool, &table_name).await;
}

#[rstest]
#[tokio::test]
async fn test_get_invalid_profile(
    #[future] pool: PgPool,
) {
    let pool = pool.await;
    
    let request = GetTableDataRequest {
        profile_name: "non_existent_profile".into(),
        table_name: "test_table".into(),
        id: 1,
    };

    let result = get_table_data(&pool, request).await;
    
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
}

#[rstest]
#[tokio::test]
async fn test_get_invalid_table(
    #[future] profile: (PgPool, String, i64),
) {
    let (pool, profile_name, _) = profile.await;
    
    let request = GetTableDataRequest {
        profile_name,
        table_name: "non_existent_table".into(),
        id: 1,
    };

    let result = get_table_data(&pool, request).await;
    
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
}

#[rstest]
#[tokio::test]
async fn test_get_invalid_column(
    #[future] regular_record: (PgPool, String, String, i64),
) {
    let (pool, profile_name, table_name, id) = regular_record.await;
    
    let request = GetTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let result = get_table_data(&pool, request).await;
    
    assert!(result.is_ok()); // Should still succeed as we're not filtering columns
    
    cleanup_test_data(&pool, &table_name).await;
}

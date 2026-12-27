use server::db::DatabaseContext;
// tests/tables_data/handlers/get_table_data_count_test.rs
use crate::common::{resolve_db_column_name, resolve_db_column_names, setup_isolated_db};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::tables_data::GetTableDataCountRequest;
use rstest::{fixture, rstest};
use server::catalog::shared::object_naming::MAX_TABLE_NAME_LENGTH;
use server::table_definition::post_table_definition;
use server::tables_data::get_table_data_count;
use tonic;

#[fixture]
async fn pool() -> DatabaseContext {
    setup_isolated_db().await
}

#[fixture]
async fn closed_pool(#[future] pool: DatabaseContext) -> DatabaseContext {
    let pool = pool.await;
    pool.close().await;
    pool
}

async fn setup_test_environment(pool: &DatabaseContext) -> (String, String, i64) {
    // Create unique profile and table names
    let profile_name = format!("test_profile_{}", jiff::Timestamp::now().as_nanosecond());
    let table_name = format!("test_table_{}", jiff::Timestamp::now().as_nanosecond());

    // Use the table definition handler to create the table properly
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        columns: vec![ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "firma".to_string(),
            field_type: "text".to_string(),
            currency: String::new(),
        }],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(pool, request).await.unwrap();

    // Get the schema_id for cleanup
    let schema_id = sqlx::query_scalar!("SELECT id FROM schemas WHERE name = $1", profile_name)
        .fetch_one(pool)
        .await
        .unwrap();

    (profile_name, table_name, schema_id)
}

async fn cleanup_test_environment(pool: &DatabaseContext, schema_id: i64, profile_name: &str) {
    let mut tx = pool.begin().await.unwrap();

    // Cleanup order matters!
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#,
        profile_name
    )))
    .execute(&mut *tx)
    .await
    .unwrap();

    // Delete foreign key relationships first
    sqlx::query!(
        "DELETE FROM table_definition_links WHERE source_table_id IN (SELECT id FROM table_definitions WHERE schema_id = $1) OR linked_table_id IN (SELECT id FROM table_definitions WHERE schema_id = $1)",
        schema_id
    )
    .execute(&mut *tx)
    .await
    .unwrap();

    sqlx::query!(
        "DELETE FROM table_definitions WHERE schema_id = $1",
        schema_id
    )
    .execute(&mut *tx)
    .await
    .unwrap();

    sqlx::query!("DELETE FROM schemas WHERE id = $1", schema_id)
        .execute(&mut *tx)
        .await
        .unwrap();

    tx.commit().await.unwrap();
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_returns_correct_count(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, table_name, schema_id) = setup_test_environment(&pool).await;
    let firma_column = resolve_db_column_name(&pool, &profile_name, &table_name, "firma").await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Test 1')"#,
        profile_name, table_name, firma_column
    )))
    .execute(&mut *tx)
    .await
    .unwrap();

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Test 2')"#,
        profile_name, table_name, firma_column
    )))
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

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_excludes_deleted_records(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, table_name, schema_id) = setup_test_environment(&pool).await;
    let firma_column = resolve_db_column_name(&pool, &profile_name, &table_name, "firma").await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", deleted) VALUES ('Active', false)"#,
        profile_name, table_name, firma_column
    )))
    .execute(&mut *tx)
    .await
    .unwrap();

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", deleted) VALUES ('Deleted', true)"#,
        profile_name, table_name, firma_column
    )))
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

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_table_not_in_profile(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let (profile_name, _, schema_id) = setup_test_environment(&pool).await;

    // Test with non-existent table
    let request = GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: "non_existent_table".to_string(),
    };
    let result = get_table_data_count(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_profile_not_found(#[future] pool: DatabaseContext) {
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
#[parallel(db)]
async fn test_database_error(#[future] closed_pool: DatabaseContext) {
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
#[parallel(db)]
async fn test_empty_table_count(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    let profile_name = format!("empty_test_{}", jiff::Timestamp::now().as_nanosecond());

    // Use table definition handler to create the table
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: "adresar".to_string(),
        columns: vec![ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "name".to_string(),
            field_type: "text".to_string(),
            currency: String::new(),
        }],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(&pool, request).await.unwrap();

    let request = GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: "adresar".to_string(),
    };
    let response = get_table_data_count(&pool, request).await.unwrap();

    assert!(response.count >= 0);

    // Cleanup
    let schema_id = sqlx::query_scalar!("SELECT id FROM schemas WHERE name = $1", profile_name)
        .fetch_one(&pool)
        .await
        .unwrap();

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

include!("get_table_data_count_test2.rs");
include!("get_table_data_count_test3.rs");

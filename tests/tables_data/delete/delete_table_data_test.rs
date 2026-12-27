use server::db::DatabaseContext;
// tests/tables_data/handlers/delete_table_data_test.rs

use futures::future::join_all;
use common::cell_input::value_writes;
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use rand::RngExt;
use rand::distr::Alphanumeric;
use rstest::{fixture, rstest};
use sqlx::Row;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc}; // Corrected import

// Common imports from other modules
use crate::common::{resolve_db_column_name, resolve_db_column_names, setup_isolated_db};
use common::proto::kompress::table_definition::{
    ColumnDefinition as TableColumnDefinition, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::{
    SaveRowVersionRequest, DeleteTableDataRequest, DeleteTableDataResponse, PostTableDataRequest,
    PutTableDataRequest,
};
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::tables_data::{
    save_row_version, delete_table_data as delete_table_data_handler, post_table_data,
    put_table_data,
};
use uuid::Uuid;

lazy_static::lazy_static! {
    static ref TEST_MUTEX: Arc<Mutex<()>> = Arc::new(Mutex::new(()));
}

// ========= Test Helpers =========

fn generate_unique_id() -> String {
    rand::rng() // Corrected function call
        .sample_iter(&Alphanumeric)
        .take(8)
        .map(char::from)
        .collect::<String>()
        .to_lowercase()
}

fn string_to_proto_value(s: &str) -> Value {
    Value {
        kind: Some(Kind::Text(s.to_string())),
    }
}

async fn create_test_indexer_channel() -> mpsc::Sender<IndexCommand> {
    let (tx, mut rx) = mpsc::channel(100);

    tokio::spawn(async move { while rx.recv().await.is_some() {} });

    tx
}

async fn delete_table_data(
    db_pool: &DatabaseContext,
    request: DeleteTableDataRequest,
) -> Result<DeleteTableDataResponse, tonic::Status> {
    let indexer_tx = create_test_indexer_channel().await;
    delete_table_data_handler(db_pool, request, &indexer_tx, None).await
}

async fn db_column_for(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    display_name: &str,
) -> String {
    resolve_db_column_name(pool, profile_name, table_name, display_name).await
}

async fn db_columns_for(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    display_names: &[&str],
) -> Vec<String> {
    resolve_db_column_names(pool, profile_name, table_name, display_names).await
}

// ========= Fixtures =========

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

#[fixture]
async fn existing_profile(#[future] pool: DatabaseContext) -> (DatabaseContext, String, i64) {
    let pool = pool.await;
    let profile_name = format!("testprofile_{}", jiff::Timestamp::now().as_nanosecond());

    // FIX: The table is `schemas`, not `profiles`.
    let profile = sqlx::query!(
        "INSERT INTO schemas (name) VALUES ($1) RETURNING id",
        profile_name
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    (pool, profile_name, profile.id)
}

#[fixture]
async fn existing_table(
    #[future] existing_profile: (DatabaseContext, String, i64),
) -> (DatabaseContext, String, i64, String) {
    let (pool, profile_name, schema_id) = existing_profile.await;
    let table_name = format!("test_table_{}", jiff::Timestamp::now().as_nanosecond());

    // Use post_table_definition instead of manual table creation
    let table_def_request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        columns: vec![TableColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "test_data".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(&pool, table_def_request)
        .await
        .unwrap();
    (pool, profile_name, schema_id, table_name)
}

#[fixture]
async fn existing_record(
    #[future] existing_table: (DatabaseContext, String, i64, String),
) -> (DatabaseContext, String, String, i64) {
    let (pool, profile_name, _schema_id, table_name) = existing_table.await;

    let mut data = HashMap::new();
    data.insert(
        "test_data".to_string(),
        string_to_proto_value("Test Record"),
    );

    let post_req = PostTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        data: value_writes(data),
    };

    let (indexer_tx, _indexer_rx) = mpsc::channel(1);
    let response = post_table_data(&pool, post_req, &indexer_tx).await.unwrap();

    (pool, profile_name, table_name, response.inserted_id)
}

#[fixture]
async fn existing_deleted_record(
    #[future] existing_table: (DatabaseContext, String, i64, String),
) -> (DatabaseContext, String, String, i64) {
    let (pool, profile_name, _schema_id, table_name) = existing_table.await;

    // First create a record
    let mut data = HashMap::new();
    data.insert(
        "test_data".to_string(),
        string_to_proto_value("Test Deleted Record"),
    );

    let post_req = PostTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        data: value_writes(data),
    };

    let (indexer_tx, _indexer_rx) = mpsc::channel(1);
    let response = post_table_data(&pool, post_req, &indexer_tx).await.unwrap();
    let record_id = response.inserted_id;

    // Then delete it
    let delete_req = DeleteTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        record_id,
        expected_revision: 1,
    };
    delete_table_data(&pool, delete_req).await.unwrap();

    (pool, profile_name, table_name, record_id)
}

// New fixture for advanced tests
#[derive(Clone)]
struct AdvancedDeleteContext {
    pool: DatabaseContext,
    profile_name: String,
    category_table: String,
    product_table: String,
    indexer_tx: mpsc::Sender<IndexCommand>,
    indexer_rx: Arc<tokio::sync::Mutex<mpsc::Receiver<IndexCommand>>>,
}

#[fixture]
async fn advanced_delete_context() -> AdvancedDeleteContext {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("adv_del_profile_{}", unique_id);
    let category_table = format!("categories_adv_del_{}", unique_id);
    let product_table = format!("products_adv_del_{}", unique_id);

    let category_def = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: category_table.clone(),
        columns: vec![TableColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "name".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, category_def).await.unwrap();

    let product_def = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: product_table.clone(),
        columns: vec![
            TableColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32,
                linked_value: None,
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                required: false,
                unique: false,
                name: category_table.to_string(),
                field_type: format!("link({})", category_table),
                rounding: 0,
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
            },
            TableColumnDefinition {
                link_conditions: Vec::new(),
                link_mode: 0,
                linked_value: None,
                child_reference: None,
                accounting: None,
                exchange_rate: None,
                row_currency: None,
                ledger_postings: Vec::new(),
                required: false,
                unique: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: 0,
                name: "name".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, product_def).await.unwrap();

    let (tx, rx) = mpsc::channel(100);
    AdvancedDeleteContext {
        pool,
        profile_name,
        category_table,
        product_table,
        indexer_tx: tx,
        indexer_rx: Arc::new(tokio::sync::Mutex::new(rx)),
    }
}

// ========= Basic Tests (from your original file) =========

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_delete_table_data_success(
    #[future] existing_record: (DatabaseContext, String, String, i64),
) {
    let (pool, profile_name, table_name, record_id) = existing_record.await;
    let request = DeleteTableDataRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        record_id,
        expected_revision: 1,
    };
    let response = delete_table_data(&pool, request).await.unwrap();
    assert!(response.success);

    let query = format!(
        "SELECT deleted FROM \"{}\".\"{}\" WHERE id = $1",
        profile_name, table_name
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(record_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(row.get::<bool, _>("deleted"));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_delete_table_data_profile_not_found(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let request = DeleteTableDataRequest {
        profile_name: "NonExistentProfile".to_string(),
        table_name: "test_table".to_string(),
        record_id: 1,
        expected_revision: 1,
    };
    let result = delete_table_data(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_delete_table_data_table_not_found(
    #[future] existing_profile: (DatabaseContext, String, i64),
) {
    let (pool, profile_name, _) = existing_profile.await;
    let request = DeleteTableDataRequest {
        profile_name,
        table_name: "non_existent_table".to_string(),
        record_id: 1,
        expected_revision: 1,
    };
    let result = delete_table_data(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_delete_table_data_record_not_found(
    #[future] existing_table: (DatabaseContext, String, i64, String),
) {
    let (pool, profile_name, _, table_name) = existing_table.await;
    let request = DeleteTableDataRequest {
        profile_name,
        table_name: table_name.clone(),
        record_id: 9999,
        expected_revision: 1,
    };
    let error = delete_table_data(&pool, request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_delete_table_data_already_deleted(
    #[future] existing_deleted_record: (DatabaseContext, String, String, i64),
) {
    let (pool, profile_name, table_name, record_id) = existing_deleted_record.await;
    let request = DeleteTableDataRequest {
        profile_name,
        table_name: table_name.clone(),
        record_id,
        expected_revision: 1,
    };
    let error = delete_table_data(&pool, request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("was deleted after it was loaded"));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_delete_table_data_database_error(#[future] closed_pool: DatabaseContext) {
    let closed_pool = closed_pool.await;
    let request = DeleteTableDataRequest {
        profile_name: "test".to_string(),
        table_name: "test".to_string(),
        record_id: 1,
        expected_revision: 1,
    };
    let result = delete_table_data(&closed_pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
}

// Include the new, more advanced tests
include!("delete_table_data_test2.rs");
include!("delete_table_data_test3.rs");

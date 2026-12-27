use server::db::DatabaseContext;
// tests/tables_data/handlers/get_table_data_test.rs
use crate::common::{resolve_db_column_name, resolve_db_column_names, setup_isolated_db};
use common::proto::kompress::table_definition::{
    ColumnDefinition as TableColumnDefinition, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::GetTableDataRequest;
use common::proto::kompress::tables_data::PostTableDataRequest;
use futures::future::join_all;
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use rand::RngExt;
use rand::distr::Alphanumeric;
use rstest::{fixture, rstest};
use server::table_definition::post_table_definition;
use server::tables_data::get_table_data;
use server::tables_data::post_table_data;
use sqlx::Row;
use std::collections::HashMap;
use tokio::sync::mpsc;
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

#[fixture]
async fn schema(#[future] pool: DatabaseContext) -> (DatabaseContext, String, i64) {
    let pool = pool.await;
    let schema_name = format!("testschema_{}", jiff::Timestamp::now().as_nanosecond());

    // Insert into schemas table instead of profiles
    let schema = sqlx::query!(
        "INSERT INTO schemas (name) VALUES ($1) RETURNING id",
        schema_name
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    // Create the actual PostgreSQL schema
    let create_schema_sql = format!("CREATE SCHEMA IF NOT EXISTS \"{}\"", schema_name);
    sqlx::query(sqlx::AssertSqlSafe(create_schema_sql.as_str()))
        .execute(&pool)
        .await
        .unwrap();

    (pool, schema_name, schema.id)
}

#[fixture]
async fn table_definition(
    #[future] schema: (DatabaseContext, String, i64),
) -> (DatabaseContext, String, String, i64) {
    let (pool, schema_name, schema_id) = schema.await;
    let table_name = format!("test_table_{}", jiff::Timestamp::now().as_nanosecond());

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: schema_name.clone(),
            table_name: table_name.clone(),
            columns: vec![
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
                    name: "age".into(),
                    field_type: "int".into(),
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
                    name: "email".into(),
                    field_type: "text".into(),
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
                    name: "is_active".into(),
                    field_type: "boolean".into(),
                    currency: String::new(),
                },
            ],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: Vec::new(),
        },
    )
    .await
    .unwrap();

    let table_def_id = sqlx::query_scalar!(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
        schema_id,
        table_name
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    (pool, schema_name, table_name, table_def_id)
}

#[fixture]
async fn regular_record(
    #[future] table_definition: (DatabaseContext, String, String, i64),
) -> (DatabaseContext, String, String, i64) {
    let (pool, schema_name, table_name, _) = table_definition.await;

    // Insert a record with all fields
    let qualified_table = format!("\"{}\".\"{}\"", schema_name, table_name);
    let physical_columns = resolve_db_column_names(
        &pool,
        &schema_name,
        &table_name,
        &["name", "age", "email", "is_active"],
    )
    .await;
    let query = format!(
        r#"INSERT INTO {} ("{}", "{}", "{}", "{}")
        VALUES ($1, $2, $3, $4)
        RETURNING id"#,
        qualified_table,
        physical_columns[0],
        physical_columns[1],
        physical_columns[2],
        physical_columns[3]
    );

    let record = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind("John Doe")
        .bind(30)
        .bind("john@example.com")
        .bind(true)
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");
    (pool, schema_name, table_name, id)
}

#[fixture]
async fn null_fields_record(
    #[future] table_definition: (DatabaseContext, String, String, i64),
) -> (DatabaseContext, String, String, i64) {
    let (pool, schema_name, table_name, _) = table_definition.await;

    // Insert a record with only basic fields (all others will be NULL)
    let qualified_table = format!("\"{}\".\"{}\"", schema_name, table_name);
    let query = format!(
        r#"INSERT INTO {} DEFAULT VALUES
        RETURNING id"#,
        qualified_table
    );

    let record = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");
    (pool, schema_name, table_name, id)
}

#[fixture]
async fn deleted_record(
    #[future] table_definition: (DatabaseContext, String, String, i64),
) -> (DatabaseContext, String, String, i64) {
    let (pool, schema_name, table_name, _) = table_definition.await;

    // Insert a deleted record
    let qualified_table = format!("\"{}\".\"{}\"", schema_name, table_name);
    let query = format!(
        r#"INSERT INTO {} (deleted)
        VALUES (true)
        RETURNING id"#,
        qualified_table
    );

    let record = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(true)
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");
    (pool, schema_name, table_name, id)
}

async fn assert_response_matches(
    pool: &DatabaseContext,
    schema_name: &str,
    table_name: &str,
    id: i64,
    response: &HashMap<String, String>,
) {
    let qualified_table = format!("\"{}\".\"{}\"", schema_name, table_name);
    let physical_columns = resolve_db_column_names(
        pool,
        schema_name,
        table_name,
        &["name", "age", "email", "is_active"],
    )
    .await;
    let columns = format!(
        r#"id, deleted, "{}" AS name, "{}" AS age, "{}" AS email, "{}" AS is_active"#,
        physical_columns[0], physical_columns[1], physical_columns[2], physical_columns[3]
    );
    let query = format!(
        r#"SELECT {} FROM {} WHERE id = $1"#,
        columns, qualified_table
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap();

    assert_eq!(row.get::<i64, _>("id").to_string(), response["id"]);
    assert_eq!(
        row.get::<bool, _>("deleted").to_string(),
        response["deleted"]
    );

    // Check optional fields
    let name: Option<String> = row.try_get("name").unwrap_or(None);
    assert_eq!(name.unwrap_or_default(), response["name"]);

    let age: Option<i32> = row.try_get("age").unwrap_or(None);
    assert_eq!(
        age.map(|v| v.to_string()).unwrap_or_default(),
        response["age"]
    );

    let email: Option<String> = row.try_get("email").unwrap_or(None);
    assert_eq!(email.unwrap_or_default(), response["email"]);

    let is_active: Option<bool> = row.try_get("is_active").unwrap_or(None);
    assert_eq!(
        is_active.map(|v| v.to_string()).unwrap_or_default(),
        response["is_active"]
    );
}

async fn cleanup_test_data(pool: &DatabaseContext, schema_name: &str, table_name: &str) {
    let qualified_table = format!("\"{}\".\"{}\"", schema_name, table_name);
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"DROP TABLE IF EXISTS {} CASCADE"#,
        qualified_table
    )))
    .execute(pool)
    .await;

    let _ = sqlx::query!(
        "DELETE FROM table_definitions WHERE table_name = $1",
        table_name
    )
    .execute(pool)
    .await;

    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"DROP SCHEMA IF EXISTS "{}" CASCADE"#,
        schema_name
    )))
    .execute(pool)
    .await;

    let _ = sqlx::query!("DELETE FROM schemas WHERE name = $1", schema_name)
        .execute(pool)
        .await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_get_table_data_success(
    #[future] regular_record: (DatabaseContext, String, String, i64),
) {
    let (pool, schema_name, table_name, id) = regular_record.await;

    let request = GetTableDataRequest {
        profile_name: schema_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let response = get_table_data(&pool, request).await.unwrap();

    assert_eq!(response.data["id"], id.to_string());
    assert_eq!(response.data["name"], "John Doe");
    assert_eq!(response.data["age"], "30");
    assert_eq!(response.data["email"], "john@example.com");
    assert_eq!(response.data["is_active"], "true");
    assert_eq!(response.data["deleted"], "false");

    assert_response_matches(&pool, &schema_name, &table_name, id, &response.data).await;

    cleanup_test_data(&pool, &schema_name, &table_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_get_optional_fields_null(
    #[future] null_fields_record: (DatabaseContext, String, String, i64),
) {
    let (pool, schema_name, table_name, id) = null_fields_record.await;

    let request = GetTableDataRequest {
        profile_name: schema_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let response = get_table_data(&pool, request).await.unwrap();

    assert_eq!(response.data["name"], "");
    assert_eq!(response.data["age"], "");
    assert_eq!(response.data["email"], "");
    assert_eq!(response.data["is_active"], "");
    assert_eq!(response.data["deleted"], "false");

    assert_response_matches(&pool, &schema_name, &table_name, id, &response.data).await;

    cleanup_test_data(&pool, &schema_name, &table_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_get_nonexistent_id(
    #[future] table_definition: (DatabaseContext, String, String, i64),
) {
    let (pool, schema_name, table_name, _) = table_definition.await;

    let request = GetTableDataRequest {
        profile_name: schema_name.clone(),
        table_name: table_name.clone(),
        id: 9999,
    };

    let result = get_table_data(&pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);

    cleanup_test_data(&pool, &schema_name, &table_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_get_deleted_record(#[future] deleted_record: (DatabaseContext, String, String, i64)) {
    let (pool, schema_name, table_name, id) = deleted_record.await;

    let request = GetTableDataRequest {
        profile_name: schema_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let result = get_table_data(&pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);

    cleanup_test_data(&pool, &schema_name, &table_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_get_database_error(#[future] closed_pool: DatabaseContext) {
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
#[parallel(db)]
async fn test_get_special_characters(
    #[future] table_definition: (DatabaseContext, String, String, i64),
) {
    let (pool, schema_name, table_name, _) = table_definition.await;

    let qualified_table = format!("\"{}\".\"{}\"", schema_name, table_name);
    let physical_columns =
        resolve_db_column_names(&pool, &schema_name, &table_name, &["name", "email"]).await;
    let query = format!(
        r#"INSERT INTO {} ("{}", "{}")
        VALUES ($1, $2)
        RETURNING id"#,
        qualified_table, physical_columns[0], physical_columns[1]
    );

    let record = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind("Náměstí ČR")
        .bind("čšěř@example.com")
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");

    let request = GetTableDataRequest {
        profile_name: schema_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let response = get_table_data(&pool, request).await.unwrap();

    assert_eq!(response.data["name"], "Náměstí ČR");
    assert_eq!(response.data["email"], "čšěř@example.com");

    assert_response_matches(&pool, &schema_name, &table_name, id, &response.data).await;

    cleanup_test_data(&pool, &schema_name, &table_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_get_max_length_fields(
    #[future] table_definition: (DatabaseContext, String, String, i64),
) {
    let (pool, schema_name, table_name, _) = table_definition.await;

    let long_name = "a".repeat(255);
    let qualified_table = format!("\"{}\".\"{}\"", schema_name, table_name);
    let name_column = resolve_db_column_name(&pool, &schema_name, &table_name, "name").await;
    let query = format!(
        r#"INSERT INTO {} ("{}")
        VALUES ($1)
        RETURNING id"#,
        qualified_table, name_column
    );

    let record = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(&long_name)
        .fetch_one(&pool)
        .await
        .unwrap();

    let id: i64 = record.get("id");

    let request = GetTableDataRequest {
        profile_name: schema_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let response = get_table_data(&pool, request).await.unwrap();

    assert_eq!(response.data["name"], long_name);
    assert_eq!(response.data["name"].len(), 255);

    assert_response_matches(&pool, &schema_name, &table_name, id, &response.data).await;

    cleanup_test_data(&pool, &schema_name, &table_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_get_invalid_profile(#[future] pool: DatabaseContext) {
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
#[parallel(db)]
async fn test_get_invalid_table(#[future] schema: (DatabaseContext, String, i64)) {
    let (pool, schema_name, _) = schema.await;

    let request = GetTableDataRequest {
        profile_name: schema_name.clone(),
        table_name: "non_existent_table".into(),
        id: 1,
    };

    let result = get_table_data(&pool, request).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound);

    cleanup_test_data(&pool, &schema_name, "non_existent_table").await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_get_invalid_column(#[future] regular_record: (DatabaseContext, String, String, i64)) {
    let (pool, schema_name, table_name, id) = regular_record.await;

    let request = GetTableDataRequest {
        profile_name: schema_name.clone(),
        table_name: table_name.clone(),
        id,
    };

    let result = get_table_data(&pool, request).await;

    assert!(result.is_ok()); // Should still succeed as we're not filtering columns

    cleanup_test_data(&pool, &schema_name, &table_name).await;
}

include!("get_table_data_test2.rs");

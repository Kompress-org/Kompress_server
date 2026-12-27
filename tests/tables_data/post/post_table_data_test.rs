use server::db::DatabaseContext;
// tests/tables_data/handlers/post_table_data_test.rs
use crate::common::{resolve_db_column_name, resolve_db_column_names, setup_isolated_db};
use common::cell_input::value_writes;
use common::proto::kompress::table_definition::{
    ColumnDefinition as TableColumnDefinition, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::{PostTableDataRequest, PostTableDataResponse};
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use rand::RngExt;
use rand::distr::Alphanumeric;
use rstest::{fixture, rstest};
use server::search::IndexCommand;
#[cfg(feature = "tantivy")]
use server::search::indexer_task;
use server::table_definition::post_table_definition;
use server::tables_data::post_table_data;
use sqlx::Row;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tonic;

// Helper function to generate unique identifiers for test isolation
fn generate_unique_id() -> String {
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(8)
        .map(char::from)
        .collect::<String>()
        .to_lowercase()
}

// Helper function to convert string to protobuf Value
fn string_to_proto_value(s: String) -> Value {
    Value {
        kind: Some(Kind::Text(s)),
    }
}

// Helper function to convert HashMap<String, String> to HashMap<String, Value>
fn convert_to_proto_values(data: HashMap<String, String>) -> HashMap<String, Value> {
    data.into_iter()
        .map(|(k, v)| (k, string_to_proto_value(v)))
        .collect()
}

// Create the table definition for adresar test with unique name
async fn create_adresar_table(
    pool: &DatabaseContext,
    table_name: &str,
    profile_name: &str,
) -> Result<(), tonic::Status> {
    let table_def_request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.into(),
        table_name: table_name.into(),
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
                name: "firma".into(),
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
                name: "kz".into(),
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
                name: "drc".into(),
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
                name: "ulica".into(),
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
                name: "psc".into(),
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
                name: "mesto".into(),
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
                name: "stat".into(),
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
                name: "banka".into(),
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
                name: "ucet".into(),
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
                name: "skladm".into(),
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
                name: "ico".into(),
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
                name: "kontakt".into(),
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
                name: "telefon".into(),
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
                name: "skladu".into(),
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
                name: "fax".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(pool, table_def_request).await?;
    Ok(())
}

// Test context structure to hold unique identifiers
#[derive(Clone)]
struct TestContext {
    pool: DatabaseContext,
    profile_name: String,
    table_name: String,
    indexer_tx: mpsc::Sender<IndexCommand>,
}

// Fixtures
#[fixture]
async fn test_context() -> TestContext {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("test_profile_{}", unique_id);
    let table_name = format!("adresar_test_{}", unique_id);

    // Create the table for this specific test
    create_adresar_table(&pool, &table_name, &profile_name)
        .await
        .expect("Failed to create test table");

    let (tx, _rx) = mpsc::channel(100);

    TestContext {
        pool,
        profile_name,
        table_name,
        indexer_tx: tx,
    }
}

#[fixture]
async fn closed_test_context() -> TestContext {
    let context = test_context().await;
    context.pool.close().await;
    context
}

#[fixture]
fn valid_request() -> HashMap<String, String> {
    let mut map = HashMap::new();
    map.insert("firma".into(), "Test Company".into());
    map.insert("kz".into(), "KZ123".into());
    map.insert("drc".into(), "DRC456".into());
    map.insert("ulica".into(), "Test Street".into());
    map.insert("psc".into(), "12345".into());
    map.insert("mesto".into(), "Test City".into());
    map.insert("stat".into(), "Test Country".into());
    map.insert("banka".into(), "Test Bank".into());
    map.insert("ucet".into(), "123456789".into());
    map.insert("skladm".into(), "Warehouse M".into());
    map.insert("ico".into(), "12345678".into());
    map.insert("kontakt".into(), "John Doe".into());
    map.insert("telefon".into(), "+421123456789".into());
    map.insert("skladu".into(), "Warehouse U".into());
    map.insert("fax".into(), "+421123456700".into());
    map
}

#[fixture]
fn minimal_request() -> HashMap<String, String> {
    let mut map = HashMap::new();
    map.insert("firma".into(), "Required Only".into());
    map
}

fn create_table_request(
    context: &TestContext,
    data: HashMap<String, String>,
) -> PostTableDataRequest {
    PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(convert_to_proto_values(data)),
    }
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

async fn db_column(context: &TestContext, display_name: &str) -> String {
    db_column_for(
        &context.pool,
        &context.profile_name,
        &context.table_name,
        display_name,
    )
    .await
}

async fn db_columns(context: &TestContext, display_names: &[&str]) -> Vec<String> {
    db_columns_for(
        &context.pool,
        &context.profile_name,
        &context.table_name,
        display_names,
    )
    .await
}

async fn assert_table_response(
    context: &TestContext,
    response: &PostTableDataResponse,
    expected: &HashMap<String, String>,
) {
    let physical_columns = db_columns(
        context,
        &[
            "firma", "kz", "drc", "ulica", "psc", "mesto", "stat", "banka", "ucet", "skladm",
            "ico", "kontakt", "telefon", "skladu", "fax",
        ],
    )
    .await;
    // Use dynamic query since table is created at runtime with unique names
    let query = format!(
        r#"SELECT * FROM "{}"."{}" WHERE id = $1"#,
        context.profile_name, context.table_name
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    // Get values from Row dynamically
    let firma: String = row.get(physical_columns[0].as_str());
    let deleted: bool = row.get("deleted");

    assert_eq!(firma, expected["firma"]);
    assert!(!deleted);

    // Check optional fields
    let check_field = |physical_field: &str, expected_value: &str| {
        let db_value: Option<String> = row.get(physical_field);
        assert_eq!(db_value.as_deref().unwrap_or(""), expected_value);
    };

    check_field(
        physical_columns[1].as_str(),
        expected.get("kz").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[2].as_str(),
        expected.get("drc").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[3].as_str(),
        expected.get("ulica").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[4].as_str(),
        expected.get("psc").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[5].as_str(),
        expected.get("mesto").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[6].as_str(),
        expected.get("stat").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[7].as_str(),
        expected.get("banka").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[8].as_str(),
        expected.get("ucet").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[9].as_str(),
        expected.get("skladm").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[10].as_str(),
        expected.get("ico").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[11].as_str(),
        expected.get("kontakt").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[12].as_str(),
        expected.get("telefon").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[13].as_str(),
        expected.get("skladu").unwrap_or(&String::new()),
    );
    check_field(
        physical_columns[14].as_str(),
        expected.get("fax").unwrap_or(&String::new()),
    );

    // Handle timestamp conversion
    let created_at: Option<jiff_sqlx::Timestamp> = row.get("created_at");
    assert!(created_at.unwrap().to_jiff() <= jiff::Timestamp::now());
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_success(
    #[future] test_context: TestContext,
    valid_request: HashMap<String, String>,
) {
    let context = test_context.await;
    let request = create_table_request(&context, valid_request.clone());
    let response = post_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();

    assert!(response.inserted_id > 0);
    assert!(response.success);
    assert_eq!(response.message, "Data inserted successfully");
    assert_table_response(&context, &response, &valid_request).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_whitespace_trimming(
    #[future] test_context: TestContext,
    valid_request: HashMap<String, String>,
) {
    let context = test_context.await;
    let mut request = valid_request;
    // Surrounding whitespace is no longer trimmed by the backend; values are
    // stored verbatim. (telefon kept <= 15 chars to stay within its length rule.)
    request.insert("firma".into(), "  Test Company  ".into());
    request.insert("telefon".into(), "  12345  ".into());

    let response = post_table_data(
        &context.pool,
        create_table_request(&context, request),
        &context.indexer_tx,
    )
    .await
    .unwrap();
    let physical_columns = db_columns(&context, &["firma", "telefon"]).await;

    let query = format!(
        r#"SELECT "{}" AS firma, "{}" AS telefon FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0], physical_columns[1], context.profile_name, context.table_name
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let firma: String = row.get("firma");
    let telefon: Option<String> = row.get("telefon");

    assert_eq!(firma, "  Test Company  ");
    assert_eq!(telefon.unwrap(), "  12345  ");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_empty_optional_fields(
    #[future] test_context: TestContext,
    valid_request: HashMap<String, String>,
) {
    let context = test_context.await;
    let mut request = valid_request;
    // Whitespace-only input is stored verbatim now (no empty/whitespace -> NULL
    // normalization). To store NULL the caller must send an explicit null value.
    request.insert("telefon".into(), "   ".into());

    let response = post_table_data(
        &context.pool,
        create_table_request(&context, request),
        &context.indexer_tx,
    )
    .await
    .unwrap();
    let telefon_column = db_column(&context, "telefon").await;

    let query = format!(
        r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
        telefon_column, context.profile_name, context.table_name
    );

    let telefon: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    assert_eq!(telefon.as_deref(), Some("   "));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_minimal_request(
    #[future] test_context: TestContext,
    minimal_request: HashMap<String, String>,
) {
    let context = test_context.await;
    let response = post_table_data(
        &context.pool,
        create_table_request(&context, minimal_request.clone()),
        &context.indexer_tx,
    )
    .await
    .unwrap();
    assert!(response.inserted_id > 0);
    assert_table_response(&context, &response, &minimal_request).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_text_named_telefon_has_no_name_based_length_limit(
    #[future] test_context: TestContext,
    valid_request: HashMap<String, String>,
) {
    let context = test_context.await;
    let mut request = valid_request;
    request.insert("telefon".into(), "1".repeat(16));

    let result = post_table_data(
        &context.pool,
        create_table_request(&context, request),
        &context.indexer_tx,
    )
    .await;
    assert!(result.is_ok());
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_special_characters(
    #[future] test_context: TestContext,
    valid_request: HashMap<String, String>,
) {
    let context = test_context.await;
    let mut request = valid_request;
    request.insert("ulica".into(), "Náměstí 28. října 123/456".into());

    let response = post_table_data(
        &context.pool,
        create_table_request(&context, request),
        &context.indexer_tx,
    )
    .await
    .unwrap();
    let ulica_column = db_column(&context, "ulica").await;

    let query = format!(
        r#"SELECT "{}" AS ulica FROM "{}"."{}" WHERE id = $1"#,
        ulica_column, context.profile_name, context.table_name
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let ulica: Option<String> = row.get("ulica");
    assert_eq!(ulica.unwrap(), "Náměstí 28. října 123/456");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_database_error(
    #[future] closed_test_context: TestContext,
    minimal_request: HashMap<String, String>,
) {
    let context = closed_test_context.await;
    let result = post_table_data(
        &context.pool,
        create_table_request(&context, minimal_request),
        &context.indexer_tx,
    )
    .await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_optional_fields_null_vs_empty(
    #[future] test_context: TestContext,
    valid_request: HashMap<String, String>,
) {
    let context = test_context.await;
    let mut request = valid_request;
    request.insert("telefon".into(), "".into());

    let response = post_table_data(
        &context.pool,
        create_table_request(&context, request),
        &context.indexer_tx,
    )
    .await
    .unwrap();
    let telefon_column = db_column(&context, "telefon").await;

    let query = format!(
        r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
        telefon_column, context.profile_name, context.table_name
    );

    let telefon: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    // Empty string is preserved as an empty string (distinct from an explicit
    // null, which stores NULL); the backend no longer coerces "" to NULL.
    assert_eq!(telefon.as_deref(), Some(""));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_field_length_limits(
    #[future] test_context: TestContext,
    valid_request: HashMap<String, String>,
) {
    let context = test_context.await;
    let mut request = valid_request;
    request.insert("firma".into(), "a".repeat(255));
    request.insert("telefon".into(), "1".repeat(15)); // Within limits

    let response = post_table_data(
        &context.pool,
        create_table_request(&context, request),
        &context.indexer_tx,
    )
    .await
    .unwrap();
    let physical_columns = db_columns(&context, &["firma", "telefon"]).await;

    let query = format!(
        r#"SELECT "{}" AS firma, "{}" AS telefon FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0], physical_columns[1], context.profile_name, context.table_name
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let firma: String = row.get("firma");
    let telefon: Option<String> = row.get("telefon");

    assert_eq!(firma.len(), 255);
    assert_eq!(telefon.unwrap().len(), 15);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_data_with_null_values(#[future] test_context: TestContext) {
    let context = test_context.await;

    // Create a request with some null values
    let mut data = HashMap::new();
    data.insert("firma".into(), string_to_proto_value("Test Company".into()));
    data.insert(
        "telefon".into(),
        Value {
            kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})),
        },
    ); // Explicit null
    data.insert("ulica".into(), Value { kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})) }); // Another way to represent null

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let response = post_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    let physical_columns = db_columns(&context, &["firma", "telefon", "ulica"]).await;

    let query = format!(
        r#"SELECT "{}" AS firma, "{}" AS telefon, "{}" AS ulica FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0],
        physical_columns[1],
        physical_columns[2],
        context.profile_name,
        context.table_name
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let firma: String = row.get("firma");
    let telefon: Option<String> = row.get("telefon");
    let ulica: Option<String> = row.get("ulica");

    assert_eq!(firma, "Test Company");
    assert!(telefon.is_none());
    assert!(ulica.is_none());
}

include!("post_table_data_test2.rs");
include!("post_table_data_test3.rs");
include!("post_table_data_test4.rs");
include!("post_table_data_test5.rs");

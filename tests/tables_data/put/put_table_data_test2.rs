// tests/tables_data/handlers/put_table_data_test2.rs

// ========================================================================
// ADDITIONAL HELPER FUNCTIONS FOR COMPREHENSIVE PUT TESTS
// ========================================================================

// Additional imports needed for these tests
use rust_decimal::Decimal;
use std::str::FromStr;

fn create_string_value(s: &str) -> Value {
    Value { kind: Some(Kind::Text(s.to_string())) }
}

fn create_number_value(n: f64) -> Value {
    Value { kind: Some(Kind::Decimal((n).to_string())) }
}

fn create_bool_value(b: bool) -> Value {
    Value { kind: Some(Kind::Boolean(b)) }
}

fn create_null_value() -> Value {
    Value { kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})) }
}

// Helper to create a table with various data types for comprehensive testing
async fn create_data_type_test_table(
    pool: &DatabaseContext,
    table_name: &str,
    profile_name: &str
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
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_text".into(), field_type: "text".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_bool".into(), field_type: "boolean".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_timestamp".into(), field_type: "instant(6)".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_bigint".into(), field_type: "bigint".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_money".into(), field_type: "numeric".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_decimal".into(), field_type: "numeric".into(), currency: String::new(),},
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(pool, table_def_request).await?;
    Ok(())
}

// Helper to create financial table for decimal tests
async fn create_financial_table(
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
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "product_name".into(), field_type: "text".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "price".into(), field_type: "numeric".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "rate".into(), field_type: "numeric".into(), currency: String::new(),},
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(pool, table_def_request).await?;
    Ok(())
}

// ========================================================================
// TEST CONTEXTS FOR DIFFERENT TABLE TYPES
// ========================================================================

#[derive(Clone)]
struct DataTypeTestContext {
    pool: DatabaseContext,
    profile_name: String,
    table_name: String,
    indexer_tx: mpsc::Sender<IndexCommand>,
}

#[derive(Clone)]
struct FinancialTestContext {
    pool: DatabaseContext,
    profile_name: String,
    table_name: String,
    indexer_tx: mpsc::Sender<IndexCommand>,
}

#[fixture]
async fn data_type_test_context() -> DataTypeTestContext {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("dtype_profile_{}", unique_id);
    let table_name = format!("dtype_table_{}", unique_id);

    create_data_type_test_table(&pool, &table_name, &profile_name).await
        .expect("Failed to create data type test table");

    let (tx, mut rx) = mpsc::channel(100);
    tokio::spawn(async move { while rx.recv().await.is_some() {} });

    DataTypeTestContext { pool, profile_name, table_name, indexer_tx: tx }
}

#[fixture]
async fn financial_test_context() -> FinancialTestContext {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("financial_profile_{}", unique_id);
    let table_name = format!("invoices_{}", unique_id);

    create_financial_table(&pool, &table_name, &profile_name).await
        .expect("Failed to create financial test table");

    let (tx, mut rx) = mpsc::channel(100);
    tokio::spawn(async move { while rx.recv().await.is_some() {} });

    FinancialTestContext { pool, profile_name, table_name, indexer_tx: tx }
}

// Helper to create initial record for data type tests
async fn create_initial_data_type_row(context: &DataTypeTestContext) -> CreatedTestRow {
    let mut initial_data = HashMap::new();
    initial_data.insert("my_text".to_string(), string_to_proto_value("Initial Text"));
    initial_data.insert("my_bool".to_string(), bool_to_proto_value(false));
    initial_data.insert("my_timestamp".to_string(), crate::common::temporal_cell("2024-01-01T12:00:00"));
    initial_data.insert("my_bigint".to_string(), Value { kind: Some(Kind::Integer(100)) });
    initial_data.insert("my_money".to_string(), crate::common::decimal_cell("100.0000"));
    initial_data.insert("my_decimal".to_string(), crate::common::decimal_cell("50.00"));

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(initial_data),
    };
    let response = post_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .expect("Setup: Failed to create initial record");
    CreatedTestRow {
        id: response.inserted_id,
        record_revision: response.record_revision,
    }
}

async fn create_initial_data_type_record(context: &DataTypeTestContext) -> i64 {
    create_initial_data_type_row(context).await.id
}

// Helper to create initial record for financial tests
async fn create_initial_financial_row(context: &FinancialTestContext) -> CreatedTestRow {
    let mut initial_data = HashMap::new();
    initial_data.insert("product_name".to_string(), string_to_proto_value("Initial Product"));
    initial_data.insert("price".to_string(), crate::common::decimal_cell("100.0000"));
    initial_data.insert("rate".to_string(), crate::common::decimal_cell("1.00000"));

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(initial_data),
    };
    let response = post_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .expect("Setup: Failed to create initial record");
    CreatedTestRow {
        id: response.inserted_id,
        record_revision: response.record_revision,
    }
}

async fn create_initial_financial_record(context: &FinancialTestContext) -> i64 {
    create_initial_financial_row(context).await.id
}

// ========================================================================
// UNICODE AND SPECIAL CHARACTER TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_unicode_special_characters_comprehensive(
    #[future] test_context: TestContext,
) {
    let context = test_context.await;

    let special_strings = vec![
        "José María González",     // Accented characters
        "Москва",                  // Cyrillic
        "北京市",                  // Chinese
        "🚀 Tech Company 🌟",      // Emoji
        "Line\nBreak\tTab",        // Control characters
        "Quote\"Test'Apostrophe",  // Quotes
        "SQL'; DROP TABLE test; --", // SQL injection attempt
        "Price: $1,000.50 (50% off!)", // Special symbols
    ];

    for (i, test_string) in special_strings.into_iter().enumerate() {
        let record_id = create_initial_record(
            &context,
            HashMap::from([("firma".to_string(), string_to_proto_value("Original"))]),
        ).await;

        let mut update_data = HashMap::new();
        update_data.insert("firma".to_string(), string_to_proto_value(test_string));
        update_data.insert("kz".to_string(), string_to_proto_value(&format!("TEST{}", i)));

        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: record_id,
            data: value_writes(update_data),
            expected_revision: 1,
        };

        let response = put_table_data(&context.pool, request, &context.indexer_tx)
            .await
            .unwrap();
        assert!(response.success, "Failed for string: '{}'", test_string);
        let firma_column = db_column(&context, "firma").await;

        // Verify the data was updated correctly
        let query = format!(
            r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
            firma_column, context.profile_name, context.table_name
        );
        let stored_firma: String = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
            .bind(record_id)
            .fetch_one(&context.pool)
            .await
            .unwrap();
        assert_eq!(stored_firma, test_string.trim());
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_text_named_telefon_accepts_various_lengths(#[future] test_context: TestContext) {
    let context = test_context.await;

    let length_test_cases = vec![
        "1234567890123456",
        "123456789012345",
        "",
        "1",
    ];

    for test_string in length_test_cases {
        let record_id = create_initial_record(
            &context,
            HashMap::from([("telefon".to_string(), string_to_proto_value("555-1234"))]),
        ).await;

        let mut update_data = HashMap::new();
        update_data.insert("firma".to_string(), string_to_proto_value("Length Test Company"));
        update_data.insert("telefon".to_string(), string_to_proto_value(test_string));

        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: record_id,
            data: value_writes(update_data),
            expected_revision: 1,
        };

        let result = put_table_data(&context.pool, request, &context.indexer_tx).await;

        assert!(result.is_ok(), "Should succeed for text length: {}", test_string.len());
    }
}

// ========================================================================
// LARGE TEXT FIELD TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_large_text_fields(#[future] test_context: TestContext) {
    let context = test_context.await;

    let sizes = vec![1000, 5000, 10000];

    for size in sizes {
        let large_text = "A".repeat(size);
        let record_id = create_initial_record(
            &context,
            HashMap::from([("firma".to_string(), string_to_proto_value("Original"))]),
        ).await;

        let mut update_data = HashMap::new();
        update_data.insert("firma".to_string(), string_to_proto_value(&large_text));
        update_data.insert("ulica".to_string(), string_to_proto_value(&format!("Street with {} chars", size)));

        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: record_id,
            data: value_writes(update_data),
            expected_revision: 1,
        };

        let response = put_table_data(&context.pool, request, &context.indexer_tx)
            .await
            .unwrap();
        assert!(response.success, "Failed for size: {}", size);
        let firma_column = db_column(&context, "firma").await;

        // Verify the large text was stored correctly
        let query = format!(
            r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
            firma_column, context.profile_name, context.table_name
        );
        let stored_firma: String = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
            .bind(record_id)
            .fetch_one(&context.pool)
            .await
            .unwrap();
        assert_eq!(stored_firma.len(), size);
        assert_eq!(stored_firma, large_text);
    }
}

// ========================================================================
// DATA TYPE VALIDATION TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_correct_data_types_success(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    let context = data_type_test_context.await;
    let record_id = create_initial_data_type_record(&context).await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Updated String"));
    data.insert("my_bool".into(), create_bool_value(true));
    data.insert("my_timestamp".into(), crate::common::temporal_cell("2024-06-15T15:30:00"));
    data.insert("my_bigint".into(), crate::common::integer_cell(142));
    data.insert("my_money".into(), crate::common::decimal_cell("223.45"));
    data.insert("my_decimal".into(), crate::common::decimal_cell("899.99"));

    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(data),
        expected_revision: 1,
    };

    let response = put_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    assert!(response.success);
    assert_eq!(response.updated_id, record_id);
    let physical_columns = db_columns_for(
        &context.pool,
        &context.profile_name,
        &context.table_name,
        &["my_text", "my_bool", "my_bigint"],
    )
    .await;

    // Verify data was updated correctly
    let query = format!(
        r#"SELECT "{}" AS my_text, "{}" AS my_bool, "{}" AS my_bigint FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0],
        physical_columns[1],
        physical_columns[2],
        context.profile_name,
        context.table_name
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(record_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let stored_text: String = row.get("my_text");
    let stored_bool: bool = row.get("my_bool");
    let stored_bigint: i64 = row.get("my_bigint");

    assert_eq!(stored_text, "Updated String");
    assert!(stored_bool);
    assert_eq!(stored_bigint, 142);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_type_mismatch_string_for_boolean(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    let context = data_type_test_context.await;
    let record_id = create_initial_data_type_record(&context).await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Updated field"));
    data.insert("my_bool".into(), create_string_value("true")); // String instead of boolean

    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(data),
        expected_revision: 1,
    };

    let result = put_table_data(&context.pool, request, &context.indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Column 'my_bool' requires true or false."));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_invalid_timestamp_format(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    let context = data_type_test_context.await;
    let record_id = create_initial_data_type_record(&context).await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Updated field"));
    data.insert("my_timestamp".into(), crate::common::temporal_cell("not-a-date"));

    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(data),
        expected_revision: 1,
    };

    let result = put_table_data(&context.pool, request, &context.indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Invalid temporal value for my_timestamp"));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_float_for_integer_field(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    let context = data_type_test_context.await;
    let record_id = create_initial_data_type_record(&context).await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Updated field"));
    data.insert("my_bigint".into(), create_number_value(123.45)); // Float for integer field

    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(data),
        expected_revision: 1,
    };

    let result = put_table_data(&context.pool, request, &context.indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Column 'my_bigint' requires an integer."));
    }
}

// ========================================================================
// DECIMAL/NUMERIC DATA TYPE TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_valid_decimal_string(
    #[future] financial_test_context: FinancialTestContext,
) {
    let context = financial_test_context.await;
    let record_id = create_initial_financial_record(&context).await;

    let mut data = HashMap::new();
    data.insert("product_name".into(), create_string_value("Updated Laptop"));
    data.insert("price".into(), crate::common::decimal_cell("1599.99"));
    data.insert("rate".into(), crate::common::decimal_cell("-0.54321"));

    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(data),
        expected_revision: 1,
    };

    let response = put_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    assert!(response.success);
    let physical_columns = db_columns_for(
        &context.pool,
        &context.profile_name,
        &context.table_name,
        &["price", "rate"],
    )
    .await;

    let query = format!(
        r#"SELECT "{}" AS price, "{}" AS rate FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0],
        physical_columns[1],
        context.profile_name,
        context.table_name
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(record_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let price: Decimal = row.get("price");
    let rate: Decimal = row.get("rate");

    assert_eq!(price, Decimal::from_str("1599.99").unwrap());
    assert_eq!(rate, Decimal::from_str("-0.54321").unwrap());
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_decimal_from_number_fails(
    #[future] financial_test_context: FinancialTestContext,
) {
    let context = financial_test_context.await;
    let record_id = create_initial_financial_record(&context).await;

    let mut data = HashMap::new();
    data.insert("product_name".into(), create_string_value("Updated Mouse"));
    data.insert("price".into(), crate::common::integer_cell(85)); // Integer instead of decimal

    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(data),
        expected_revision: 1,
    };

    let result = put_table_data(&context.pool, request, &context.indexer_tx).await;
    assert!(result.is_err());

    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(status.message().contains("Column 'price' requires a number."));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_invalid_decimal_string_fails(
    #[future] financial_test_context: FinancialTestContext,
) {
    let context = financial_test_context.await;
    let record_id = create_initial_financial_record(&context).await;

    let mut data = HashMap::new();
    data.insert("product_name".into(), create_string_value("Bad Data Update"));
    data.insert("price".into(), crate::common::decimal_cell("not-a-number"));

    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(data),
        expected_revision: 1,
    };

    let result = put_table_data(&context.pool, request, &context.indexer_tx).await;
    assert!(result.is_err());
    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(status.message().contains("Invalid decimal string format for column 'price'"));
}

// ========================================================================
// INTEGER BOUNDARY TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_integer_boundary_values(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    let context = data_type_test_context.await;

    let boundary_values = vec![
        (0, "zero"),
        (1, "one"),
        (-1, "negative one"),
        (2147483647, "i32::MAX"),
        (-2147483648, "i32::MIN"),
        (2147483646, "i32::MAX - 1"),
        (-2147483647, "i32::MIN + 1"),
    ];

    for (value, description) in boundary_values {
        let record_id = create_initial_data_type_record(&context).await;

        let mut data = HashMap::new();
        data.insert("my_text".into(), create_string_value(&format!("Boundary test: {}", description)));
        data.insert("my_bigint".into(), crate::common::integer_cell(value));

        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: record_id,
            data: value_writes(data),
            expected_revision: 1,
        };

        let result = put_table_data(&context.pool, request, &context.indexer_tx).await;
        assert!(result.is_ok(), "Failed for boundary value: {} ({})", value, description);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_bigint_number_value_range_rejection(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    let context = data_type_test_context.await;

    let overflow_values = vec![
        (9007199254740992.0, "first positive integer outside the exact NumberValue range"),
        (-9007199254740992.0, "first negative integer outside the exact NumberValue range"),
        (9223372036854775808.0, "i64::MAX rounded upward as NumberValue"),
        (-9223372036854775808.0, "i64::MIN represented as an unsafe NumberValue"),
    ];

    for (value, description) in overflow_values {
        let record_id = create_initial_data_type_record(&context).await;

        let mut data = HashMap::new();
        data.insert("my_text".into(), create_string_value(&format!("Overflow test: {}", description)));
        data.insert("my_bigint".into(), create_number_value(value));

        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: record_id,
            data: value_writes(data),
            expected_revision: 1,
        };

        let result = put_table_data(&context.pool, request, &context.indexer_tx).await;
        assert!(result.is_err(), "Should have failed for overflow value {}: {}", value, description);

        if let Err(err) = result {
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            assert!(err.message().contains("requires an integer."));
        }
    }
}

// ========================================================================
// PERFORMANCE AND STRESS TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_rapid_sequential_operations(#[future] test_context: TestContext) {
    let context = test_context.await;

    let start_time = std::time::Instant::now();

    // Create initial records
    let mut record_ids = Vec::new();
    for i in 0..50 {
        let record_id = create_initial_record(
            &context,
            HashMap::from([("firma".to_string(), string_to_proto_value(&format!("Original Company {}", i)))]),
        ).await;
        record_ids.push(record_id);
    }

    // Perform rapid sequential updates
    for (i, record_id) in record_ids.iter().enumerate() {
        let mut update_data = HashMap::new();
        update_data.insert("firma".to_string(), string_to_proto_value(&format!("Updated Rapid Company {}", i)));
        update_data.insert("kz".to_string(), string_to_proto_value(&format!("RAP{}", i)));
        update_data.insert("telefon".to_string(), string_to_proto_value(&format!("+421{:09}", i)));

        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: *record_id,
            data: value_writes(update_data),
            expected_revision: 1,
        };

        let response = put_table_data(&context.pool, request, &context.indexer_tx)
            .await
            .unwrap();
        assert!(response.success, "Rapid update {} should succeed", i);
    }

    let duration = start_time.elapsed();
    println!("50 rapid updates took: {:?}", duration);
    let firma_column = db_column(&context, "firma").await;

    // Verify all records were updated
    let query = format!(
        r#"SELECT COUNT(*) FROM "{}"."{}" WHERE "{}" LIKE 'Updated Rapid Company%'"#,
        context.profile_name, context.table_name, firma_column
    );

    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
        .fetch_one(&context.pool)
        .await
        .unwrap();
    assert_eq!(count, 50);
}

// ========================================================================
// ERROR SCENARIO TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_nonexistent_profile_error(#[future] test_context: TestContext) {
    let context = test_context.await;
    let created = create_initial_test_row(
        &context,
        HashMap::from([("firma".to_string(), string_to_proto_value("Test Company"))]),
    ).await;

    let mut update_data = HashMap::new();
    update_data.insert("firma".to_string(), string_to_proto_value("Updated Company"));

    let invalid_request = PutTableDataRequest {
        profile_name: "nonexistent_profile".into(),
        table_name: context.table_name.clone(),
        id: created.id,
        data: value_writes(update_data),
        expected_revision: created.record_revision,
    };

    let result = put_table_data(&context.pool, invalid_request, &context.indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::NotFound);
        assert!(err.message().contains("Profile not found"));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_nonexistent_table_error(#[future] test_context: TestContext) {
    let context = test_context.await;
    let record_id = create_initial_record(
        &context,
        HashMap::from([("firma".to_string(), string_to_proto_value("Test Company"))]),
    ).await;

    let mut update_data = HashMap::new();
    update_data.insert("firma".to_string(), string_to_proto_value("Updated Company"));

    let invalid_request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: "nonexistent_table".into(),
        id: record_id,
        data: value_writes(update_data),
        expected_revision: 1,
    };

    let result = put_table_data(&context.pool, invalid_request, &context.indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::NotFound);
        assert!(err.message().contains("Table not found"));
    }
}

// ========================================================================
// NULL VALUE HANDLING TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_null_values_for_all_types(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    let context = data_type_test_context.await;
    let record_id = create_initial_data_type_record(&context).await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Updated but keep nulls"));
    data.insert("my_bool".into(), create_null_value());
    data.insert("my_timestamp".into(), create_null_value());
    data.insert("my_bigint".into(), create_null_value());
    data.insert("my_money".into(), create_null_value());

    let request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(data),
        expected_revision: 1,
    };

    let response = put_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    assert!(response.success);
    let physical_columns = db_columns_for(
        &context.pool,
        &context.profile_name,
        &context.table_name,
        &["my_bool", "my_timestamp", "my_bigint"],
    )
    .await;

    // Verify nulls were stored correctly
    let query = format!(
        r#"SELECT "{}" AS my_bool, "{}" AS my_timestamp, "{}" AS my_bigint FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0],
        physical_columns[1],
        physical_columns[2],
        context.profile_name,
        context.table_name
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(record_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let stored_bool: Option<bool> = row.get("my_bool");
    let stored_timestamp: Option<jiff_sqlx::Timestamp> = row.get("my_timestamp");
    let stored_bigint: Option<i64> = row.get("my_bigint");

    assert!(stored_bool.is_none());
    assert!(stored_timestamp.is_none());
    assert!(stored_bigint.is_none());
}

// ========================================================================
// VALID TIMESTAMP FORMAT TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_valid_timestamp_formats(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    let context = data_type_test_context.await;

    let valid_timestamps = vec![
        "2024-01-15T10:30:00",
        "2024-01-15 10:30:00",
        "2024-01-15T10:30:00.123",
        "2024-12-31T23:59:59",
        "1970-01-01T00:00:00",
    ];

    for (i, timestamp) in valid_timestamps.into_iter().enumerate() {
        let record_id = create_initial_data_type_record(&context).await;

        let mut data = HashMap::new();
        data.insert("my_text".into(), create_string_value(&format!("Timestamp test {}", i)));
        data.insert("my_timestamp".into(), crate::common::temporal_cell(timestamp));

        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: record_id,
            data: value_writes(data),
            expected_revision: 1,
        };

        let result = put_table_data(&context.pool, request, &context.indexer_tx).await;
        assert!(result.is_ok(), "Failed for timestamp: {}", timestamp);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_indexer_command_generation(#[future] test_context: TestContext) {
    let context = test_context.await;
    let (indexer_tx, mut indexer_rx) = mpsc::channel(100);

    // Create initial record
    let initial_data = HashMap::from([
        ("firma".to_string(), string_to_proto_value("Initial Company")),
        ("kz".to_string(), string_to_proto_value("INIT123")),
    ]);

    let create_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(initial_data),
    };

    let create_response = post_table_data(&context.pool, create_request, &indexer_tx).await.unwrap();
    let record_id = create_response.inserted_id;

    // Consume the create indexer message
    let _create_command = tokio::time::timeout(
        tokio::time::Duration::from_millis(100),
        indexer_rx.recv()
    ).await.unwrap().unwrap();

    // Now perform an update and verify the indexer command
    let mut update_data = HashMap::new();
    update_data.insert("firma".to_string(), string_to_proto_value("Updated Indexer Test Company"));
    update_data.insert("kz".to_string(), string_to_proto_value("UPD123"));

    let update_request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(update_data),
        expected_revision: create_response.record_revision,
    };

    let update_response = put_table_data(&context.pool, update_request, &indexer_tx).await.unwrap();
    assert!(update_response.success);

    // Check that indexer command was sent for the UPDATE
    let indexer_command = tokio::time::timeout(
        tokio::time::Duration::from_millis(100),
        indexer_rx.recv()
    ).await;

    assert!(indexer_command.is_ok(), "Indexer command should be sent for PUT operation");
    let command = indexer_command.unwrap().unwrap();

    match command {
        IndexCommand::AddOrUpdate(data) => {
            assert_eq!(data.table_name, context.table_name);
            assert_eq!(data.row_id, record_id); // Should be the updated record ID
            // Verify it's an update, not an insert (same ID as the original record)
            assert_eq!(data.row_id, update_response.updated_id);
        },
        IndexCommand::Delete(_) => panic!("Expected AddOrUpdate command for PUT operation, got Delete"),
        IndexCommand::BulkAddOrUpdate(_) => panic!("Expected AddOrUpdate command for PUT operation, got BulkAddOrUpdate"),
        IndexCommand::RebuildTable { .. } | IndexCommand::RebuildProfile { .. } => {
            panic!("Expected a row indexing command, got a rebuild command")
        },
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_indexer_failure_resilience(#[future] test_context: TestContext) {
    let context = test_context.await;

    // Create initial record with working indexer
    let (working_indexer_tx, mut _working_rx) = mpsc::channel(100);
    let initial_data = HashMap::from([
        ("firma".to_string(), string_to_proto_value("Resilience Test Company")),
        ("kz".to_string(), string_to_proto_value("RES123")),
    ]);

    let create_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(initial_data),
    };

    let create_response = post_table_data(&context.pool, create_request, &working_indexer_tx).await.unwrap();
    let record_id = create_response.inserted_id;

    // Create a closed channel to simulate indexer failure for the update
    let (failed_indexer_tx, indexer_rx) = mpsc::channel(1);
    drop(indexer_rx); // Close receiver to simulate failure

    let mut update_data = HashMap::new();
    update_data.insert("firma".to_string(), string_to_proto_value("Updated Despite Indexer Failure"));
    update_data.insert("kz".to_string(), string_to_proto_value("FAIL123"));

    let update_request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: value_writes(update_data),
        expected_revision: 1,
    };

    // Update should still succeed even if indexer fails
    let update_response = put_table_data(&context.pool, update_request, &failed_indexer_tx).await.unwrap();
    assert!(update_response.success);
    assert_eq!(update_response.updated_id, record_id);
    let physical_columns = db_columns(&context, &["kz", "firma"]).await;

    // Verify data was updated despite indexer failure
    let query = format!(
        r#"SELECT COUNT(*) FROM "{}"."{}" WHERE "{}" = 'FAIL123' AND "{}" = 'Updated Despite Indexer Failure'"#,
        context.profile_name, context.table_name, physical_columns[0], physical_columns[1]
    );

    let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
        .fetch_one(&context.pool)
        .await
        .unwrap();
    assert_eq!(count, 1);

    let (queued_updates, generation): (i64, i64) = sqlx::query_as(
        r#"SELECT COUNT(*), MAX(generation)
           FROM search_index_outbox
           WHERE profile_name = $1 AND table_name = $2 AND row_id = $3
             AND operation = 'upsert'"#,
    )
    .bind(&context.profile_name)
    .bind(&context.table_name)
    .bind(record_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();
    assert_eq!(queued_updates, 1);
    assert_eq!(generation, 1);
}

// ========================================================================
// EMPTY STRINGS BECOME NULL COMPREHENSIVE TESTING
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_empty_strings_become_null(#[future] test_context: TestContext) {
    let context = test_context.await;

    let test_cases = vec![
        ("", "empty_string"),
        ("   ", "whitespace_only"),
        ("\t\n", "tabs_newlines"),
        ("\r\n  \t", "mixed_whitespace"),
        ("  Padded  ", "padded_value"), // kept <= 15 chars for telefon's length rule
        ("Keep This", "normal_value"),
    ];

    for (input, test_name) in test_cases {
        // Create initial record with a value
        let record_id = create_initial_record(
            &context,
            HashMap::from([
                ("firma".to_string(), string_to_proto_value("Test Empty Strings")),
                ("ulica".to_string(), string_to_proto_value("Original Street")),
                ("telefon".to_string(), string_to_proto_value("555-1234")),
            ]),
        ).await;

        let mut update_data = HashMap::new();
        update_data.insert("firma".to_string(), string_to_proto_value(&format!("Test {}", test_name)));
        update_data.insert("ulica".to_string(), string_to_proto_value(input));
        update_data.insert("telefon".to_string(), string_to_proto_value(input));

        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: record_id,
            data: value_writes(update_data),
            expected_revision: 1,
        };

        let response = put_table_data(&context.pool, request, &context.indexer_tx)
            .await
            .unwrap();
        assert!(response.success, "Failed for test case: {}", test_name);
        let physical_columns = db_columns(&context, &["ulica", "telefon"]).await;

        // Check what was actually stored
        let query = format!(
            r#"SELECT "{}" AS ulica, "{}" AS telefon FROM "{}"."{}" WHERE id = $1"#,
            physical_columns[0], physical_columns[1], context.profile_name, context.table_name
        );

        let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(record_id)
            .fetch_one(&context.pool)
            .await
            .unwrap();

        let stored_ulica: Option<String> = row.get("ulica");
        let stored_telefon: Option<String> = row.get("telefon");

        // Values are stored verbatim now: no trimming and no empty/whitespace -> NULL.
        assert_eq!(stored_ulica.as_deref(), Some(input), "ulica should be stored verbatim in: {}", test_name);
        assert_eq!(stored_telefon.as_deref(), Some(input), "telefon should be stored verbatim in: {}", test_name);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_empty_string_to_null_then_to_value(#[future] test_context: TestContext) {
    let context = test_context.await;

    // Create initial record with values
    let created = create_initial_test_row(
        &context,
        HashMap::from([
            ("firma".to_string(), string_to_proto_value("String Transition Test")),
            ("ulica".to_string(), string_to_proto_value("Original Street")),
            ("telefon".to_string(), string_to_proto_value("555-1234")),
        ]),
    ).await;

    // First update: set fields to empty/whitespace strings (stored verbatim now)
    let mut update_to_empty = HashMap::new();
    update_to_empty.insert("ulica".to_string(), string_to_proto_value("   ")); // Whitespace only
    update_to_empty.insert("telefon".to_string(), string_to_proto_value("")); // Empty string

    let request1 = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: created.id,
        data: value_writes(update_to_empty),
        expected_revision: created.record_revision,
    };

    let response1 = put_table_data(&context.pool, request1, &context.indexer_tx).await.unwrap();
    assert!(response1.success);
    let physical_columns = db_columns(&context, &["ulica", "telefon"]).await;

    // Verify fields are now NULL
    let query = format!(
        r#"SELECT "{}" AS ulica, "{}" AS telefon FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0], physical_columns[1], context.profile_name, context.table_name
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(created.id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let ulica1: Option<String> = row.get("ulica");
    let telefon1: Option<String> = row.get("telefon");

    assert_eq!(ulica1.as_deref(), Some("   "), "ulica should be stored verbatim after whitespace update");
    assert_eq!(telefon1.as_deref(), Some(""), "telefon should be stored verbatim after empty string update");

    // Second update: set fields back to actual values
    let mut update_to_values = HashMap::new();
    update_to_values.insert("ulica".to_string(), string_to_proto_value("New Street"));
    update_to_values.insert("telefon".to_string(), string_to_proto_value("999-8888"));

    let request2 = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: created.id,
        data: value_writes(update_to_values),
        expected_revision: response1.record_revision,
    };

    let response2 = put_table_data(&context.pool, request2, &context.indexer_tx).await.unwrap();
    assert!(response2.success);

    // Verify fields now have the new values
    let row2 = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(created.id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let ulica2: Option<String> = row2.get("ulica");
    let telefon2: Option<String> = row2.get("telefon");

    assert_eq!(ulica2.unwrap(), "New Street", "ulica should have new value");
    assert_eq!(telefon2.unwrap(), "999-8888", "telefon should have new value");
}

// ========================================================================
// COMPREHENSIVE NULL HANDLING EDGE CASES
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_mixed_null_transitions_comprehensive(#[future] test_context: TestContext) {
    let context = test_context.await;

    // Create initial record with mixed values and nulls
    let created = create_initial_test_row(
        &context,
        HashMap::from([
            ("firma".to_string(), string_to_proto_value("Null Transition Test")),
            ("ulica".to_string(), string_to_proto_value("Original Street")),
            ("telefon".to_string(), string_to_proto_value("555-1234")),
            ("mesto".to_string(), string_to_proto_value("Original City")),
        ]),
    ).await;

    // Define a sequence of updates that test various NULL transitions
    let update_sequences = vec![
        (
            "Step 1: Mix of values, nulls, and empty strings",
            HashMap::from([
                ("ulica".to_string(), string_to_proto_value("Updated Street")),
                ("telefon".to_string(), Value { kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})) }), // Explicit NULL
                ("mesto".to_string(), string_to_proto_value("   ")), // Empty string -> NULL
                ("kz".to_string(), string_to_proto_value("NEW123")), // New value
            ])
        ),
        (
            "Step 2: Convert NULLs back to values",
            HashMap::from([
                ("telefon".to_string(), string_to_proto_value("999-8888")), // NULL -> value
                ("mesto".to_string(), string_to_proto_value("New City")), // NULL -> value
                ("ulica".to_string(), Value { kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})) }), // value -> NULL
            ])
        ),
        (
            "Step 3: Mix empty strings and explicit nulls",
            HashMap::from([
                ("ulica".to_string(), string_to_proto_value("")), // NULL -> empty string -> NULL
                ("telefon".to_string(), string_to_proto_value("\t\n ")), // value -> whitespace -> NULL
                ("mesto".to_string(), string_to_proto_value("Final City")), // value -> value
                ("kz".to_string(), Value { kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})) }), // value -> NULL
            ])
        ),
    ];

    let mut revision = created.record_revision;
    for (step_description, update_data) in update_sequences {
        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: created.id,
            data: value_writes(update_data.clone()),
            expected_revision: revision,
        };

        let response = put_table_data(&context.pool, request, &context.indexer_tx).await.unwrap();
        revision = response.record_revision;
        assert!(response.success, "Failed at: {}", step_description);
        let physical_columns = db_columns(&context, &["ulica", "telefon", "mesto", "kz"]).await;

        // Verify the state after this update
        let query = format!(
            r#"SELECT "{}" AS ulica, "{}" AS telefon, "{}" AS mesto, "{}" AS kz FROM "{}"."{}" WHERE id = $1"#,
            physical_columns[0],
            physical_columns[1],
            physical_columns[2],
            physical_columns[3],
            context.profile_name,
            context.table_name
        );

        let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(created.id)
            .fetch_one(&context.pool)
            .await
            .unwrap();

        // Verify each field based on what should have happened
        for (field_name, expected_value) in update_data.iter() {
            let db_value: Option<String> = row.get(field_name.as_str());

            match expected_value.kind.as_ref().unwrap() {
                Kind::Text(s) => {
                    // String input is stored verbatim now (no trim, no empty -> NULL).
                    assert_eq!(db_value.as_deref(), Some(s.as_str()),
                        "Field {} should be stored verbatim in {}", field_name, step_description);
                },
                Kind::Empty(_) => {
                    assert!(db_value.is_none(),
                        "Field {} should be NULL after explicit null in {}", field_name, step_description);
                },
                _ => {}
            }
        }
    }
}

// ========================================================================
// ADVANCED INDEXER INTEGRATION SCENARIOS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_indexer_multiple_rapid_updates(#[future] test_context: TestContext) {
    let context = test_context.await;
    let (indexer_tx, mut indexer_rx) = mpsc::channel(1000);

    // FIX: Call post_table_data directly instead of using the helper
    let create_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes([(
            "firma".to_string(),
            string_to_proto_value("Rapid Update Test"),
        )]),
    };
    let response = post_table_data(&context.pool, create_request, &indexer_tx)
        .await
        .unwrap();
    let record_id = response.inserted_id;
    let mut revision = response.record_revision;

    // Consume the initial create command
    let _create_command = tokio::time::timeout(
        tokio::time::Duration::from_millis(100),
        indexer_rx.recv(),
    )
    .await
    .expect("Timeout waiting for create command") // More descriptive panic
    .expect("Channel closed unexpectedly");

    // ... rest of the test remains the same
    let num_updates = 10;
    for i in 0..num_updates {
        let mut update_data = HashMap::new();
        update_data.insert(
            "firma".to_string(),
            string_to_proto_value(&format!("Rapid Update {}", i)),
        );
        update_data.insert(
            "kz".to_string(),
            string_to_proto_value(&format!("RAP{}", i)),
        );

        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: record_id,
            data: value_writes(update_data),
            expected_revision: revision,
        };

        let response = put_table_data(&context.pool, request, &indexer_tx)
            .await
            .unwrap();
        assert!(response.success, "Rapid update {} should succeed", i);
        revision = response.record_revision;
    }

    // Verify all update commands were sent to indexer
    let mut received_commands = 0;
    while let Ok(command) = tokio::time::timeout(
        tokio::time::Duration::from_millis(50),
        indexer_rx.recv()
    ).await {
        if command.is_none() { break; }
        match command.unwrap() {
            IndexCommand::AddOrUpdate(data) => {
                assert_eq!(data.table_name, context.table_name);
                assert_eq!(data.row_id, record_id);
                received_commands += 1;
            },
            IndexCommand::Delete(_) => panic!("Unexpected Delete command during updates"),
            IndexCommand::BulkAddOrUpdate(_) => panic!("Unexpected BulkAddOrUpdate command during updates"),
            IndexCommand::RebuildTable { .. } | IndexCommand::RebuildProfile { .. } => {
                panic!("Expected a row indexing command, got a rebuild command")
            },
        }
    }

    assert_eq!(received_commands, num_updates, "Should receive indexer command for each update");
    let physical_columns = db_columns(&context, &["firma", "kz"]).await;

    // Verify final state
    let query = format!(
        r#"SELECT "{}" AS firma, "{}" AS kz FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0], physical_columns[1], context.profile_name, context.table_name
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(record_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let final_firma: String = row.get("firma");
    let final_kz: String = row.get("kz");

    assert_eq!(final_firma, format!("Rapid Update {}", num_updates - 1));
    assert_eq!(final_kz, format!("RAP{}", num_updates - 1));
}

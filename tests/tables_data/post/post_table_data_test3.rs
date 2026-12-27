// tests/tables_data/handlers/post_table_data_test3.rs

// ========================================================================
// ADDITIONAL HELPER FUNCTIONS FOR TEST3
// ========================================================================

// Helper to create different Value types
fn create_string_value(s: &str) -> Value {
    Value { kind: Some(Kind::Text(s.to_string())) }
}

fn create_number_value(n: f64) -> Value {
    Value { kind: Some(Kind::Decimal((n).to_string())) }
}

fn create_bigint_value(value: i64) -> Value {
    Value { kind: Some(Kind::Integer(value)) }
}

fn create_bool_value(b: bool) -> Value {
    Value { kind: Some(Kind::Boolean(b)) }
}

fn create_null_value() -> Value {
    Value { kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})) }
}

// ========================================================================
// FIXTURES AND CONTEXT SETUP FOR ADVANCED TESTS
// ========================================================================

#[derive(Clone)]
struct DataTypeTestContext {
    pool: DatabaseContext,
    profile_name: String,
    table_name: String,
}

#[derive(Clone)]
struct ForeignKeyTestContext {
    pool: DatabaseContext,
    profile_name: String,
    category_table: String,
    product_table: String,
    order_table: String,
}

// Create a table with various data types for comprehensive testing
async fn create_data_type_test_table(pool: &DatabaseContext, table_name: &str, profile_name: &str) -> Result<(), tonic::Status> {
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
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_timestamp".into(), field_type: "instant(3)".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_bigint".into(), field_type: "bigint".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_money".into(), field_type: "numeric".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_date".into(), field_type: "date".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "my_decimal".into(), field_type: "numeric".into(), currency: String::new(),},
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(pool, table_def_request).await?;
    Ok(())
}

// Create foreign key test tables (category -> product -> order)
async fn create_foreign_key_test_tables(pool: &DatabaseContext, profile_name: &str, category_table: &str, product_table: &str, order_table: &str) -> Result<(), tonic::Status> {
    // Create category table first (no dependencies)
    let category_def = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.into(),
        table_name: category_table.into(),
        columns: vec![
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".into(), field_type: "text".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "description".into(), field_type: "text".into(), currency: String::new(),},
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(pool, category_def).await?;

    // Create product table with a link to category
    let product_def = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.into(),
        table_name: product_table.into(),
        columns: vec![
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                rounding: 0,
                name: category_table.to_string(),
                field_type: format!("link({})", category_table),
                currency: String::new(),
            },
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".into(), field_type: "text".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "price".into(), field_type: "numeric".into(), currency: String::new(),},
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(pool, product_def).await?;

    // Create order table with required link to product and optional link to category
    let order_def = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.into(),
        table_name: order_table.into(),
        columns: vec![
        TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false,
            name: product_table.to_string(),
            field_type: format!("link({})", product_table),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false,
            name: category_table.to_string(),
            field_type: format!("link({})", category_table),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "quantity".into(), field_type: "int".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "notes".into(), field_type: "text".into(), currency: String::new(),},
    ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(pool, order_def).await?;

    Ok(())
}

#[fixture]
async fn data_type_test_context() -> DataTypeTestContext {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("dtype_profile_{}", unique_id);
    let table_name = format!("dtype_table_{}", unique_id);

    create_data_type_test_table(&pool, &table_name, &profile_name).await
        .expect("Failed to create data type test table");

    DataTypeTestContext { pool, profile_name, table_name }
}

#[fixture]
async fn foreign_key_test_context() -> ForeignKeyTestContext {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("fk_profile_{}", unique_id);
    let category_table = format!("category_{}", unique_id);
    let product_table = format!("product_{}", unique_id);
    let order_table = format!("order_{}", unique_id);

    create_foreign_key_test_tables(&pool, &profile_name, &category_table, &product_table, &order_table).await
        .expect("Failed to create foreign key test tables");

    ForeignKeyTestContext { pool, profile_name, category_table, product_table, order_table }
}

// ========================================================================
// DATA TYPE VALIDATION TESTS
// ========================================================================


#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_correct_data_types_success(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;
    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Test String"));
    data.insert("my_bool".into(), create_bool_value(true));
    data.insert("my_timestamp".into(), crate::common::temporal_cell("2024-01-15T10:30:00"));
    data.insert("my_bigint".into(), crate::common::integer_cell(42));
    data.insert("my_money".into(), crate::common::decimal_cell("123.45")); // Use string for decimal
    data.insert("my_decimal".into(), crate::common::decimal_cell("999.99")); // Use string for decimal
    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };
    let response = post_table_data(&context.pool, request, &indexer_tx).await.unwrap();
    assert!(response.success);
    assert!(response.inserted_id > 0);
    let physical_columns = db_columns_for(
        &context.pool,
        &context.profile_name,
        &context.table_name,
        &["my_text", "my_bool", "my_timestamp", "my_bigint"],
    )
    .await;

    // Verify data was stored correctly
    let query = format!(
        r#"SELECT "{}" AS my_text, "{}" AS my_bool, "{}" AS my_timestamp, "{}" AS my_bigint FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0],
        physical_columns[1],
        physical_columns[2],
        physical_columns[3],
        context.profile_name,
        context.table_name
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let stored_text: String = row.get("my_text");
    let stored_bool: bool = row.get("my_bool");
    let stored_bigint: i64 = row.get("my_bigint");

    assert_eq!(stored_text, "Test String");
    assert!(stored_bool);
    assert_eq!(stored_bigint, 42);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_type_mismatch_string_for_boolean(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Required field"));
    data.insert("my_bool".into(), create_string_value("true")); // String instead of boolean

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let result = post_table_data(&context.pool, request, &indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Column 'my_bool' requires true or false."));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_type_mismatch_string_for_integer(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Required field"));
    data.insert("my_bigint".into(), create_string_value("not-an-integer"));

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let result = post_table_data(&context.pool, request, &indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Column 'my_bigint' requires an integer."));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_type_mismatch_number_for_boolean(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Required field"));
    data.insert("my_bool".into(), create_number_value(1.0)); // Number instead of boolean

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let result = post_table_data(&context.pool, request, &indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Column 'my_bool' requires true or false."));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_decimal_requires_string_not_number(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Required field"));
    data.insert("my_money".into(), crate::common::integer_cell(123)); // Integer instead of decimal

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let result = post_table_data(&context.pool, request, &indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Column 'my_money' requires a number."));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_invalid_timestamp_format(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Required field"));
    data.insert("my_timestamp".into(), crate::common::temporal_cell("not-a-date"));

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let result = post_table_data(&context.pool, request, &indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Invalid temporal value for my_timestamp"));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_float_for_integer_field(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Required field"));
    data.insert("my_bigint".into(), create_number_value(123.45)); // Float for integer field

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let result = post_table_data(&context.pool, request, &indexer_tx).await;
    assert!(result.is_err());

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Column 'my_bigint' requires an integer."));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_valid_timestamp_formats(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let valid_timestamps = vec![
        "2024-01-15T10:30:00",
        "2024-01-15 10:30:00",
        "2024-01-15T10:30:00.123",
        "2024-12-31T23:59:59",
        "1970-01-01T00:00:00",
    ];

    for (i, timestamp) in valid_timestamps.into_iter().enumerate() {
        let mut data = HashMap::new();
        data.insert("my_text".into(), create_string_value(&format!("Test {}", i)));
        data.insert("my_timestamp".into(), crate::common::temporal_cell(timestamp));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_ok(), "Failed for timestamp: {}", timestamp);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_boundary_integer_values(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Verify common signed integer boundaries remain valid in a BIGINT column.
    let boundary_values = vec![
        0,
        1,
        -1,
        2147483647,  // i32::MAX
        -2147483648, // i32::MIN
    ];

    for (i, value) in boundary_values.into_iter().enumerate() {
        let mut data = HashMap::new();
        data.insert("my_text".into(), create_string_value(&format!("Boundary test {}", i)));
        data.insert("my_bigint".into(), create_bigint_value(value));
        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            data: value_writes(data),
        };
        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_ok(), "Failed for boundary value: {}", value);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_null_values_for_all_types(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Required for test"));
    data.insert("my_bool".into(), create_null_value());
    data.insert("my_timestamp".into(), create_null_value());
    data.insert("my_bigint".into(), create_null_value());
    data.insert("my_money".into(), create_null_value());

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let response = post_table_data(&context.pool, request, &indexer_tx).await.unwrap();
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
        .bind(response.inserted_id)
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
// FOREIGN KEY CONSTRAINT TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_insert_with_valid_foreign_key(#[future] foreign_key_test_context: ForeignKeyTestContext) {
    let context = foreign_key_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // First, insert a category
    let mut category_data = HashMap::new();
    category_data.insert("name".into(), create_string_value("Electronics"));
    category_data.insert("description".into(), create_string_value("Electronic devices"));

    let category_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        data: value_writes(category_data),
    };

    let category_response = post_table_data(&context.pool, category_request, &indexer_tx).await.unwrap();
    let category_id = category_response.inserted_id;

    // Now insert a product with the valid category_id
    let mut product_data = HashMap::new();
    product_data.insert("name".into(), create_string_value("Laptop"));
    product_data.insert("price".into(), crate::common::decimal_cell("999.99")); // Use string for decimal
    product_data.insert(context.category_table.to_string(), crate::common::link_cell(category_id));

    let product_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        data: value_writes(product_data),
    };

    let result = post_table_data(&context.pool, product_request, &indexer_tx).await;
    assert!(result.is_ok(), "Insert with valid foreign key should succeed");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_insert_with_nonexistent_foreign_key(#[future] foreign_key_test_context: ForeignKeyTestContext) {
    let context = foreign_key_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Try to insert product with non-existent category_id
    let mut product_data = HashMap::new();
    product_data.insert("name".into(), create_string_value("Laptop"));
    product_data.insert("price".into(), crate::common::decimal_cell("999.99"));
    product_data.insert(context.category_table.to_string(), crate::common::link_cell(99999)); // Non-existent ID

    let product_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        data: value_writes(product_data),
    };

    let result = post_table_data(&context.pool, product_request, &indexer_tx).await;
    assert!(result.is_err(), "Insert with non-existent foreign key should fail");

    if let Err(err) = result {
        // Naming a row that is not there is the caller's mistake, and the
        // answer names the column in the caller's own vocabulary.
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(
            err.message().contains(&context.category_table),
            "expected the alias in: {}",
            err.message()
        );
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_insert_with_omitted_foreign_key_is_allowed(#[future] foreign_key_test_context: ForeignKeyTestContext) {
    let context = foreign_key_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // A link is a column like any other: nullable in SQL, with requiredness
    // expressed as a validation rule rather than baked into the schema.
    let mut product_data = HashMap::new();
    product_data.insert("name".into(), create_string_value("Laptop"));
    product_data.insert("price".into(), crate::common::decimal_cell("999.99"));
    // The link is left out entirely.

    let product_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        data: value_writes(product_data),
    };

    let result = post_table_data(&context.pool, product_request, &indexer_tx).await;
    assert!(result.is_ok(), "an unset link is allowed: {result:?}");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_insert_with_null_optional_foreign_key(#[future] foreign_key_test_context: ForeignKeyTestContext) {
    let context = foreign_key_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // First create a category and product for the required FK
    let mut category_data = HashMap::new();
    category_data.insert("name".into(), create_string_value("Electronics"));

    let category_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        data: value_writes(category_data),
    };

    let category_response = post_table_data(&context.pool, category_request, &indexer_tx).await.unwrap();

    let mut product_data = HashMap::new();
    product_data.insert("name".into(), create_string_value("Laptop"));
    product_data.insert("price".into(), crate::common::decimal_cell("999.99"));
    product_data.insert(context.category_table.to_string(), crate::common::link_cell(category_response.inserted_id));

    let product_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        data: value_writes(product_data),
    };

    let product_response = post_table_data(&context.pool, product_request, &indexer_tx).await.unwrap();

    // Now insert order with required product_id but without optional category_id
    let mut order_data = HashMap::new();
    order_data.insert("quantity".into(), crate::common::integer_cell(2));
    order_data.insert("notes".into(), create_string_value("Test order"));
    order_data.insert(context.product_table.to_string(), crate::common::link_cell(product_response.inserted_id));
    // Intentionally omit optional category_id

    let order_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.order_table.clone(),
        data: value_writes(order_data),
    };

    let result = post_table_data(&context.pool, order_request, &indexer_tx).await;
    assert!(result.is_ok(), "Insert with NULL optional foreign key should succeed");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_multiple_foreign_keys_scenario(#[future] foreign_key_test_context: ForeignKeyTestContext) {
    let context = foreign_key_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Create category
    let mut category_data = HashMap::new();
    category_data.insert("name".into(), create_string_value("Books"));

    let category_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        data: value_writes(category_data),
    };

    let category_response = post_table_data(&context.pool, category_request, &indexer_tx).await.unwrap();

    // Create product
    let mut product_data = HashMap::new();
    product_data.insert("name".into(), create_string_value("Programming Book"));
    product_data.insert("price".into(), crate::common::decimal_cell("49.99"));
    product_data.insert(context.category_table.to_string(), crate::common::link_cell(category_response.inserted_id));

    let product_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        data: value_writes(product_data),
    };

    let product_response = post_table_data(&context.pool, product_request, &indexer_tx).await.unwrap();

    // Create order with both foreign keys
    let mut order_data = HashMap::new();
    order_data.insert("quantity".into(), crate::common::integer_cell(3));
    order_data.insert("notes".into(), create_string_value("Bulk order"));
    order_data.insert(context.product_table.to_string(), crate::common::link_cell(product_response.inserted_id));
    order_data.insert(context.category_table.to_string(), crate::common::link_cell(category_response.inserted_id));

    let order_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.order_table.clone(),
        data: value_writes(order_data),
    };

    let result = post_table_data(&context.pool, order_request, &indexer_tx).await;
    assert!(result.is_ok(), "Insert with multiple valid foreign keys should succeed");
    let quantity_column =
        db_column_for(&context.pool, &context.profile_name, &context.order_table, "quantity").await;

    // A link is stored under its ordinal, like every other column, so the
    // physical name has to be resolved from the alias.
    let product_id_col = db_column_for(
        &context.pool,
        &context.profile_name,
        &context.order_table,
        &context.product_table,
    )
    .await;
    let category_id_col = db_column_for(
        &context.pool,
        &context.profile_name,
        &context.order_table,
        &context.category_table,
    )
    .await;

    let query = format!(
        r#"SELECT "{}" AS quantity, "{}", "{}" FROM "{}"."{}" WHERE id = $1"#,
        quantity_column, product_id_col, category_id_col, context.profile_name, context.order_table
    );

    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(result.unwrap().inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    // Fix: quantity is defined as "integer" in the foreign key test context, so use i32
    let quantity: i32 = row.get("quantity");
    let stored_product_id: i64 = row.get(product_id_col.as_str());
    let stored_category_id: Option<i64> = row.get(category_id_col.as_str());

    assert_eq!(quantity, 3);
    assert_eq!(stored_product_id, product_response.inserted_id);
    assert_eq!(stored_category_id.unwrap(), category_response.inserted_id);
}

// ========================================================================
// ADDITIONAL EDGE CASE TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_extremely_large_decimal_numbers(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let large_decimals = vec![
        "1000000000.0000",
        "999999999999.99",
        "-999999999999.99",
        "0.0001",
    ];

    for (i, decimal_str) in large_decimals.into_iter().enumerate() {
        let mut data = HashMap::new();
        data.insert("my_text".into(), create_string_value(&format!("Large decimal test {}", i)));
        data.insert("my_money".into(), crate::common::decimal_cell(decimal_str));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_ok(), "Failed for large decimal: {}", decimal_str);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_boolean_edge_cases(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let boolean_values = vec![true, false];

    for (i, bool_val) in boolean_values.into_iter().enumerate() {
        let mut data = HashMap::new();
        data.insert("my_text".into(), create_string_value(&format!("Boolean test {}", i)));
        data.insert("my_bool".into(), create_bool_value(bool_val));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            data: value_writes(data),
        };

        let response = post_table_data(&context.pool, request, &indexer_tx).await.unwrap();
        let my_bool_column =
            db_column_for(&context.pool, &context.profile_name, &context.table_name, "my_bool").await;

        // Verify boolean was stored correctly
        let query = format!(
            r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
            my_bool_column, context.profile_name, context.table_name
        );

        let stored_bool: bool = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(query.as_str()))
            .bind(response.inserted_id)
            .fetch_one(&context.pool)
            .await
            .unwrap();

        assert_eq!(stored_bool, bool_val);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_decimal_precision_handling(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let decimal_values = vec![
        "0.01",
        "99.99", 
        "123.45",
        "999.99",
        "-123.45",
    ];

    for (i, decimal_val) in decimal_values.into_iter().enumerate() {
        let mut data = HashMap::new();
        data.insert("my_text".into(), create_string_value(&format!("Decimal test {}", i)));
        data.insert("my_decimal".into(), crate::common::decimal_cell(decimal_val));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_ok(), "Failed for decimal value: {}", decimal_val);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_invalid_decimal_string_formats(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let invalid_decimals = vec![
        "not-a-number",
        "123.45.67", 
        "abc123",
        "",
        "  ",
    ];

    for (i, invalid_decimal) in invalid_decimals.into_iter().enumerate() {
        let mut data = HashMap::new();
        data.insert("my_text".into(), create_string_value(&format!("Invalid decimal test {}", i)));
        data.insert("my_decimal".into(), crate::common::decimal_cell(invalid_decimal));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;

        // Empty/whitespace decimals are no longer coerced to NULL; every value
        // here is an invalid decimal and must be rejected. To store NULL the
        // caller sends an explicit null value instead.
        assert!(result.is_err(), "Should fail for invalid decimal: {:?}", invalid_decimal);
        if let Err(err) = result {
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            assert!(err.message().contains("Invalid decimal string format"));
        }
    }
}


#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_mixed_null_and_valid_data(#[future] data_type_test_context: DataTypeTestContext) {
    let context = data_type_test_context.await;
    let indexer_tx = create_test_indexer_channel().await;
    let mut data = HashMap::new();
    data.insert("my_text".into(), create_string_value("Mixed data test"));
    data.insert("my_bool".into(), create_bool_value(true));
    data.insert("my_timestamp".into(), create_null_value());
    data.insert("my_bigint".into(), crate::common::integer_cell(42));
    data.insert("my_money".into(), create_null_value());
    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };
    let response = post_table_data(&context.pool, request, &indexer_tx).await.unwrap();
    assert!(response.success);
    let physical_columns = db_columns_for(
        &context.pool,
        &context.profile_name,
        &context.table_name,
        &["my_text", "my_bool", "my_timestamp", "my_bigint", "my_money"],
    )
    .await;

    // Verify mixed null and valid data was stored correctly
    let query = format!(
        r#"SELECT "{}" AS my_text, "{}" AS my_bool, "{}" AS my_timestamp, "{}" AS my_bigint, "{}" AS my_money FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0],
        physical_columns[1],
        physical_columns[2],
        physical_columns[3],
        physical_columns[4],
        context.profile_name,
        context.table_name
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let stored_text: String = row.get("my_text");
    let stored_bool: bool = row.get("my_bool");
    let stored_timestamp: Option<jiff_sqlx::Timestamp> = row.get("my_timestamp");
    let stored_bigint: i64 = row.get("my_bigint");
    let stored_money: Option<Decimal> = row.get("my_money");

    assert_eq!(stored_text, "Mixed data test");
    assert!(stored_bool);
    assert!(stored_timestamp.is_none());
    assert_eq!(stored_bigint, 42);
    assert!(stored_money.is_none());
}

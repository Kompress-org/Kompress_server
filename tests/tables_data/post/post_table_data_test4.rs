// tests/tables_data/handlers/post_table_data_test4.rs

use rust_decimal::Decimal;
use rust_decimal_macros::dec;

// Helper to create a protobuf Value from a string
fn proto_string(s: &str) -> Value {
    Value {
        kind: Some(Kind::Text(s.to_string())),
    }
}

// Helper to create a protobuf Value from a number
fn proto_number(n: i64) -> Value {
    Value {
        kind: Some(Kind::Integer(n)),
    }
}

// Helper to create a protobuf Null Value
fn proto_null() -> Value {
    Value {
        kind: Some(Kind::Empty(common::proto::kompress::common::Empty {})),
    }
}

// Helper function to create a table with various decimal types for testing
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
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "product_name".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
            // Standard money column
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "price".into(),
                field_type: "numeric".into(),
                currency: String::new(),
            },
            // Column for things like exchange rates or precise factors
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "rate".into(),
                field_type: "numeric".into(),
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

// A new test context fixture for our financial table
#[fixture]
async fn decimal_test_context() -> TestContext {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("decimal_profile_{}", unique_id);
    let table_name = format!("invoices_{}", unique_id);

    create_financial_table(&pool, &table_name, &profile_name)
        .await
        .expect("Failed to create decimal test table");

    let (tx, _rx) = mpsc::channel(100);

    TestContext {
        pool,
        profile_name,
        table_name,
        indexer_tx: tx,
    }
}

// ========= DECIMAL/NUMERIC DATA TYPE TESTS =========

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_insert_valid_decimal_string(#[future] decimal_test_context: TestContext) {
    let context = decimal_test_context.await;
    let mut data = HashMap::new();
    data.insert("product_name".into(), proto_string("Laptop"));
    data.insert("price".into(), crate::common::decimal_cell("1499.99"));
    data.insert("rate".into(), crate::common::decimal_cell("-0.12345"));

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let response = post_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    assert!(response.success);
    let physical_columns = db_columns(&context, &["price", "rate"]).await;

    let query = format!(
        r#"SELECT "{}" AS price, "{}" AS rate FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0], physical_columns[1], context.profile_name, context.table_name
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let price: Decimal = row.get("price");
    let rate: Decimal = row.get("rate");

    assert_eq!(price, dec!(1499.99));
    assert_eq!(rate, dec!(-0.12345));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_insert_decimal_from_number_fails(#[future] decimal_test_context: TestContext) {
    let context = decimal_test_context.await;
    let mut data = HashMap::new();
    data.insert("product_name".into(), proto_string("Mouse"));
    // An integer kind does not satisfy a decimal column.
    data.insert("price".into(), proto_number(75));

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    // The operation should fail.
    let result = post_table_data(&context.pool, request, &context.indexer_tx).await;
    assert!(result.is_err());

    // Verify the error is correct.
    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(status
        .message()
        .contains("Column 'price' requires a number."));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_insert_null_and_empty_string_for_decimal(
    #[future] decimal_test_context: TestContext,
) {
    let context = decimal_test_context.await;
    let mut data = HashMap::new();
    data.insert("product_name".into(), proto_string("Monitor"));
    // Empty/whitespace decimals are now rejected, so NULL must be sent explicitly.
    data.insert("price".into(), proto_null());
    data.insert("rate".into(), proto_null()); // Explicit NULL

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let response = post_table_data(&context.pool, request, &context.indexer_tx)
        .await
        .unwrap();
    assert!(response.success);
    let physical_columns = db_columns(&context, &["price", "rate"]).await;

    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}" AS price, "{}" AS rate FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0], physical_columns[1], context.profile_name, context.table_name
    )))
    .bind(response.inserted_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();

    let price: Option<Decimal> = row.get("price");
    let rate: Option<Decimal> = row.get("rate");

    assert!(price.is_none());
    assert!(rate.is_none());
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_invalid_decimal_string_fails(#[future] decimal_test_context: TestContext) {
    let context = decimal_test_context.await;
    let mut data = HashMap::new();
    data.insert("product_name".into(), proto_string("Bad Data"));
    data.insert("price".into(), crate::common::decimal_cell("not-a-number"));

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        data: value_writes(data),
    };

    let result = post_table_data(&context.pool, request, &context.indexer_tx).await;
    assert!(result.is_err());
    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(status
        .message()
        .contains("Invalid decimal string format for column 'price'"));
}

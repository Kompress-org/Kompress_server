// ========================================================================
// COMPREHENSIVE INTEGER ROBUSTNESS TESTS - ADD TO TEST FILE 5
// ========================================================================

#[derive(Clone)]
struct IntegerRobustnessTestContext {
    pool: DatabaseContext,
    profile_name: String,
    mixed_integer_table: String,
    bigint_only_table: String,
    integer_only_table: String,
}

// Create tables with different integer type combinations
async fn create_integer_robustness_tables(pool: &DatabaseContext, profile_name: &str) -> Result<IntegerRobustnessTestContext, tonic::Status> {
    let unique_id = generate_unique_id();
    let mixed_table = format!("mixed_int_table_{}", unique_id);
    let bigint_table = format!("bigint_table_{}", unique_id);
    let integer_table = format!("integer_table_{}", unique_id);

    // Table with both INTEGER and BIGINT columns
    let mixed_def = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.into(),
        table_name: mixed_table.clone(),
        columns: vec![
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".into(), field_type: "text".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "small_int".into(), field_type: "int".into(), currency: String::new(),},      // i32
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "big_int".into(), field_type: "bigint".into(), currency: String::new(),},    // i64
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "another_int".into(), field_type: "int".into(), currency: String::new(),},       // i32 (alias)
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "another_bigint".into(), field_type: "bigint".into(), currency: String::new(),}, // i64 (alias)
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(pool, mixed_def).await?;

    // Table with only BIGINT columns
    let bigint_def = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.into(),
        table_name: bigint_table.clone(),
        columns: vec![
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".into(), field_type: "text".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "value1".into(), field_type: "bigint".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "value2".into(), field_type: "bigint".into(), currency: String::new(),},
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(pool, bigint_def).await?;

    // Table with only INTEGER columns  
    let integer_def = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.into(),
        table_name: integer_table.clone(),
        columns: vec![
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".into(), field_type: "text".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "value1".into(), field_type: "int".into(), currency: String::new(),},
            TableColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), unique: false, linked_value: None, child_reference: None, accounting: None, exchange_rate: None, row_currency: None, required: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "value2".into(), field_type: "int".into(), currency: String::new(),},
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(pool, integer_def).await?;

    Ok(IntegerRobustnessTestContext {
        pool: pool.clone(),
        profile_name: profile_name.to_string(),
        mixed_integer_table: mixed_table,
        bigint_only_table: bigint_table,
        integer_only_table: integer_table,
    })
}

#[fixture]
async fn integer_robustness_context() -> IntegerRobustnessTestContext {
    let pool = setup_isolated_db().await;
    let unique_id = generate_unique_id();
    let profile_name = format!("int_robust_profile_{}", unique_id);
    
    create_integer_robustness_tables(&pool, &profile_name).await
        .expect("Failed to create integer robustness test tables")
}

// ========================================================================
// BOUNDARY AND OVERFLOW TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_integer_boundary_values_comprehensive(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Test i32 boundaries on INTEGER columns
    let i32_boundary_tests = vec![
        (2147483647, "i32::MAX"),
        (-2147483648, "i32::MIN"),
        (2147483646, "i32::MAX - 1"),
        (-2147483647, "i32::MIN + 1"),
        (0, "zero"),
        (1, "one"),
        (-1, "negative one"),
    ];

    for (value, description) in i32_boundary_tests {
        let mut data = HashMap::new();
        data.insert("name".into(), create_string_value(&format!("i32 test: {}", description)));
        data.insert("value1".into(), create_bigint_value(value));
        data.insert("value2".into(), create_bigint_value(value));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.integer_only_table.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_ok(), "Failed for i32 value {}: {}", value, description);
        let physical_columns = db_columns_for(
            &context.pool,
            &context.profile_name,
            &context.integer_only_table,
            &["value1", "value2"],
        )
        .await;

        // Verify correct storage
        let response = result.unwrap();
        let query = format!(
            r#"SELECT "{}" AS value1, "{}" AS value2 FROM "{}"."{}" WHERE id = $1"#,
            physical_columns[0],
            physical_columns[1],
            context.profile_name,
            context.integer_only_table
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(response.inserted_id)
            .fetch_one(&context.pool)
            .await
            .unwrap();

        let stored_val1: i32 = row.get("value1");
        let stored_val2: i32 = row.get("value2");
        assert_eq!(stored_val1, value as i32);
        assert_eq!(stored_val2, value as i32);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_bigint_boundary_values_comprehensive(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    let i64_boundary_tests = vec![
        (i64::MAX, "i64::MAX"),
        (i64::MIN, "i64::MIN"),
        (9223372036854774784, "Close to i64::MAX"),
        (-9223372036854774784, "Close to i64::MIN"),
        (4611686018427387904, "Positive half-range value"),
        (-4611686018427387904, "Negative half-range value"),
        (2147483647, "i32::MAX in i64 column"),
        (-2147483648, "i32::MIN in i64 column"),
        (1000000000000, "One trillion"),
        (-1000000000000, "Negative one trillion"),
    ];

    for (value, description) in i64_boundary_tests {
        let mut data = HashMap::new();
        data.insert("name".into(), create_string_value(&format!("i64 test: {}", description)));
        data.insert("value1".into(), create_bigint_value(value));
        data.insert("value2".into(), create_bigint_value(value));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.bigint_only_table.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_ok(), "Failed for i64 value {}: {}", value, description);
        let physical_columns = db_columns_for(
            &context.pool,
            &context.profile_name,
            &context.bigint_only_table,
            &["value1", "value2"],
        )
        .await;

        // Verify correct storage
        let response = result.unwrap();
        let query = format!(
            r#"SELECT "{}" AS value1, "{}" AS value2 FROM "{}"."{}" WHERE id = $1"#,
            physical_columns[0],
            physical_columns[1],
            context.profile_name,
            context.bigint_only_table
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(response.inserted_id)
            .fetch_one(&context.pool)
            .await
            .unwrap();

        let stored_val1: i64 = row.get("value1");
        let stored_val2: i64 = row.get("value2");
        assert_eq!(stored_val1, value);
        assert_eq!(stored_val2, value);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_integer_overflow_rejection_i32(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Values that should be rejected for INTEGER columns
    let overflow_values = vec![
        (2147483648, "i32::MAX + 1"),
        (-2147483649, "i32::MIN - 1"),
        (3000000000, "3 billion"),
        (-3000000000, "negative 3 billion"),
        (4294967296, "2^32"),
        (9223372036854775807, "i64::MAX (should fail on i32)"),
    ];

    for (value, description) in overflow_values {
        let mut data = HashMap::new();
        data.insert("name".into(), create_string_value(&format!("Overflow test: {}", description)));
        data.insert("value1".into(), create_bigint_value(value));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.integer_only_table.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_err(), "Should have failed for i32 overflow value {}: {}", value, description);

        if let Err(err) = result {
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            assert!(err.message().contains("Integer value out of range for INTEGER column"));
        }
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_bigint_overflow_rejection_i64(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Values that should be rejected when a BIGINT is sent as NumberValue.
    let overflow_values = vec![
        (f64::INFINITY, "Positive infinity"),
        (f64::NEG_INFINITY, "Negative infinity"),
        (1e20, "Very large number (100,000,000,000,000,000,000)"),
        (-1e20, "Very large negative number"),
        (9007199254740992.0, "First integer outside the exact NumberValue range"),
        (9223372036854775808.0, "i64::MAX rounded upward as NumberValue"),
        (1e25, "Extremely large number"),
        (-1e25, "Extremely large negative number"),
        (f64::MAX, "f64::MAX"),
        (f64::MIN, "f64::MIN"),
    ];

    for (value, description) in overflow_values {
        let mut data = HashMap::new();
        data.insert("name".into(), create_string_value(&format!("i64 Overflow test: {}", description)));
        data.insert("value1".into(), create_number_value(value));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.bigint_only_table.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;

        assert!(result.is_err(), "Should have failed for i64 overflow value {}: {}", value, description);

        if let Err(err) = result {
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            // Check for either message format (the new robust check should catch these)
            let message = err.message();
            assert!(
                message.contains("requires an integer.") ||
                message.contains("Invalid decimal string format"),
                "Unexpected error message for {}: {}",
                description,
                message
            );
        }
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_bigint_successful_roundtrip_values(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Values that SHOULD successfully round-trip and be accepted
    let successful_values = vec![
        (i64::MAX, "i64::MAX"),
        (i64::MIN, "i64::MIN"),
        (9223372036854774784, "Close to i64::MAX"),
        (-9223372036854774784, "Close to i64::MIN"),
        (0, "Zero"),
        (1, "One"),
        (-1, "Negative one"),
        (2147483647, "i32::MAX"),
        (-2147483648, "i32::MIN"),
    ];

    for (value, description) in successful_values {
        let mut data = HashMap::new();
        data.insert("name".into(), create_string_value(&format!("Successful test: {}", description)));
        data.insert("value1".into(), create_bigint_value(value));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.bigint_only_table.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_ok(), "Should have succeeded for legitimate i64 value {}: {}", value, description);

        // Verify it was stored correctly
        if let Ok(response) = result {
            let value1_column = db_column_for(
                &context.pool,
                &context.profile_name,
                &context.bigint_only_table,
                "value1",
            )
            .await;
            let query = format!(
                r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
                value1_column, context.profile_name, context.bigint_only_table
            );
            let stored_value: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
                .bind(response.inserted_id)
                .fetch_one(&context.pool)
                .await
                .unwrap();

            assert_eq!(stored_value, value, "Stored value should match for {}", description);
        }
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_mixed_integer_types_in_same_table(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Test inserting different values into different integer types in the same table
    let test_cases = vec![
        (42, 1000000000000_i64, "Small i32, large i64"),
        (2147483647, 9223372036854774784_i64, "i32::MAX, near i64::MAX"),
        (-2147483648, -9223372036854774784_i64, "i32::MIN, near i64::MIN"),
        (0, 0_i64, "Both zero"),
        (-1, -1_i64, "Both negative one"),
    ];

    for (i32_val, i64_val, description) in test_cases {
        let mut data = HashMap::new();
        data.insert("name".into(), create_string_value(&format!("Mixed test: {}", description)));
        data.insert("small_int".into(), create_bigint_value(i32_val));
        data.insert("big_int".into(), create_bigint_value(i64_val));
        data.insert("another_int".into(), create_bigint_value(i32_val));
        data.insert("another_bigint".into(), create_bigint_value(i64_val));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.mixed_integer_table.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_ok(), "Failed for mixed integer test: {}", description);
        let physical_columns = db_columns_for(
            &context.pool,
            &context.profile_name,
            &context.mixed_integer_table,
            &["small_int", "big_int", "another_int", "another_bigint"],
        )
        .await;

        // Verify correct storage with correct types
        let response = result.unwrap();
        let query = format!(
            r#"SELECT "{}" AS small_int, "{}" AS big_int, "{}" AS another_int, "{}" AS another_bigint FROM "{}"."{}" WHERE id = $1"#,
            physical_columns[0],
            physical_columns[1],
            physical_columns[2],
            physical_columns[3],
            context.profile_name,
            context.mixed_integer_table
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(response.inserted_id)
            .fetch_one(&context.pool)
            .await
            .unwrap();

        let stored_small_int: i32 = row.get("small_int");
        let stored_big_int: i64 = row.get("big_int");
        let stored_another_int: i32 = row.get("another_int");
        let stored_another_bigint: i64 = row.get("another_bigint");

        assert_eq!(stored_small_int, i32_val as i32);
        assert_eq!(stored_big_int, i64_val);
        assert_eq!(stored_another_int, i32_val as i32);
        assert_eq!(stored_another_bigint, i64_val);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_wrong_type_for_mixed_integer_columns(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Try to put i64 values into i32 columns
    let mut data = HashMap::new();
    data.insert("name".into(), create_string_value("Wrong type test"));
    data.insert("small_int".into(), crate::common::integer_cell(3000000000)); // Too big for i32
    data.insert("big_int".into(), crate::common::integer_cell(42)); // This should be fine

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.mixed_integer_table.clone(),
        data: value_writes(data),
    };

    let result = post_table_data(&context.pool, request, &indexer_tx).await;
    assert!(result.is_err(), "Should fail when putting i64 value in i32 column");

    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("Integer value out of range for INTEGER column"));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_float_precision_edge_cases(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Test values that have fractional parts (should be rejected)
    let fractional_values = vec![
        (42.1, "42.1"),
        (42.9, "42.9"),
        (42.000001, "42.000001"),
        (-42.5, "-42.5"),
        (0.1, "0.1"),
        (2147483646.5, "Near i32::MAX with fraction"),
    ];

    for (value, description) in fractional_values {
        let mut data = HashMap::new();
        data.insert("name".into(), create_string_value(&format!("Float test: {}", description)));
        data.insert("value1".into(), create_number_value(value));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.integer_only_table.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_err(), "Should fail for fractional value {}: {}", value, description);

        if let Err(err) = result {
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            assert!(err.message().contains("requires an integer."));
        }
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_null_integer_handling_comprehensive(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Test null values in mixed integer table
    let mut data = HashMap::new();
    data.insert("name".into(), create_string_value("Null integer test"));
    data.insert("small_int".into(), create_null_value());
    data.insert("big_int".into(), create_null_value());
    data.insert("another_int".into(), crate::common::integer_cell(42));
    data.insert("another_bigint".into(), crate::common::integer_cell(1000000000000));

    let request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.mixed_integer_table.clone(),
        data: value_writes(data),
    };

    let result = post_table_data(&context.pool, request, &indexer_tx).await;
    assert!(result.is_ok(), "Should succeed with null integer values");
    let physical_columns = db_columns_for(
        &context.pool,
        &context.profile_name,
        &context.mixed_integer_table,
        &["small_int", "big_int", "another_int", "another_bigint"],
    )
    .await;

    // Verify null storage
    let response = result.unwrap();
    let query = format!(
        r#"SELECT "{}" AS small_int, "{}" AS big_int, "{}" AS another_int, "{}" AS another_bigint FROM "{}"."{}" WHERE id = $1"#,
        physical_columns[0],
        physical_columns[1],
        physical_columns[2],
        physical_columns[3],
        context.profile_name,
        context.mixed_integer_table
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(response.inserted_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    let stored_small_int: Option<i32> = row.get("small_int");
    let stored_big_int: Option<i64> = row.get("big_int");
    let stored_another_int: i32 = row.get("another_int");
    let stored_another_bigint: i64 = row.get("another_bigint");

    assert!(stored_small_int.is_none());
    assert!(stored_big_int.is_none());
    assert_eq!(stored_another_int, 42);
    assert_eq!(stored_another_bigint, 1000000000000);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_concurrent_mixed_integer_inserts(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Test concurrent inserts with different integer types
    let tasks: Vec<_> = (0..10).map(|i| {
        let context = context.clone();
        let indexer_tx = indexer_tx.clone();
        
        tokio::spawn(async move {
            let mut data = HashMap::new();
            data.insert("name".into(), create_string_value(&format!("Concurrent test {}", i)));
            data.insert("small_int".into(), create_bigint_value((i * 1000) as i64));
            data.insert("big_int".into(), create_bigint_value(i as i64 * 1000000000000));
            data.insert("another_int".into(), create_bigint_value((i * -100) as i64));
            data.insert("another_bigint".into(), create_bigint_value(i as i64 * -1000000000000));

            let request = PostTableDataRequest {
                profile_name: context.profile_name.clone(),
                table_name: context.mixed_integer_table.clone(),
                data: value_writes(data),
            };

            post_table_data(&context.pool, request, &indexer_tx).await
        })
    }).collect();

    // Wait for all tasks to complete
    let results = futures::future::join_all(tasks).await;
    
    // All should succeed
    for (i, result) in results.into_iter().enumerate() {
        let task_result = result.expect("Task should not panic");
        assert!(task_result.is_ok(), "Concurrent insert {} should succeed", i);
    }
}

// ========================================================================
// PERFORMANCE AND STRESS TESTS
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_rapid_integer_inserts_stress(#[future] integer_robustness_context: IntegerRobustnessTestContext) {
    let context = integer_robustness_context.await;
    let indexer_tx = create_test_indexer_channel().await;

    // Rapid sequential inserts with alternating integer types
    let start = std::time::Instant::now();
    
    for i in 0..100 {
        let mut data = HashMap::new();
        data.insert("name".into(), create_string_value(&format!("Stress test {}", i)));
        
        // Alternate between different boundary values
        let small_val = match i % 4 {
            0 => 2147483647,  // i32::MAX
            1 => -2147483648, // i32::MIN
            2 => 0,
            _ => (i as i64) * 1000,
        };
        
        let big_val = match i % 4 {
            0 => 9223372036854774784_i64,  // Near i64::MAX
            1 => -9223372036854774784_i64, // Near i64::MIN
            2 => 0_i64,
            _ => i as i64 * 1000000000000_i64,
        };
        
        data.insert("small_int".into(), create_bigint_value(small_val));
        data.insert("big_int".into(), create_bigint_value(big_val));
        data.insert("another_int".into(), create_bigint_value(small_val));
        data.insert("another_bigint".into(), create_bigint_value(big_val));

        let request = PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.mixed_integer_table.clone(),
            data: value_writes(data),
        };

        let result = post_table_data(&context.pool, request, &indexer_tx).await;
        assert!(result.is_ok(), "Rapid insert {} should succeed", i);
    }
    
    let duration = start.elapsed();
    println!("100 mixed integer inserts took: {:?}", duration);
    
    // Should complete in reasonable time (adjust threshold as needed)
    assert!(duration.as_secs() < 10, "Stress test took too long: {:?}", duration);
}

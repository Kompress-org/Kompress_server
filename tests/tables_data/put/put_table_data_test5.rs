// tests/tables_data/handlers/put_table_data_test5.rs

// ========================================================================
// MISSING TEST SCENARIOS REPLICATED FROM POST TESTS
// ========================================================================

// Fixture to provide a closed database pool, simulating a connection error.
// This is needed for the database error test.
#[fixture]
async fn closed_test_context() -> TestContext {
    let context = test_context().await;
    context.pool.close().await;
    context
}

// Test 1: Ensure that an update fails gracefully when the database is unavailable.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_table_data_database_error(
    #[future] closed_test_context: TestContext,
) {
    // Arrange
    let context = closed_test_context.await;
    // The record ID doesn't matter as the connection is already closed.
    let record_id = 1;

    // Act
    let mut update_data = HashMap::new();
    update_data.insert(
        "firma".to_string(),
        string_to_proto_value("This will fail"),
    );
    let request = PutTableDataRequest {
        inventory_review: None,
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: update_data,
        expected_revision: 1,
    };
    let result =
        put_table_data(&context.pool, request, &context.indexer_tx).await;

    // Assert
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Internal);
}

// Test 2: Ensure that updating a required foreign key to NULL is not allowed.
// This uses the `foreign_key_update_test_context` from `put_table_data_test3.rs`.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_required_foreign_key_to_null_fails(
    #[future]
    foreign_key_update_test_context: ForeignKeyUpdateTestContext,
) {
    let context = foreign_key_update_test_context.await;

    // Arrange: Create a category and a product linked to it.
    let mut category_data = HashMap::new();
    category_data
        .insert("name".to_string(), string_to_proto_value("Test Category"));
    let category_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        data: category_data,
        inventory_review: None,
    };
    let category_response = post_table_data(
        &context.pool,
        category_request,
        &context.indexer_tx,
    )
    .await
    .unwrap();
    let category_id = category_response.inserted_id;

    let mut product_data = HashMap::new();
    product_data
        .insert("name".to_string(), string_to_proto_value("Test Product"));
    product_data.insert(
        context.category_table.to_string(),
        Value { kind: Some(Kind::NumberValue(category_id as f64)) },
    );
    let product_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        data: product_data,
        inventory_review: None,
    };
    let product_response =
        post_table_data(&context.pool, product_request, &context.indexer_tx)
            .await
            .unwrap();
    let product_id = product_response.inserted_id;

    // Act: Attempt to update the product's required foreign key to NULL.
    let mut update_data = HashMap::new();
    update_data.insert(
        context.category_table.to_string(),
        Value { kind: Some(Kind::NullValue(0)) },
    );

    let update_request = PutTableDataRequest {
        inventory_review: None,
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        id: product_id,
        data: update_data,
        expected_revision: 1,
    };

    let result =
        put_table_data(&context.pool, update_request, &context.indexer_tx)
            .await;

    // Assert: The operation should fail through server-side required-field validation.
    assert!(
        result.is_err(),
        "Update of required foreign key to NULL should fail"
    );
    let err = result.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        err.message(),
        format!(
            "Validation failed for column '{}': value is required",
            context.category_table
        )
    );
}

// tests/tables_data/handlers/put_table_data_test6.rs

// ========================================================================
// MISSING DATA TYPE VALIDATION TESTS FOR PUT HANDLER
// ========================================================================

// Note: These tests are replicated from post_table_data_test3.rs to ensure
// the PUT handler has the same level of type validation coverage as the POST handler.

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_type_mismatch_string_for_integer(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    // Arrange
    let context = data_type_test_context.await;
    let created = create_initial_data_type_row(&context).await;

    // Act: Attempt to update an integer column with a string value.
    let mut update_data = HashMap::new();
    update_data.insert(
        "my_bigint".to_string(),
        create_string_value("not-an-integer"),
    );

    let request = PutTableDataRequest {
        inventory_review: None,
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: created.id,
        data: update_data,
        expected_revision: created.row_revision,
    };

    let result =
        put_table_data(&context.pool, request, &context.indexer_tx).await;

    // Assert
    assert!(result.is_err());
    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err
            .message()
            .contains("Expected integer string for BIGINT column 'my_bigint'"));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_type_mismatch_number_for_boolean(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    // Arrange
    let context = data_type_test_context.await;
    let created = create_initial_data_type_row(&context).await;

    // Act: Attempt to update a boolean column with a number value.
    let mut update_data = HashMap::new();
    update_data.insert("my_bool".to_string(), create_number_value(1.0));

    let request = PutTableDataRequest {
        inventory_review: None,
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: created.id,
        data: update_data,
        expected_revision: created.row_revision,
    };

    let result =
        put_table_data(&context.pool, request, &context.indexer_tx).await;

    // Assert
    assert!(result.is_err());
    if let Err(err) = result {
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err
            .message()
            .contains("Expected boolean for column 'my_bool'"));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_with_various_valid_timestamp_formats(
    #[future] data_type_test_context: DataTypeTestContext,
) {
    // Arrange
    let context = data_type_test_context.await;
    let created = create_initial_data_type_row(&context).await;
    let mut revision = created.row_revision;

    let valid_timestamps = vec![
        "2025-06-24T18:30:00",
        "2023-01-01T00:00:00",
        "2024-02-29T12:00:00.123456",
        "1999-12-31T23:59:59.999",
    ];

    for timestamp_str in valid_timestamps {
        // Act
        let mut update_data = HashMap::new();
        update_data.insert(
            "my_timestamp".to_string(),
            create_string_value(timestamp_str),
        );

        let request = PutTableDataRequest {
            inventory_review: None,
            profile_name: context.profile_name.clone(),
            table_name: context.table_name.clone(),
            id: created.id,
            data: update_data,
            expected_revision: revision,
        };

        let result =
            put_table_data(&context.pool, request, &context.indexer_tx).await;

        // Assert
        assert!(
            result.is_ok(),
            "Update should succeed for valid timestamp format: {}",
            timestamp_str
        );
        revision = result.unwrap().row_revision;
        let my_timestamp_column =
            db_column_for(&context.pool, &context.profile_name, &context.table_name, "my_timestamp")
                .await;

        // Verify the value was stored correctly
        let stored_timestamp: jiff_sqlx::Timestamp =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
                my_timestamp_column, context.profile_name, context.table_name
            )))
            .bind(created.id)
            .fetch_one(&context.pool)
            .await
            .unwrap();

        let expected_timestamp = timestamp_str.parse::<jiff::civil::DateTime>()
            .unwrap()
            .to_zoned(jiff::tz::TimeZone::UTC)
            .unwrap()
            .timestamp();
        assert_eq!(stored_timestamp.to_jiff(), expected_timestamp);
    }
}

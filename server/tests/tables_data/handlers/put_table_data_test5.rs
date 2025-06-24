// tests/tables_data/handlers/put_table_data_test5.rs

// ========================================================================
// MISSING TEST SCENARIOS REPLICATED FROM POST TESTS
// ========================================================================

// Fixture to provide a closed database pool, simulating a connection error.
// This is needed for the database error test.
#[fixture]
async fn closed_test_context() -> TestContext {
    let mut context = test_context().await;
    context.pool.close().await;
    context
}

// Test 1: Ensure that an update fails gracefully when the database is unavailable.
#[rstest]
#[tokio::test]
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
        profile_name: context.profile_name.clone(),
        table_name: context.table_name.clone(),
        id: record_id,
        data: update_data,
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
        format!("{}_id", context.category_table),
        Value { kind: Some(Kind::NumberValue(category_id as f64)) },
    );
    let product_request = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        data: product_data,
    };
    let product_response =
        post_table_data(&context.pool, product_request, &context.indexer_tx)
            .await
            .unwrap();
    let product_id = product_response.inserted_id;

    // Act: Attempt to update the product's required foreign key to NULL.
    let mut update_data = HashMap::new();
    update_data.insert(
        format!("{}_id", context.category_table),
        Value { kind: Some(Kind::NullValue(0)) },
    );

    let update_request = PutTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        id: product_id,
        data: update_data,
    };

    let result =
        put_table_data(&context.pool, update_request, &context.indexer_tx)
            .await;

    // Assert: The operation should fail due to a database constraint.
    assert!(
        result.is_err(),
        "Update of required foreign key to NULL should fail"
    );
    let err = result.unwrap_err();
    // The database will likely return a NOT NULL violation, which our handler
    // wraps as an Internal error.
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(err.message().contains("Update failed"));
}

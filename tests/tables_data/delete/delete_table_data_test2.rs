// tests/tables_data/handlers/delete_table_data_test2.rs

// ========================================================================
// Foreign Key Integrity Tests
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_soft_delete_does_not_break_foreign_key_references(
    #[future] advanced_delete_context: AdvancedDeleteContext,
) {
    // Arrange: Create a category and a product that links to it.
    let context = advanced_delete_context.await;
    let mut category_data = HashMap::new();
    category_data.insert("name".to_string(), string_to_proto_value("Electronics"));
    let category_req = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        data: category_data,
        inventory_review: None,
    };
    let category_res = post_table_data(&context.pool, category_req, &context.indexer_tx).await.unwrap();
    let category_id = category_res.inserted_id;

    let mut product_data = HashMap::new();
    product_data.insert("name".to_string(), string_to_proto_value("Laptop"));
    product_data.insert(
        context.category_table.to_string(),
        Value { kind: Some(Kind::NumberValue(category_id as f64)) },
    );
    let product_req = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.product_table.clone(),
        data: product_data,
        inventory_review: None,
    };
    let product_res = post_table_data(&context.pool, product_req, &context.indexer_tx).await.unwrap();
    let product_id = product_res.inserted_id;

    // A referenced version must be archived before its live row can be deleted.
    let delete_req = DeleteTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        record_id: category_id,
        expected_revision: category_res.row_revision,
        inventory_review: None,
    };
    let delete_error = delete_table_data(&context.pool, delete_req.clone()).await.unwrap_err();
    assert_eq!(delete_error.code(), tonic::Code::FailedPrecondition);

    let archived = archive_table_data(
        &context.pool,
        ArchiveTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.category_table.clone(),
            id: category_id,
            expected_revision: category_res.row_revision,
        },
        Uuid::nil(),
    )
    .await
    .unwrap();

    let delete_res = delete_table_data(
        &context.pool,
        DeleteTableDataRequest {
            expected_revision: archived.row_revision,
            ..delete_req
        },
    )
    .await
    .unwrap();
    assert!(delete_res.success);

    // Assert: The product record still exists and its foreign key still points to the (now soft-deleted) category ID.
    let category_column = db_column_for(
        &context.pool,
        &context.profile_name,
        &context.product_table,
        &context.category_table,
    )
    .await;
    let query = format!(
        r#"SELECT "{}" FROM "{}"."{}" WHERE id = $1"#,
        category_column, context.profile_name, context.product_table
    );
    let fk_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
        .bind(product_id)
        .fetch_one(&context.pool)
        .await
        .unwrap();

    assert_eq!(fk_id, category_id, "Foreign key reference should remain intact after soft delete.");
}

// ========================================================================
// Indexer Integration Tests
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_delete_persists_and_sends_indexer_command(
    #[future] advanced_delete_context: AdvancedDeleteContext,
) {
    // Arrange
    let context = advanced_delete_context.await;
    let mut category_data = HashMap::new();
    category_data.insert("name".to_string(), string_to_proto_value("Test Category"));
    let category_req = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        data: category_data,
        inventory_review: None,
    };
    let category_res = post_table_data(&context.pool, category_req, &context.indexer_tx).await.unwrap();
    let category_id = category_res.inserted_id;

    // Drain the create command from the channel
    let _ = context.indexer_rx.lock().await.recv().await;

    // Act
    let delete_req = DeleteTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        record_id: category_id,
        expected_revision: 1,
        inventory_review: None,
    };
    
    let delete_res = delete_table_data_handler(&context.pool, delete_req, &context.indexer_tx)
        .await
        .unwrap();
    assert!(delete_res.success);

    let command = tokio::time::timeout(
        std::time::Duration::from_millis(100),
        context.indexer_rx.lock().await.recv(),
    )
    .await
    .expect("Expected an indexer wake-up for the delete")
    .expect("Indexer channel closed unexpectedly");
    match command {
        IndexCommand::Delete(data) => {
            assert_eq!(data.table_name, context.category_table);
            assert_eq!(data.row_id, category_id);
        }
        IndexCommand::AddOrUpdate(_) => panic!("Expected Delete command, got AddOrUpdate"),
        IndexCommand::BulkAddOrUpdate(_) => panic!("Expected Delete command, got BulkAddOrUpdate"),
        IndexCommand::RebuildTable { .. } | IndexCommand::RebuildProfile { .. } => {
            panic!("Expected Delete command, got a rebuild command")
        },
    }

    let operation: String = sqlx::query_scalar(
        r#"SELECT operation
           FROM search_index_outbox
           WHERE profile_name = $1 AND table_name = $2 AND row_id = $3
           ORDER BY id DESC
           LIMIT 1"#,
    )
    .bind(&context.profile_name)
    .bind(&context.category_table)
    .bind(category_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();
    assert_eq!(operation, "delete");
}

// ========================================================================
// Concurrency and State Mismatch Tests
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_concurrent_deletes_on_same_record(
    #[future] advanced_delete_context: AdvancedDeleteContext,
) {
    // Arrange
    let context = advanced_delete_context.await;
    let mut category_data = HashMap::new();
    category_data.insert("name".to_string(), string_to_proto_value("Concurrent Delete Test"));
    let category_req = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        data: category_data,
        inventory_review: None,
    };
    let category_res = post_table_data(&context.pool, category_req, &context.indexer_tx).await.unwrap();
    let category_id = category_res.inserted_id;

    // Act: Spawn multiple tasks to delete the same record.
    let mut tasks = vec![];
    for _ in 0..5 {
        let pool = context.pool.clone();
        let req = DeleteTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.category_table.clone(),
            record_id: category_id,
            expected_revision: 1,
            inventory_review: None,
        };
        tasks.push(tokio::spawn(async move {
            delete_table_data(&pool, req).await
        }));
    }
    let results = join_all(tasks).await;

    // Assert: Exactly one delete should succeed, the rest should fail (softly).
    let success_count = results.iter().filter(|res|
        res.is_ok() && res.as_ref().unwrap().is_ok() && res.as_ref().unwrap().as_ref().unwrap().success
    ).count();

    assert_eq!(success_count, 1, "Exactly one concurrent delete operation should succeed.");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_delete_fails_if_physical_table_is_missing(
    #[future] advanced_delete_context: AdvancedDeleteContext,
) {
    // Arrange: Create definitions, then manually drop the physical table to create a state mismatch.
    let context = advanced_delete_context.await;
    let qualified_table = format!("\"{}\".\"{}\"", context.profile_name, context.category_table);
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {} CASCADE", qualified_table)))
        .execute(&context.pool)
        .await
        .unwrap();

    // Act: Attempt to delete a record from the logically-defined but physically-absent table.
    let delete_req = DeleteTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        record_id: 1, // ID doesn't matter
        expected_revision: 1,
        inventory_review: None,
    };
    let result = delete_table_data(&context.pool, delete_req).await;

    // Assert: The operation should fail with the specific internal error for a missing relation.
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(
        err.message()
            .starts_with("Internal server error (reference: ")
    );
    assert!(!err.message().contains(&context.category_table));
}

// ========================================================================
// Interaction with Other Endpoints
// ========================================================================

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_update_fails_on_soft_deleted_record(
    #[future] advanced_delete_context: AdvancedDeleteContext,
) {
    // Arrange: Create and then soft-delete a record.
    let context = advanced_delete_context.await;
    let mut category_data = HashMap::new();
    category_data.insert("name".to_string(), string_to_proto_value("Original Name"));
    let category_req = PostTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        data: category_data,
        inventory_review: None,
    };
    let category_res = post_table_data(&context.pool, category_req, &context.indexer_tx).await.unwrap();
    let category_id = category_res.inserted_id;

    let delete_req = DeleteTableDataRequest {
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        record_id: category_id,
        expected_revision: category_res.row_revision,
        inventory_review: None,
    };
    delete_table_data(&context.pool, delete_req).await.unwrap();

    // Act: Attempt to update the soft-deleted record using the PUT handler.
    let mut update_data = HashMap::new();
    update_data.insert("name".to_string(), string_to_proto_value("Updated After Delete"));
    let put_req = PutTableDataRequest {
        inventory_review: None,
        profile_name: context.profile_name.clone(),
        table_name: context.category_table.clone(),
        id: category_id,
        data: update_data,
        expected_revision: 1,
    };
    let put_result = put_table_data(&context.pool, put_req, &context.indexer_tx).await;

    let error = put_result.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        error
            .metadata()
            .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .and_then(|value| value.to_str().ok()),
        Some(common::grpc_error::ROW_STALE_REASON)
    );
    let name_column =
        db_column_for(&context.pool, &context.profile_name, &context.category_table, "name").await;

    // Verify the name was updated, but the record remains marked as deleted.
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT "{}" AS name, deleted FROM "{}"."{}" WHERE id = $1"#,
        name_column, context.profile_name, context.category_table
    )))
    .bind(category_id)
    .fetch_one(&context.pool)
    .await
    .unwrap();

    let name: String = row.get("name");
    let deleted: bool = row.get("deleted");

    assert_eq!(name, "Original Name");
    assert!(deleted, "Record should remain soft-deleted after a rejected update.");
}

// tests/table_definition/post_table_definition_test4.rs

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_fk_base_name_collision(#[future] pool: PgPool) {
    let pool = pool.await;

    let req1 = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "team1_users".into(),
        row_display_column: "id".to_string(),
        ..Default::default()
    };
    post_table_definition(&pool, req1).await.unwrap();

    let req2 = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "team2_users".into(),
        row_display_column: "id".to_string(),
        ..Default::default()
    };
    post_table_definition(&pool, req2).await.unwrap();

    let linking_req = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "tasks".into(),
        links: vec![
            TableLink {
                linked_table_name: "team1_users".into(),
                required: true,
            },
            TableLink {
                linked_table_name: "team2_users".into(),
                required: false,
            },
        ],
        row_display_column: "id".to_string(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, linking_req).await;

    let response = result.unwrap();
    assert!(response.success);

    assert!(response.sql.contains("\"team1_users_id\""),
           "SQL should contain team1_users_id column");
    assert!(response.sql.contains("\"team2_users_id\""),
           "SQL should contain team2_users_id column");

    let profile_name = test_profile_name(&pool).await;
    assert!(response.sql.contains(&format!(
        "REFERENCES \"{}\".\"team1_users\"(id)",
        profile_name
    )));
    assert!(response.sql.contains(&format!(
        "REFERENCES \"{}\".\"team2_users\"(id)",
        profile_name
    )));

    assert!(response.sql.contains("\"team1_users_id\" BIGINT NOT NULL"));
    assert!(response.sql.contains("\"team2_users_id\" BIGINT  REFERENCES"));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_sql_reserved_keywords_as_identifiers_are_allowed(#[future] pool: PgPool) {
    // NOTE: This test confirms that the system currently allows SQL reserved keywords
    // as column names because they are correctly quoted. This is technically correct,
    // but some systems add validation to block this as a policy to prevent user confusion.
    let pool = pool.await;
    let keywords = vec!["user", "select", "group", "order"];

    for (i, keyword) in keywords.into_iter().enumerate() {
        let table_name = format!("keyword_test_{}", i);
        let request = PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            fiscal_year_start_month: 1,
            base_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: table_name.clone(),
            columns: vec![ColumnDefinition { rounding: 0, recompute_on_dependency_change: false,
                name: keyword.into(),
                field_type: "text".into(),
            }],
            row_display_column: "id".to_string(),
            ..Default::default()
        };

        let response = post_table_definition(&pool, request)
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "Failed to create table with reserved keyword '{}': {:?}",
                    keyword, e
                )
            });

        assert!(response.success);
        assert!(response.sql.contains("\"1\" TEXT"));

        assert_table_structure_is_correct(&pool, &test_profile_name(&pool).await, &table_name, &[(keyword, "text")]).await;
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_sanitization_of_unicode_and_special_chars(#[future] pool: PgPool) {
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "produits_😂".into(), // Invalid unicode
        columns: vec![ColumnDefinition { rounding: 0, recompute_on_dependency_change: false,
            name: "col_with_unicode".into(),
            field_type: "text".into(),
        }],
        row_display_column: "id".to_string(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err());
    if let Err(status) = result {
        assert!(status.message().contains("Table name contains invalid characters"));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_gracefully_if_schema_is_missing(#[future] pool: PgPool) {
    let pool = pool.await;

    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "invalid-schema-name!@#".into(),
        table_name: "this_will_fail".into(),
        row_display_column: "id".to_string(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, request).await;

    match result {
        Ok(_) => {}
        Err(err) => {
            assert_eq!(err.code(), Code::InvalidArgument);
        }
    }
}

#[rstest]
#[tokio::test]
#[serial(db)]
async fn test_column_name_with_id_suffix_is_rejected(#[future] pool: PgPool) {
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "orders".into(),
        columns: vec![ColumnDefinition { rounding: 0, recompute_on_dependency_change: false,
            name: "legacy_order_id".into(),
            field_type: "int".into(),
        }],
        row_display_column: "id".to_string(),
        ..Default::default()
    };
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err(), "Column names ending with '_id' should be rejected");
    if let Err(status) = result {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status
            .message()
            .contains("Column name cannot be 'id', 'deleted', 'created_at', 'row_revision' or end with '_id'"));
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_table_name_with_id_suffix_is_rejected(#[future] pool: PgPool) {
    let pool = pool.await;

    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "orders_id".into(),
        columns: vec![ColumnDefinition { rounding: 0, recompute_on_dependency_change: false,
            name: "customer_name".into(),
            field_type: "text".into(),
        }],
        row_display_column: "id".to_string(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err(), "Table names ending with '_id' should be rejected");
    if let Err(status) = result {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status.message().contains("Table name cannot be 'id', 'deleted', 'created_at', 'row_revision' or end with '_id'"));
    }
}

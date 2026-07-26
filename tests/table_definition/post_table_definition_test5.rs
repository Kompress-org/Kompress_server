// tests/table_definition/post_table_definition_test5.rs

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_schema_name_validation_reserved_names(#[future] pool: PgPool) {
    let pool = pool.await;
    
    let reserved_names = vec![
        "pg_catalog",
        "information_schema", 
        "pg_toast",
        "public", // May be reserved depending on implementation
    ];
    
    for reserved_name in reserved_names {
        let request = PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            fiscal_year_start_month: 1,
            base_currency: String::new(),
            profile_name: reserved_name.into(),
            table_name: "test_table".into(),
            columns: vec![],
            indexes: vec![],
            links: vec![],
            row_display_column: "id".to_string(),
        };
        
        let result = post_table_definition(&pool, request).await;
        assert!(result.is_err(), "Reserved schema name '{}' should be rejected", reserved_name);
        if let Err(status) = result {
            assert_eq!(status.code(), Code::InvalidArgument);
        }
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_schema_name_validation_sql_injection(#[future] pool: PgPool) {
    let pool = pool.await;
    
    let malicious_names = vec![
        "test; DROP SCHEMA public",
        "test'; DROP TABLE users; --",
        "test\"; CREATE TABLE evil; --",
    ];
    
    for malicious_name in malicious_names {
        let request = PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            fiscal_year_start_month: 1,
            base_currency: String::new(),
            profile_name: malicious_name.into(),
            table_name: "test_table".into(),
            columns: vec![],
            indexes: vec![],
            links: vec![],
            row_display_column: "id".to_string(),
        };
        
        let result = post_table_definition(&pool, request).await;
        assert!(result.is_err(), "Malicious schema name '{}' should be rejected", malicious_name);
        if let Err(status) = result {
            assert_eq!(status.code(), Code::InvalidArgument);
            assert!(status.message().contains("contains invalid characters"));
        }
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_schema_name_length_limits(#[future] pool: PgPool) {
    let pool = pool.await;

    let long_name = "a".repeat(64);
    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: long_name,
        table_name: "test_table".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err(), "Schema names longer than 63 characters should be rejected");
    if let Err(status) = result {
        assert_eq!(status.code(), Code::InvalidArgument);
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_unicode_in_schema_names_rejected(#[future] pool: PgPool) {
    let pool = pool.await;
    
    let unicode_names = vec![
        "test_😀",
        "schéma", 
        "тест",
        "测试",
    ];
    
    for unicode_name in unicode_names {
        let request = PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            fiscal_year_start_month: 1,
            base_currency: String::new(),
            profile_name: unicode_name.into(),
            table_name: "test_table".into(),
            columns: vec![],
            indexes: vec![],
            links: vec![],
            row_display_column: "id".to_string(),
        };
        
        let result = post_table_definition(&pool, request).await;
        assert!(result.is_err(), "Unicode schema name '{}' should be rejected", unicode_name);
        if let Err(status) = result {
            assert_eq!(status.code(), Code::InvalidArgument);
            assert!(status.message().contains("contains invalid characters"));
        }
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fk_column_name_uniqueness_collision(#[future] pool: PgPool) {
    let pool = pool.await;

    let req1 = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "customers_146053".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    post_table_definition(&pool, req1).await.unwrap();

    let req2 = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "suppliers_146053".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    post_table_definition(&pool, req2).await.unwrap();

    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "orders_test".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![
            TableLink {
                linked_table_name: "customers_146053".into(),
                required: true,
            },
            TableLink {
                linked_table_name: "suppliers_146053".into(),
                required: true,
            },
        ],
        row_display_column: "id".to_string(),
    };

    let result = post_table_definition(&pool, request).await;

    assert!(result.is_ok());
    let response = result.unwrap();

    assert!(response.sql.contains("\"customers_146053_id\""));
    assert!(response.sql.contains("\"suppliers_146053_id\""));

    assert!(response.sql.contains("\"customers_146053_id\" BIGINT NOT NULL"));
    assert!(response.sql.contains("\"suppliers_146053_id\" BIGINT NOT NULL"));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_cross_schema_references_prevented(#[future] pool: PgPool) {
    let pool = pool.await;

    let req_a = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "scheam_a".into(),
        table_name: "users".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    post_table_definition(&pool, req_a).await.unwrap();

    let req_b = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "schema_b".into(),
        table_name: "orders".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![TableLink {
            linked_table_name: "users".into(),
            required: true,
        }],
        row_display_column: "id".to_string(),
    };
    
    let result = post_table_definition(&pool, req_b).await;
    assert!(result.is_err());
    assert!(result.unwrap_err().message().contains("not found"));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_concurrent_schema_creation(#[future] pool: PgPool) {
    let pool = pool.await;
    
    use futures::future::join_all;
    
    let futures = (0..10).map(|i| {
        let pool = pool.clone();
        async move {
            let request = PostTableDefinitionRequest {
                accounting_currency: "EUR".into(),
                fiscal_year_start_month: 1,
                base_currency: String::new(),
                profile_name: format!("concurrent_schema_{}", i),
                table_name: "test_table".into(),
                columns: vec![ColumnDefinition { rounding: 0, recompute_on_dependency_change: false,
                    name: "test_column".into(),
                    field_type: "text".into(),
                }],
                indexes: vec![],
                links: vec![],
                row_display_column: "id".to_string(),
            };
            post_table_definition(&pool, request).await
        }
    });
    
    let results = join_all(futures).await;
    let errors = results
        .iter()
        .filter_map(|result| result.as_ref().err())
        .collect::<Vec<_>>();
    assert!(errors.is_empty(), "concurrent schema creation errors: {errors:#?}");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_table_creation_with_many_foreign_keys(#[future] pool: PgPool) {
    let pool = pool.await;

    for i in 0..5 {
        let request = PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            fiscal_year_start_month: 1,
            base_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: format!("target_table_{}", i),
            columns: vec![],
            indexes: vec![],
            links: vec![],
            row_display_column: "id".to_string(),
        };
        post_table_definition(&pool, request).await.unwrap();
    }

    let links = (0..5).map(|i| TableLink {
        linked_table_name: format!("target_table_{}", i),
        required: false,
    }).collect();
    
    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "many_links_table".into(),
        columns: vec![],
        indexes: vec![],
        links,
        row_display_column: "id".to_string(),
    };
    
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_ok());
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_empty_schema_and_table_names_rejected(#[future] pool: PgPool) {
    let pool = pool.await;

    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "".into(),
        table_name: "valid_table".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);

    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_schema_name_case_sensitivity(#[future] pool: PgPool) {
    let pool = pool.await;

    let invalid_request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "TestSchema".into(),
        table_name: "test_table".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    let result = post_table_definition(&pool, invalid_request).await;
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("contains invalid characters"));

    let request1 = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "test_schema_a".into(),
        table_name: "test_table".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    post_table_definition(&pool, request1).await.unwrap();

    let request2 = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "test_schema_b".into(),
        table_name: "test_table".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    let result2 = post_table_definition(&pool, request2).await;
    assert!(result2.is_ok(), "Different schemas should allow same table names");

    let request3 = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "test_schema_a".into(),
        table_name: "test_table".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    let result3 = post_table_definition(&pool, request3).await;
    assert!(result3.is_err(), "Same schema + table should cause collision");
    let err3 = result3.unwrap_err();
    assert_eq!(err3.code(), Code::AlreadyExists);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_whitespace_in_identifiers_rejected(#[future] pool: PgPool) {
    let pool = pool.await;

    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "test schema".into(),
        table_name: "test_table".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);

    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "test table".into(),
        columns: vec![],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);

    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "test_table".into(),
        columns: vec![ColumnDefinition { rounding: 0, recompute_on_dependency_change: false,
            name: "test column".into(),
            field_type: "text".into(),
        }],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_leading_or_trailing_whitespace_is_rejected_without_creation(#[future] pool: PgPool) {
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        accounting_currency: "EUR".into(),
        fiscal_year_start_month: 1,
        base_currency: String::new(),
        profile_name: "default ".into(),
        table_name: " strict_table".into(),
        columns: vec![ColumnDefinition { rounding: 0, recompute_on_dependency_change: false,
            name: "name".into(),
            field_type: "text".into(),
        }],
        indexes: vec![],
        links: vec![],
        row_display_column: "id".to_string(),
    };

    let err = post_table_definition(&pool, request).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("leading or trailing whitespace"));

    assert_table_definition_does_not_exist(&pool, &test_profile_name(&pool).await, "strict_table").await;
    assert_table_does_not_exist(&pool, &test_profile_name(&pool).await, "strict_table").await;
}

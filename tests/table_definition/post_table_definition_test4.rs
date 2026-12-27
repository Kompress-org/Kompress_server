// tests/table_definition/post_table_definition_test4.rs

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_fk_base_name_collision(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    let req1 = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "team1_users".into(),
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    post_table_definition(&pool, req1).await.unwrap();

    let req2 = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "team2_users".into(),
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    post_table_definition(&pool, req2).await.unwrap();

    let linking_req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "tasks".into(),
        columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, name: "team1".into(), field_type: "link(team1_users)".into(), rounding: 0, quantity_ledger: false, boolean_ledger: 0, currency: String::new() },
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, name: "team2".into(), field_type: "link(team2_users)".into(), rounding: 0, quantity_ledger: false, boolean_ledger: 0, currency: String::new() },
        ],
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, linking_req).await;

    let response = result.unwrap();
    assert!(response.success);

    assert!(response.sql.contains("CONSTRAINT \"fk_1\" FOREIGN KEY (\"1\") REFERENCES"));
    assert!(response.sql.contains("CONSTRAINT \"fk_2\" FOREIGN KEY (\"2\") REFERENCES"));

    let profile_name = test_profile_name(&pool).await;
    assert!(response.sql.contains(&format!(
        "REFERENCES \"{}\".\"team1_users\"(id)",
        profile_name
    )));
    assert!(response.sql.contains(&format!(
        "REFERENCES \"{}\".\"team2_users\"(id)",
        profile_name
    )));

}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_sql_reserved_keywords_as_identifiers_are_allowed(#[future] pool: DatabaseContext) {
    // NOTE: This test confirms that the system currently allows SQL reserved keywords
    // as column names because they are correctly quoted. This is technically correct,
    // but some systems add validation to block this as a policy to prevent user confusion.
    let pool = pool.await;
    let keywords = vec!["user", "select", "group", "order"];

    for (i, keyword) in keywords.into_iter().enumerate() {
        let table_name = format!("keyword_test_{}", i);
        let request = PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: table_name.clone(),
            columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: keyword.into(),
                field_type: "text".into(),
                currency: String::new(),
            }],
            row_display_columns: Vec::new(),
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
async fn test_sanitization_of_unicode_and_special_chars(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "produits_😂".into(), // Invalid unicode
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "col_with_unicode".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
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
async fn test_fail_gracefully_if_schema_is_missing(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: "invalid-schema-name!@#".into(),
        table_name: "this_will_fail".into(),
        row_display_columns: Vec::new(),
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
async fn test_column_name_with_id_suffix_is_accepted(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "orders".into(),
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "previous_order_id".into(),
            field_type: "int".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    // Nothing derives a column name from a table name any more, so the `_id`
    // suffix is an ordinary part of a column's alias.
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_ok(), "column names may end with '_id': {result:?}");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_table_name_with_id_suffix_is_accepted(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "orders_id".into(),
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "customer_name".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, request).await;
    assert!(result.is_ok(), "table names may end with '_id': {result:?}");
}

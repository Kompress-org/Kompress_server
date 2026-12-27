// tests/table_definition/post_table_definition_test3.rs

/// Checks that a table definition does NOT exist for a given profile and table name.
async fn assert_table_definition_does_not_exist(pool: &DatabaseContext, profile_name: &str, table_name: &str) {
    let count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) FROM table_definitions td
         JOIN schemas p ON td.schema_id = p.id
         WHERE p.name = $1 AND td.table_name = $2",
        profile_name,
        table_name
    )
    .fetch_one(pool)
    .await
    .expect("Failed to query for table definition")
    .unwrap_or(0);

    assert_eq!(
        count, 0,
        "Table definition for '{}/{}' was found but should have been rolled back.",
        profile_name, table_name
    );
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_column_name_collision_with_fk(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    let unique_id = jiff::Timestamp::now().subsec_nanosecond();
    let customers_table = format!("customers_collision_{}", unique_id);
    let orders_table = format!("orders_collision_{}", unique_id);

    let customers_request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: customers_table.clone(),
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    let customers_result = post_table_definition(&pool, customers_request).await;
    assert!(customers_result.is_ok(), "Failed to create prerequisite customers table: {:?}", customers_result);

    let fk_column_name = customers_table.to_string();
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: orders_table,
        columns: vec![
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: customers_table.to_string(),
            field_type: format!("link({})", customers_table),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: fk_column_name.clone(),
            field_type: "int".into(),
            currency: String::new(),
        },
    ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    let result = post_table_definition(&pool, request).await;

    let err = result.unwrap_err();
    assert_eq!(
        err.code(),
        Code::InvalidArgument,
        "Expected InvalidArgument due to duplicate aliases, got: {:?}",
        err
    );

    assert!(
        err.message().contains(&format!("Duplicate column name '{}'", fk_column_name)),
        "Error message should mention the duplicate alias: {}",
        err.message()
    );
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_duplicate_column_names_in_request(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let table_name = "duplicate_cols";
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: table_name.into(),
        columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "product_name".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "product_name".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
        ],
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, request).await;

    let err = result.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("Duplicate column name 'product_name'"));

    assert_table_definition_does_not_exist(&pool, &test_profile_name(&pool).await, table_name).await;
    assert_table_does_not_exist(&pool, &test_profile_name(&pool).await, table_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_duplicate_indexes_in_request(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let table_name = "duplicate_indexes";
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: table_name.into(),
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "product_name".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        indexes: vec!["product_name".into(), "product_name".into()],
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, request).await;

    let err = result.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("Duplicate index 'product_name'"));

    assert_table_definition_does_not_exist(&pool, &test_profile_name(&pool).await, table_name).await;
    assert_table_does_not_exist(&pool, &test_profile_name(&pool).await, table_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_link_to_sanitized_table_name(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    let table_name = "my_invoices";

    let create_req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: table_name.into(),
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "amount".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    let resp = post_table_definition(&pool, create_req).await.unwrap();
    assert!(resp.sql.contains(&format!(
        "\"{}\".\"{}\"",
        test_profile_name(&pool).await,
        table_name
    )));

    let link_req_success = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "payments".into(),
        columns: vec![
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: table_name.to_string(),
            field_type: format!("link({})", table_name),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "amount".into(),
            field_type: "text".into(),
            currency: String::new(),
        },
    ],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    let success_resp = post_table_definition(&pool, link_req_success).await.unwrap();
    assert!(success_resp.success);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_true_self_referential_link(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "employees".into(),
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: "manager".into(),
            field_type: "link(employees)".into(),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, request).await;

    let err = result.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("cannot point at the table being created"));
}

#[rstest]
#[tokio::test]
#[serial(db)]
async fn test_behavior_on_empty_profile_name(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: "".into(),
        table_name: "table_in_empty_profile".into(),
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    let result = post_table_definition(&pool, request).await;
    let err = result.unwrap_err();
    assert_eq!(
        err.code(),
        Code::InvalidArgument,
        "Expected InvalidArgument error from input validation"
    );
    assert!(
        err.message().contains("Profile name cannot be empty"),
        "Unexpected error message: {}",
        err.message()
    );
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_race_condition_on_table_creation(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    let unique_id = jiff::Timestamp::now().as_nanosecond();

    let request1 = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: format!("concurrent_profile_{}", unique_id),
        table_name: "racy_table".into(),
        columns: vec![
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "test_col".into(),
            field_type: "text".into(),
            currency: String::new(),
        },
    ],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    let request2 = request1.clone();

    let pool1 = pool.clone();
    let pool2 = pool.clone();

    let (res1, res2) = tokio::join!(
        post_table_definition(&pool1, request1),
        post_table_definition(&pool2, request2)
    );

    let results = vec![res1, res2];
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    let failure_count = results.iter().filter(|r| r.is_err()).count();

    assert_eq!(
        success_count, 1,
        "Exactly one request should succeed"
    );
    assert_eq!(failure_count, 1, "Exactly one request should fail");

    let err = results
        .into_iter()
        .find(|r| r.is_err())
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
    assert_eq!(err.message(), "Table already exists in this profile");
}

// ============================================================================
// Additional edge‐case tests for PostTableDefinition
// ============================================================================

// 1) Field‐type mapping for every predefined key, in various casing.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_field_type_mapping_various_casing(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let cases = vec![
        ("text", "text", "text"),
        ("TEXT", "text", "text"),
        ("TeXt", "text", "text"),
        ("boolean", "boolean", "boolean"),
        ("Boolean", "boolean", "boolean"),
        ("instant", "timestamp(0) with time zone", "timestamp with time zone"),
        ("int", "integer", "integer"),
        ("bigint", "bigint", "bigint"),
        ("date", "date", "date"),
    ];
    for (i, &(input, expected_sql, expected_db)) in cases.iter().enumerate() {
        let tbl = format!("ftm_{}", i);
        let req = PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: tbl.clone(),
            columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "col".into(),
                field_type: input.into(),
                currency: String::new(),
            }],
            row_display_columns: Vec::new(),
            ..Default::default()
        };
        post_table_definition(&pool, req).await.unwrap();
        let physical_type = sqlx::query_scalar::<_, String>(
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = $1::text::regclass AND attname = '1'",
        )
        .bind(format!("\"{}\".\"{}\"", test_profile_name(&pool).await, tbl))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(physical_type, expected_sql, "field type {input:?}");
        assert_table_structure_is_correct(
            &pool,
            &test_profile_name(&pool).await, // FIXED: Added schema parameter
            &tbl,
            &[
                ("id", "bigint"),
                ("deleted", "boolean"),
                ("col", expected_db),
                ("created_at", "timestamp with time zone"),
            ],
        )
        .await;
    }
}

// 3) Index aliases must reference an existing column.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_missing_index_columns(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let test_cases = vec![
        ("1col", "Index column '1col' not found"),
        ("_col", "Index column '_col' not found"),
        ("col-name", "Index column 'col-name' not found"),
    ];

    for (idx, expected_error) in test_cases {
        let req = PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: "idx_bad".into(),
            columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "good".into(),
                field_type: "text".into(),
                currency: String::new(),
            }],
            indexes: vec![idx.into()],
            row_display_columns: Vec::new(),
            ..Default::default()
        };
        let result = post_table_definition(&pool, req).await;
        assert!(result.is_err());
        if let Err(status) = result {
            // FIXED: Check for the specific error message for each case
            assert!(
                status.message().contains(expected_error),
                "For index '{}', expected '{}' but got '{}'",
                idx,
                expected_error,
                status.message()
            );
        }
    }
}

// 4) Table names may start with a digit, but separators cannot form the boundary.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_more_invalid_table_names(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let valid = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "2026-Sales_Q4".into(),
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    post_table_definition(&pool, valid).await.unwrap();

    for name in ["_tbl", "tbl_", "-tbl", "tbl-"] {
        let req = PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: name.into(),
            row_display_columns: Vec::new(),
            ..Default::default()
        };
        let result = post_table_definition(&pool, req).await;
        assert!(result.is_err());
        if let Err(status) = result {
            assert!(status.message().contains("must start and end with a letter or number"));
        }
    }
}

// 5) Name‐sanitization: mixed‐case table names and strip invalid characters.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_name_sanitization(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "My-Table!123".into(), // Invalid characters
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "user_name".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    // FIXED: Now expect error instead of success
    let result = post_table_definition(&pool, req).await;
    assert!(result.is_err());
    if let Err(status) = result {
        assert!(
            status
                .message()
                .contains("Table name contains invalid characters")
        );
    }
}

// 6) Creating a table with no custom columns, indexes, or links → only system columns.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_minimal_table(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_name = unique_profile_name();
    let req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone().into(),
        table_name: "minimal".into(),
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    post_table_definition(&pool, req).await.unwrap();
    let selected_modules = sqlx::query_scalar::<_, String>(
        r#"SELECT module_id
           FROM profile_modules
           WHERE scope_name IN ($1, 'global')"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("minimal table module selection must be readable");
    assert!(selected_modules.is_empty(), "ordinary tables must work without modules");
    assert!(index_names(&pool, &profile_name, "minimal").await.contains(&"minimal_pkey".into()));
    assert_table_structure_is_correct(
        &pool,
        &profile_name,
        "minimal",
        &[
            ("id", "bigint"),
            ("deleted", "boolean"),
            ("created_at", "timestamp with time zone"),
        ],
    )
    .await;
}

// 7) Multiple links are separate, nullable physical columns.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_nullable_and_multiple_links(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    // FIXED: Use different prefixes to avoid FK column collisions
    let unique_suffix = jiff::Timestamp::now().as_millisecond()
        % 1000000;
    let customers_table = format!("customers_{}", unique_suffix);
    let suppliers_table = format!("suppliers_{}", unique_suffix); // Different prefix
    let orders_table = format!("orders_{}", unique_suffix);

    // Create customers table
    let customers_req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: customers_table.clone(),
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    post_table_definition(&pool, customers_req)
        .await
        .expect("Failed to create customers table");

    // Create suppliers table
    let suppliers_req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: suppliers_table.clone(),
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    post_table_definition(&pool, suppliers_req)
        .await
        .expect("Failed to create suppliers table");

    // Create orders table that links to both
    let orders_req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: orders_table.clone(),
        columns: vec![
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: customers_table.to_string(),
            field_type: format!("link({})", customers_table),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: suppliers_table.to_string(),
            field_type: format!("link({})", suppliers_table),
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

    post_table_definition(&pool, orders_req)
        .await
        .expect("Failed to create orders table");

    let profile_name = test_profile_name(&pool).await;
    let keys = foreign_keys(&pool, &profile_name, &orders_table).await;
    assert!(keys.contains(&foreign_key("1", &profile_name, &customers_table)), "{keys:?}");
    assert!(keys.contains(&foreign_key("2", &profile_name, &suppliers_table)), "{keys:?}");

    // Check database-level nullability for optional FK
    let is_nullable: String = sqlx::query_scalar::<_, Option<String>>(
        "SELECT is_nullable \
         FROM information_schema.columns \
         WHERE table_schema = $1 \
           AND table_name = $2 \
           AND column_name = $3",
    )
    .bind(test_profile_name(&pool).await)
    .bind(orders_table)
    .bind("2")
    .fetch_one(&pool)
    .await
    .unwrap()
    .unwrap();
    assert_eq!(is_nullable, "YES");
}

// 8) Multiple distinctly named links to one table are supported.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_multiple_links_to_the_same_table(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let unique_id = jiff::Timestamp::now().as_nanosecond();
    let customers_table = format!("customers_{}", unique_id);

    // Create the prerequisite table
    let prereq_req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: customers_table.clone(),
        columns: vec![],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, prereq_req)
        .await
        .expect("Failed to create prerequisite table");

    // Now, test the duplicate link scenario
    let req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: format!("dup_links_{}", unique_id),
        columns: vec![
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: "buyer".to_string(),
            field_type: format!("link({})", customers_table),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: "seller".to_string(),
            field_type: format!("link({})", customers_table),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
    ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, req).await.unwrap();
    let profile_name = test_profile_name(&pool).await;
    let keys = foreign_keys(&pool, &profile_name, &format!("dup_links_{unique_id}")).await;
    assert!(keys.contains(&foreign_key("1", &profile_name, &customers_table)), "{keys:?}");
    assert!(keys.contains(&foreign_key("2", &profile_name, &customers_table)), "{keys:?}");
}

// 9) Self‐referential FK: link child back to same‐profile parent.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_self_referential_link(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: "selfref".into(),
            row_display_columns: Vec::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: "selfref_child".into(),
            columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
                name: "parent".into(),
                field_type: "link(selfref)".into(),
                rounding: 0,
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
            }],
            row_display_columns: Vec::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let profile_name = test_profile_name(&pool).await;
    let keys = foreign_keys(&pool, &profile_name, "selfref_child").await;
    assert!(keys.contains(&foreign_key("1", &profile_name, "selfref")), "{keys:?}");
}

// 11) Cross‐profile uniqueness & link isolation.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_cross_profile_uniqueness_and_link_isolation(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_a = unique_profile_name();
    let profile_b = unique_profile_name();
    // Profile a: foo (CHANGED: lowercase)
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_a.clone(),
            table_name: "foo".into(),
            columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "col".into(),
                field_type: "text".into(),
                currency: String::new(),
            }],
            row_display_columns: Vec::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Profile b: foo, bar (CHANGED: lowercase)
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_b.clone(),
            table_name: "foo".into(),
            columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "col".into(),
                field_type: "text".into(),
                currency: String::new(),
            }],
            row_display_columns: Vec::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_b,
            table_name: "bar".into(),
            columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "col".into(),
                field_type: "text".into(),
                currency: String::new(),
            }],
            row_display_columns: Vec::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // a linking to b.bar → NotFound (CHANGED: profile name)
    let err = post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_a,
            table_name: "linker".into(),
            columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
                name: "bar".into(),
                field_type: "link(bar)".into(),
                rounding: 0,
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
            },
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "col".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
        ],
            row_display_columns: Vec::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

// 12) SQL‐injection attempts are sanitized.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_sql_injection_sanitization(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "users; DROP TABLE users;".into(), // SQL injection attempt
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "col_drop".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    // FIXED: Now expect error instead of success
    let result = post_table_definition(&pool, req).await;
    assert!(result.is_err());
    if let Err(status) = result {
        assert!(
            status
                .message()
                .contains("Table name contains invalid characters")
        );
    }
}

// 13) Reserved‐column shadowing: id, deleted, created_at cannot be user‐defined.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_reserved_column_shadowing(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    for col in &["id", "deleted", "created_at"] {
        let req = PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: format!("tbl_{}", col),
            columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: (*col).into(),
                field_type: "text".into(),
                currency: String::new(),
            }],
            row_display_columns: Vec::new(),
            ..Default::default()
        };
        let err = post_table_definition(&pool, req).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{:?}", col); // FIXED: Changed from Internal to InvalidArgument
    }
}

// 14) Identifier‐length overflow (>63 chars) yields Internal.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_long_identifier_length(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let long = "a".repeat(64);
    let req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: long.clone(),
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: long.clone(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    let err = post_table_definition(&pool, req).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

// 14b) A table name is the prefix of every index name built on the table, so
// it is rejected well before the identifier limit. Accepting one that fits
// Postgres but leaves no room for `idx_<table>_<column>` would push the
// failure down into `CREATE INDEX`, where two columns whose index names differ
// only past 63 bytes collide and the second one errors.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_table_name_leaves_room_for_its_index_names(#[future] pool: DatabaseContext) {
    use server::catalog::shared::object_naming::{MAX_IDENTIFIER_LENGTH, MAX_TABLE_NAME_LENGTH};

    let pool = pool.await;
    let profile_name = test_profile_name(&pool).await;
    let column = |name: &str| ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
        quantity_ledger: false,
        boolean_ledger: 0,
        rounding: 0,
        name: name.into(),
        field_type: "text".into(),
        currency: String::new(),
    };
    let definition = |table_name: String| PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name,
        columns: vec![column("first"), column("second")],
        unique_groups: Vec::new(),
        indexes: vec!["first".into(), "second".into()],
        row_display_columns: Vec::new(),
    };

    assert!(MAX_TABLE_NAME_LENGTH < MAX_IDENTIFIER_LENGTH);

    let too_long = "t".repeat(MAX_TABLE_NAME_LENGTH + 1);
    let err = post_table_definition(&pool, definition(too_long))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // The longest name the budget allows must still create both indexes.
    let longest_allowed = "u".repeat(MAX_TABLE_NAME_LENGTH);
    post_table_definition(&pool, definition(longest_allowed.clone()))
        .await
        .expect("a table at the budget must create its indexes without colliding");

    let index_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = $1 AND tablename = $2",
    )
    .bind(&profile_name)
    .bind(&longest_allowed)
    .fetch_one(&pool)
    .await
    .unwrap();
    // Two requested indexes, plus the primary key and row-navigation index.
    assert_eq!(index_count, 4);
}

// 16) Repeated profile insertion only creates one profile row.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_repeated_profile_insertion(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let prof = unique_profile_name();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: prof.clone().into(),
            table_name: "t1".into(),
            row_display_columns: Vec::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: prof.clone().into(),
            table_name: "t2".into(),
            row_display_columns: Vec::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let cnt: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*) FROM schemas WHERE name = $1", // FIXED: Changed from profiles to schemas
        prof
    )
    .fetch_one(&pool)
    .await
    .unwrap()
    .unwrap();
    assert_eq!(cnt, 1);
}

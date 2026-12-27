// tests/tables_data/handlers/get_table_data_count_test3.rs

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_table_with_foreign_keys(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_name = format!("fk_test_{}", jiff::Timestamp::now().as_nanosecond());
    let parent_table = "parent_table";
    let child_table = "child_table";

    // Create parent table first
    let parent_request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: parent_table.to_string(),
        columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(&pool, parent_request).await.unwrap();

    // Create child table with link to parent
    let child_request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: child_table.to_string(),
        columns: vec![
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: parent_table.to_string(),
            field_type: format!("link({})", parent_table),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "description".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            },
    ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(&pool, child_request).await.unwrap();
    let parent_name_column = resolve_db_column_name(&pool, &profile_name, parent_table, "name").await;
    let child_description_column =
        resolve_db_column_name(&pool, &profile_name, child_table, "description").await;
    let parent_link_column =
        resolve_db_column_name(&pool, &profile_name, child_table, parent_table).await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    let parent_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Parent 1') RETURNING id"#,
        profile_name, parent_table, parent_name_column
    )))
    .fetch_one(&mut *tx)
    .await
    .unwrap();

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", "{}") VALUES ({}, 'Child 1')"#,
        profile_name, child_table, parent_link_column, child_description_column, parent_id
    )))
    .execute(&mut *tx)
    .await
    .unwrap();

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", "{}") VALUES ({}, 'Child 2')"#,
        profile_name, child_table, parent_link_column, child_description_column, parent_id
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Test parent table count
    let parent_request = GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: parent_table.to_string(),
    };
    let parent_response = get_table_data_count(&pool, parent_request).await.unwrap();
    assert_eq!(parent_response.count, 1);

    // Test child table count
    let child_request = GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: child_table.to_string(),
    };
    let child_response = get_table_data_count(&pool, child_request).await.unwrap();
    assert_eq!(child_response.count, 2);

    // Cleanup
    let schema_id = sqlx::query_scalar!(
        "SELECT id FROM schemas WHERE name = $1",
        profile_name
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_multiple_foreign_keys(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_name = format!("multi_fk_test_{}", jiff::Timestamp::now().as_nanosecond());

    // Create three parent tables
    for table_name in ["users", "categories", "tags"] {
        let request = PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            columns: vec![
                ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                }
            ],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: Vec::new(),
        };
        post_table_definition(&pool, request).await.unwrap();
    }

    // Create child table with links to all three parents
    let child_request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: "posts".to_string(),
        columns: vec![
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: "users".into(),
            field_type: "link(users)".into(),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: "categories".into(),
            field_type: "link(categories)".into(),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: "tags".into(),
            field_type: "link(tags)".into(),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "title".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            },
    ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(&pool, child_request).await.unwrap();
    let name_column = resolve_db_column_name(&pool, &profile_name, "users", "name").await;
    let category_name_column =
        resolve_db_column_name(&pool, &profile_name, "categories", "name").await;
    let tag_name_column = resolve_db_column_name(&pool, &profile_name, "tags", "name").await;
    let post_title_column = resolve_db_column_name(&pool, &profile_name, "posts", "title").await;
    let users_link_column = resolve_db_column_name(&pool, &profile_name, "posts", "users").await;
    let categories_link_column =
        resolve_db_column_name(&pool, &profile_name, "posts", "categories").await;
    let tags_link_column = resolve_db_column_name(&pool, &profile_name, "posts", "tags").await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();

    let user_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('User1') RETURNING id"#,
        profile_name, "users", name_column
    ))).fetch_one(&mut *tx).await.unwrap();

    let category_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Tech') RETURNING id"#,
        profile_name, "categories", category_name_column
    ))).fetch_one(&mut *tx).await.unwrap();

    let tag_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Important') RETURNING id"#,
        profile_name, "tags", tag_name_column
    ))).fetch_one(&mut *tx).await.unwrap();

    // Insert posts with foreign keys
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", "{}", "{}", "{}") VALUES ('Post 1', {}, {}, {})"#,
        profile_name, "posts", post_title_column, users_link_column, categories_link_column,
        tags_link_column, user_id, category_id, tag_id
    ))).execute(&mut *tx).await.unwrap();

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", "{}", "{}") VALUES ('Post 2', {}, {})"#,
        profile_name, "posts", post_title_column, users_link_column, categories_link_column,
        user_id, category_id
    ))).execute(&mut *tx).await.unwrap();

    tx.commit().await.unwrap();

    // Test counts
    let posts_count = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: "posts".to_string(),
    }).await.unwrap();
    assert_eq!(posts_count.count, 2);

    // Cleanup
    let schema_id = sqlx::query_scalar!(
        "SELECT id FROM schemas WHERE name = $1",
        profile_name
    ).fetch_one(&pool).await.unwrap();

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_table_with_nullable_foreign_key(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_name = format!("req_opt_fk_test_{}", jiff::Timestamp::now().as_nanosecond());

    // Create parent table
    let parent_request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: "companies".to_string(),
        columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, parent_request).await.unwrap();

    // Create a child table with a link column.
    let child_request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: "employees".to_string(),
        columns: vec![
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
            name: "companies".into(),
            field_type: "link(companies)".into(),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        },
        ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            },
    ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, child_request).await.unwrap();
    let company_name_column =
        resolve_db_column_name(&pool, &profile_name, "companies", "name").await;
    let employee_name_column =
        resolve_db_column_name(&pool, &profile_name, "employees", "name").await;
    let company_link_column =
        resolve_db_column_name(&pool, &profile_name, "employees", "companies").await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();

    let company_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('TechCorp') RETURNING id"#,
        profile_name, "companies", company_name_column
    ))).fetch_one(&mut *tx).await.unwrap();

    // Insert employees through the link's physical column.
    for i in 1..=5 {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO "{}"."{}" ("{}", "{}") VALUES ('Employee {}', {})"#,
            profile_name, "employees", employee_name_column, company_link_column, i, company_id
        ))).execute(&mut *tx).await.unwrap();
    }

    tx.commit().await.unwrap();

    // Test counts
    let companies_count = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: "companies".to_string(),
    }).await.unwrap();
    assert_eq!(companies_count.count, 1);

    let employees_count = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: "employees".to_string(),
    }).await.unwrap();
    assert_eq!(employees_count.count, 5);

    // Cleanup
    let schema_id = sqlx::query_scalar!(
        "SELECT id FROM schemas WHERE name = $1",
        profile_name
    ).fetch_one(&pool).await.unwrap();

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_performance_stress_large_dataset(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_name = format!("stress_test_{}", jiff::Timestamp::now().as_nanosecond());
    let table_name = "stress_table";

    // Create table
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: table_name.to_string(),
        columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "data".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            },
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "number".to_string(),
                field_type: "int".to_string(),
                currency: String::new(),
            }
        ],
        unique_groups: Vec::new(),
        indexes: vec!["number".to_string()], // Add index for better performance
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, request).await.unwrap();
    let physical_columns =
        resolve_db_column_names(&pool, &profile_name, table_name, &["data", "number"]).await;

    // Insert 10,000 records in batches
    let mut tx = pool.begin().await.unwrap();
    for batch in 0..100 {
        let mut values = Vec::new();
        for i in 1..=100 {
            let record_num = batch * 100 + i;
            values.push(format!("('Data {}', {})", record_num, record_num));
        }

        let sql = format!(
            r#"INSERT INTO "{}"."{}" ("{}", "{}") VALUES {}"#,
            profile_name, table_name, physical_columns[0], physical_columns[1], values.join(", ")
        );
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str())).execute(&mut *tx).await.unwrap();
    }

    // Mark some as deleted
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE "{}"."{}" SET deleted = true WHERE "{}" <= 1000"#,
        profile_name, table_name, physical_columns[1]
    ))).execute(&mut *tx).await.unwrap();

    tx.commit().await.unwrap();

    // Test count performance
    let start = std::time::Instant::now();
    let response = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.to_string(),
    }).await.unwrap();
    let duration = start.elapsed();

    assert_eq!(response.count, 9000); // 10000 - 1000 deleted

    // Performance assertion - should complete within reasonable time
    assert!(duration.as_secs() < 5, "Count operation took too long: {:?}", duration);

    // Cleanup
    let schema_id = sqlx::query_scalar!(
        "SELECT id FROM schemas WHERE name = $1",
        profile_name
    ).fetch_one(&pool).await.unwrap();

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_maximum_identifier_lengths(#[future] pool: DatabaseContext) {
    let pool = pool.await;

    // A schema and an alias may spend the whole PostgreSQL identifier limit.
    // A table name may not: it is the prefix of every index name built on the
    // table, so it is budgeted down to leave room for them.
    let max_profile_name = "a".repeat(63);
    let max_table_name = "b".repeat(MAX_TABLE_NAME_LENGTH);

    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: max_profile_name.clone(),
        table_name: max_table_name.clone(),
        columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "c".repeat(63), // Max column name
                field_type: "text".to_string(),
                currency: String::new(),
            }
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    post_table_definition(&pool, request).await.unwrap();
    let max_column_name = "c".repeat(63);
    let db_column_name =
        resolve_db_column_name(&pool, &max_profile_name, &max_table_name, &max_column_name).await;

    // Insert test data
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('test')"#,
        max_profile_name, max_table_name, db_column_name
    ))).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();

    // Test count
    let response = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: max_profile_name.clone(),
        table_name: max_table_name.clone(),
    }).await.unwrap();
    assert_eq!(response.count, 1);

    // Cleanup
    let schema_id = sqlx::query_scalar!(
        "SELECT id FROM schemas WHERE name = $1",
        max_profile_name
    ).fetch_one(&pool).await.unwrap();

    cleanup_test_environment(&pool, schema_id, &max_profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_complex_schema_hierarchy(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_name = format!("hierarchy_test_{}", jiff::Timestamp::now().as_nanosecond());

    // Create A -> B -> C -> D hierarchy
    let tables = ["table_a", "table_b", "table_c", "table_d"];

    // Create first table (no dependencies)
    let request_a = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: tables[0].to_string(),
        columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "name".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, request_a).await.unwrap();

    // Create subsequent tables with dependencies
    for i in 1..tables.len() {
        let request = PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: tables[i].to_string(),
            columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false,
                name: tables[i-1].to_string(),
                field_type: format!("link({})", tables[i-1]),
                rounding: 0,
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
            },
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "data".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
        ],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: Vec::new(),
        };
        post_table_definition(&pool, request).await.unwrap();
    }

    // Insert hierarchical data
    let mut tx = pool.begin().await.unwrap();
    let a_name_column = resolve_db_column_name(&pool, &profile_name, tables[0], "name").await;
    let b_data_column = resolve_db_column_name(&pool, &profile_name, tables[1], "data").await;
    let c_data_column = resolve_db_column_name(&pool, &profile_name, tables[2], "data").await;
    let d_data_column = resolve_db_column_name(&pool, &profile_name, tables[3], "data").await;
    let b_parent_column = resolve_db_column_name(&pool, &profile_name, tables[1], tables[0]).await;
    let c_parent_column = resolve_db_column_name(&pool, &profile_name, tables[2], tables[1]).await;
    let d_parent_column = resolve_db_column_name(&pool, &profile_name, tables[3], tables[2]).await;

    let a_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Root') RETURNING id"#,
        profile_name, tables[0], a_name_column
    ))).fetch_one(&mut *tx).await.unwrap();

    let b_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", "{}") VALUES ('Level B', {}) RETURNING id"#,
        profile_name, tables[1], b_data_column, b_parent_column, a_id
    ))).fetch_one(&mut *tx).await.unwrap();

    let c_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", "{}") VALUES ('Level C', {}) RETURNING id"#,
        profile_name, tables[2], c_data_column, c_parent_column, b_id
    ))).fetch_one(&mut *tx).await.unwrap();

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO "{}"."{}" ("{}", "{}") VALUES ('Level D', {})"#,
        profile_name, tables[3], d_data_column, d_parent_column, c_id
    ))).execute(&mut *tx).await.unwrap();

    tx.commit().await.unwrap();

    // Test counts for each level
    for (i, table_name) in tables.iter().enumerate() {
        let response = get_table_data_count(&pool, GetTableDataCountRequest {
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
        }).await.unwrap();
        assert_eq!(response.count, 1, "Table {} should have count 1", table_name);
    }

    // Cleanup
    let schema_id = sqlx::query_scalar!(
        "SELECT id FROM schemas WHERE name = $1",
        profile_name
    ).fetch_one(&pool).await.unwrap();

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_concurrent_insert_and_count(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_name = format!("concurrent_insert_test_{}", jiff::Timestamp::now().as_nanosecond());
    let table_name = "concurrent_ops_table";

    // Create table
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: table_name.to_string(),
        columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "value".to_string(),
                field_type: "int".to_string(),
                currency: String::new(),
            }
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, request).await.unwrap();
    let value_column = resolve_db_column_name(&pool, &profile_name, table_name, "value").await;

    // Insert initial data
    let mut tx = pool.begin().await.unwrap();
    for i in 1..=100 {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO "{}"."{}" ("{}") VALUES ({})"#,
            profile_name, table_name, value_column, i
        ))).execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();

    // Run concurrent operations
    let mut count_handles = vec![];
    let mut insert_handles = vec![];

    // Spawn count operations
    for _ in 0..5 {
        let pool_clone = pool.clone();
        let profile_name_clone = profile_name.clone();
        let table_name_clone = table_name.to_string();

        let handle = tokio::spawn(async move {
            let mut counts = Vec::new();
            for _ in 0..10 {
                let response = get_table_data_count(&pool_clone, GetTableDataCountRequest {
                    profile_name: profile_name_clone.clone(),
                    table_name: table_name_clone.clone(),
                }).await.unwrap();
                counts.push(response.count);
                tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
            }
            counts
        });
        count_handles.push(handle);
    }

    // Spawn insert operations
    for i in 0..3 {
        let pool_clone = pool.clone();
        let profile_name_clone = profile_name.clone();
        let table_name_clone = table_name.to_string();
        let value_column = value_column.clone();

        let handle = tokio::spawn(async move {
            for j in 1..=20 {
                let value = (i * 100) + j + 1000; // Ensure unique values
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    r#"INSERT INTO "{}"."{}" ("{}") VALUES ({})"#,
                    profile_name_clone, table_name_clone, value_column, value
                ))).execute(&pool_clone).await.unwrap();
                tokio::time::sleep(tokio::time::Duration::from_millis(5)).await;
            }
        });
        insert_handles.push(handle);
    }

    // Wait for all operations to complete
    for handle in count_handles {
        handle.await.unwrap();
    }
    for handle in insert_handles {
        handle.await.unwrap();
    }

    // Final count should be 100 + (3 * 20) = 160
    let final_response = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.to_string(),
    }).await.unwrap();
    assert_eq!(final_response.count, 160);

    // Cleanup
    let schema_id = sqlx::query_scalar!(
        "SELECT id FROM schemas WHERE name = $1",
        profile_name
    ).fetch_one(&pool).await.unwrap();

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_edge_case_all_records_deleted(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_name = format!("all_deleted_test_{}", jiff::Timestamp::now().as_nanosecond());
    let table_name = "all_deleted_table";

    // Create table
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: profile_name.clone(),
        table_name: table_name.to_string(),
        columns: vec![
            ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "data".to_string(),
                field_type: "text".to_string(),
                currency: String::new(),
            }
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };
    post_table_definition(&pool, request).await.unwrap();
    let data_column = resolve_db_column_name(&pool, &profile_name, table_name, "data").await;

    // Insert and then delete all records
    let mut tx = pool.begin().await.unwrap();
    for i in 1..=50 {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Record {}')"#,
            profile_name, table_name, data_column, i
        ))).execute(&mut *tx).await.unwrap();
    }

    // Mark all as deleted
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE "{}"."{}" SET deleted = true"#,
        profile_name, table_name
    ))).execute(&mut *tx).await.unwrap();

    tx.commit().await.unwrap();

    // Count should be 0
    let response = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: profile_name.clone(),
        table_name: table_name.to_string(),
    }).await.unwrap();
    assert_eq!(response.count, 0);

    // Cleanup
    let schema_id = sqlx::query_scalar!(
        "SELECT id FROM schemas WHERE name = $1",
        profile_name
    ).fetch_one(&pool).await.unwrap();

    cleanup_test_environment(&pool, schema_id, &profile_name).await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_cross_schema_isolation(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile1 = format!("schema1_{}", jiff::Timestamp::now().as_nanosecond());
    let profile2 = format!("schema2_{}", jiff::Timestamp::now().as_nanosecond());
    let table_name = "isolation_test_table";

    // Create identical tables in two different schemas
    for profile_name in [&profile1, &profile2] {
        let request = PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.clone(),
            table_name: table_name.to_string(),
            columns: vec![
                ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, ledger_postings: Vec::new(), child_reference: None, accounting: None, exchange_rate: None, linked_value: None, row_currency: None, required: false, unique: false, quantity_ledger: false, boolean_ledger: 0, rounding: 0, name: "data".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                }
            ],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: Vec::new(),
        };
        post_table_definition(&pool, request).await.unwrap();
    }

    // Insert different amounts of data in each schema
    let mut tx = pool.begin().await.unwrap();
    let profile1_data_column = resolve_db_column_name(&pool, &profile1, table_name, "data").await;
    let profile2_data_column = resolve_db_column_name(&pool, &profile2, table_name, "data").await;

    // Schema 1: 10 records
    for i in 1..=10 {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Schema1 Record {}')"#,
            profile1, table_name, profile1_data_column, i
        ))).execute(&mut *tx).await.unwrap();
    }

    // Schema 2: 25 records
    for i in 1..=25 {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO "{}"."{}" ("{}") VALUES ('Schema2 Record {}')"#,
            profile2, table_name, profile2_data_column, i
        ))).execute(&mut *tx).await.unwrap();
    }

    tx.commit().await.unwrap();

    // Test counts are isolated
    let count1 = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: profile1.clone(),
        table_name: table_name.to_string(),
    }).await.unwrap();
    assert_eq!(count1.count, 10);

    let count2 = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: profile2.clone(),
        table_name: table_name.to_string(),
    }).await.unwrap();
    assert_eq!(count2.count, 25);

    // Cleanup both schemas
    for profile_name in [&profile1, &profile2] {
        let schema_id = sqlx::query_scalar!(
            "SELECT id FROM schemas WHERE name = $1",
            profile_name
        ).fetch_one(&pool).await.unwrap();

        cleanup_test_environment(&pool, schema_id, profile_name).await;
    }
}

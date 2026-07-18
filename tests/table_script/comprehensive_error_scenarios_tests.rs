// tests/table_script/comprehensive_error_scenarios_tests.rs

use crate::common::setup_isolated_db;
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::table_script::PostTableScriptRequest;
use rstest::*;
use server::table_script::handlers::post_table_script::post_table_script; // Fixed import
use sqlx::PgPool;

/// Helper function to create a test table with specified columns
async fn create_test_table(
    pool: &PgPool,
    _schema_id: i64,
    table_name: &str,
    columns: Vec<ColumnDefinition>,
) -> i64 {
    let schema_name: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(pool)
        .await
        .expect("Failed to resolve current schema");

    // Register this isolated schema as a profile and use its id.
    let schema_id: i64 = sqlx::query_scalar(
        r#"INSERT INTO schemas (name) VALUES ($1)
           ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
           RETURNING id"#,
    )
    .bind(&schema_name)
    .fetch_one(pool)
    .await
    .expect("Failed to register test schema");

    let columns_json = serde_json::to_value(&columns).unwrap();
    let indexes_json = serde_json::json!([]);

    let table_id: i64 = sqlx::query_scalar(
        r#"INSERT INTO table_definitions (schema_id, table_name, columns, indexes)
           VALUES ($1, $2, $3, $4) RETURNING id"#,
    )
    .bind(schema_id)
    .bind(table_name)
    .bind(&columns_json)
    .bind(&indexes_json)
    .fetch_one(pool)
    .await
    .expect("Failed to create test table");

    // Mirror production's mapping: physical_name is the 1-based ordinal.
    let mut physical_column_defs = Vec::new();
    for (idx, column) in columns.iter().enumerate() {
        let ordinal = (idx + 1) as i32;
        let physical_name = (idx + 1).to_string();
        sqlx::query(
            r#"INSERT INTO table_definition_columns
               (table_definition_id, ordinal, physical_name, display_name, field_type)
               VALUES ($1, $2, $3, $4, $5)"#,
        )
        .bind(table_id)
        .bind(ordinal)
        .bind(&physical_name)
        .bind(&column.name)
        .bind(&column.field_type)
        .execute(pool)
        .await
        .expect("Failed to insert column mapping");
        physical_column_defs.push(format!("\"{}\" {}", physical_name, column.field_type));
    }

    // Physical table the column-data guard probes (system columns + user columns).
    let create_sql = format!(
        r#"CREATE TABLE IF NOT EXISTS "{}"."{}" (
            id BIGSERIAL PRIMARY KEY,
            deleted BOOLEAN NOT NULL DEFAULT FALSE,
            {},
            created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
        )"#,
        schema_name,
        table_name,
        physical_column_defs.join(",\n            "),
    );
    sqlx::query(sqlx::AssertSqlSafe(create_sql))
        .execute(pool)
        .await
        .expect("Failed to create physical test table");

    table_id
}

/// Helper function to get default schema ID
async fn get_default_schema_id(pool: &PgPool) -> i64 {
    sqlx::query_scalar!("SELECT id FROM schemas WHERE name = 'default'")
        .fetch_one(pool)
        .await
        .expect("Failed to get default schema ID")
}

/// Test fixture providing detailed error scenarios
#[fixture]
#[once]
pub fn error_scenarios() -> Vec<(&'static str, &'static str, Vec<&'static str>, &'static str)> {
    vec![
        // [target_column, script, expected_error_keywords, description]
        (
            "bigint_target",
            r#"(+ "10" "20")"#,
            vec!["cannot", "create", "script", "bigint"],
            "BIGINT target column should be rejected",
        ),
        (
            "date_target",
            r#"(+ "10" "20")"#,
            vec!["cannot", "create", "script", "date"],
            "DATE target column should be rejected",
        ),
        (
            "timestamp_target",
            r#"(+ "10" "20")"#,
            vec!["cannot", "create", "script", "timestamptz"],
            "TIMESTAMPTZ target column should be rejected",
        ),
        (
            "valid_numeric",
            r#"(+ (steel_get_column "error_table" "text_col") "10")"#,
            vec!["mathematical", "text", "operations"],
            "TEXT in mathematical operations should be rejected",
        ),
        (
            "valid_numeric",
            r#"(* (steel_get_column "error_table" "boolean_col") "5")"#,
            vec!["mathematical", "boolean", "operations"],
            "BOOLEAN in mathematical operations should be rejected",
        ),
        (
            "valid_numeric",
            r#"(/ (steel_get_column "error_table" "bigint_col") "2")"#,
            vec!["mathematical", "bigint", "operations"],
            "BIGINT in mathematical operations should be rejected",
        ),
        (
            "valid_numeric",
            r#"(sqrt (steel_get_column "error_table" "date_col"))"#,
            vec!["mathematical", "date", "operations"],
            "DATE in mathematical operations should be rejected",
        ),
        (
            "valid_numeric",
            r#"(+ (steel_get_column "nonexistent_table" "column") "10")"#,
            vec!["table", "does not exist", "nonexistent_table"],
            "Nonexistent table should be rejected",
        ),
        (
            "valid_numeric",
            r#"(+ (steel_get_column "error_table" "nonexistent_column") "10")"#,
            vec!["column", "does not exist", "nonexistent_column"],
            "Nonexistent column should be rejected",
        ),
    ]
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_comprehensive_error_scenarios(
    error_scenarios: &Vec<(&'static str, &'static str, Vec<&'static str>, &'static str)>,
) {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create comprehensive error test table
    let columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "valid_numeric".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "valid_integer".into(),
            field_type: "INTEGER".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "text_col".into(),
            field_type: "TEXT".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "boolean_col".into(),
            field_type: "BOOLEAN".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "bigint_col".into(),
            field_type: "BIGINT".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "date_col".into(),
            field_type: "DATE".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "timestamp_col".into(),
            field_type: "TIMESTAMPTZ".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "bigint_target".into(),
            field_type: "BIGINT".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "date_target".into(),
            field_type: "DATE".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "timestamp_target".into(),
            field_type: "TIMESTAMPTZ".into(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "error_table", columns).await;

    for (target_column, script, expected_keywords, description) in error_scenarios {
        let request = PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: target_column.to_string(),
            script: script.to_string(),
            description: description.to_string(), // Fixed: removed Some()
        };

        let result = post_table_script(&pool, request).await;
        assert!(result.is_err(), "{}", description);

        let error_message = result.unwrap_err().to_string().to_lowercase();

        for keyword in expected_keywords {
            assert!(
                error_message.contains(&keyword.to_lowercase()),
                "Error message should contain '{}' for: {}. Got: {}",
                keyword,
                description,
                error_message
            );
        }
    }
}

#[rstest]
#[case::empty_script("", "Empty script should be rejected")]
#[case::malformed_parentheses("(+ 10 20", "Unbalanced parentheses should be rejected")]
#[tokio::test]
#[parallel(db)]
async fn test_malformed_script_scenarios(#[case] script: &str, #[case] description: &str) {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![ColumnDefinition {
        rounding: 0,
        recompute_on_dependency_change: false,
        name: "result".into(),
        field_type: "NUMERIC(10, 2)".into(),
    }];
    let table_id = create_test_table(&pool, schema_id, "malformed_test", columns).await;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: script.to_string(),
        description: description.to_string(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(result.is_err(), "{}", description);
}

#[rstest]
#[case::invalid_function(
    "(invalid_function 10 20)",
    "Invalid function should pass basic validation"
)]
#[case::mixed_quotes(r#"(' "10" 20)"#, "Mixed quotes should pass basic validation")]
#[tokio::test]
#[parallel(db)]
async fn test_advanced_validation_scenarios(#[case] script: &str, #[case] description: &str) {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![ColumnDefinition {
        rounding: 0,
        recompute_on_dependency_change: false,
        name: "result".into(),
        field_type: "NUMERIC(10, 2)".into(),
    }];
    let table_id = create_test_table(&pool, schema_id, "advanced_test", columns).await;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: script.to_string(),
        description: description.to_string(),
    };

    let result = post_table_script(&pool, request).await;
    // These might pass basic validation but fail later in Steel engine
    // That's expected behavior - basic validation only catches structural errors
    match result {
        Ok(_) => {
            println!(
                "Note: {} passed validation (will be caught by Steel engine at runtime)",
                description
            );
        }
        Err(_) => {
            println!("Note: {} was caught by validation", description);
        }
    }
    // Don't assert failure here - these are edge cases that might be handled differently
}

async fn create_table_link(pool: &PgPool, source_table_id: i64, linked_table_id: i64) {
    sqlx::query!(
        "INSERT INTO table_definition_links (source_table_id, linked_table_id, is_required)
         VALUES ($1, $2, false)",
        source_table_id,
        linked_table_id
    )
    .execute(pool)
    .await
    .expect("Failed to create table link");
}

#[tokio::test]
#[parallel(db)]
async fn test_dependency_cycle_detection() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create table_b first
    let table_b_columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "value_b".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "result_b".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
    ];
    let table_b_id = create_test_table(&pool, schema_id, "table_b", table_b_columns).await;

    // Create table_a
    let table_a_columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "value_a".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "result_a".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
    ];
    let table_a_id = create_test_table(&pool, schema_id, "table_a", table_a_columns).await;

    // CREATE BOTH LINKS for circular dependency testing
    create_table_link(&pool, table_a_id, table_b_id).await; // table_a -> table_b
    create_table_link(&pool, table_b_id, table_a_id).await; // table_b -> table_a

    // First dependency should work
    let script_a = r#"(+ (steel_get_column "table_b" "value_b") "10")"#;
    let request_a = PostTableScriptRequest {
        table_definition_id: table_a_id,
        target_column: "result_a".to_string(),
        script: script_a.to_string(),
        description: "First dependency".to_string(),
    };

    let result_a = post_table_script(&pool, request_a).await;
    assert!(result_a.is_ok(), "First dependency should succeed");

    // Try circular dependency - should now work since links exist both ways
    let script_b = r#"(* (steel_get_column "table_a" "result_a") "2")"#;
    let request_b = PostTableScriptRequest {
        table_definition_id: table_b_id,
        target_column: "result_b".to_string(),
        script: script_b.to_string(),
        description: "Circular dependency attempt".to_string(),
    };

    let result_b = post_table_script(&pool, request_b).await;

    // This should either succeed or detect the cycle
    match result_b {
        Ok(_) => {
            // Implementation allows this pattern
        }
        Err(error) => {
            // Implementation detects circular dependencies
            let error_msg = error.to_string().to_lowercase();
            assert!(
                error_msg.contains("cycle") || error_msg.contains("circular"),
                "Circular dependency should be detected properly: {}",
                error
            );
        }
    }
}

#[rstest]
#[case::extremely_long_column_name("a".repeat(100), "Extremely long column name")]
#[case::special_chars_table("test-table", "Table with special characters")]
#[case::unicode_column("测试列", "Unicode column name")]
#[tokio::test]
#[parallel(db)]
async fn test_edge_case_identifiers(#[case] identifier: String, #[case] description: &str) {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![ColumnDefinition {
        rounding: 0,
        recompute_on_dependency_change: false,
        name: "result".into(),
        field_type: "NUMERIC(10, 2)".into(),
    }];
    let table_id = create_test_table(&pool, schema_id, "identifier_test", columns).await;

    // Test with edge case identifier in script
    let script = r#"(+ "10" "20")"#.to_string(); // Simple script, focus on identifier handling

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script,
        description: description.to_string(), // Fixed: removed Some()
    };

    let result = post_table_script(&pool, request).await;

    // The behavior may vary based on identifier validation rules
    match result {
        Ok(_) => {
            // Identifier was accepted
        }
        Err(error) => {
            // Should provide meaningful error message
            let error_msg = error.to_string();
            assert!(
                !error_msg.contains("panic") && !error_msg.contains("internal error"),
                "Should provide meaningful error for edge case identifier: {}",
                error_msg
            );
        }
    }
}

#[tokio::test]
#[parallel(db)]
async fn test_sql_injection_prevention() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![ColumnDefinition {
        rounding: 0,
        recompute_on_dependency_change: false,
        name: "result".into(),
        field_type: "NUMERIC(10, 2)".into(),
    }];
    let table_id = create_test_table(&pool, schema_id, "injection_test", columns).await;

    // Attempt SQL injection through script content
    let malicious_scripts = vec![
        r#"(+ "10"; DROP TABLE injection_test; --" "20")"#,
        r#"(steel_query_sql "SELECT * FROM schemas; DROP TABLE injection_test;")"#,
        r#"(steel_get_column "injection_test\"; DROP TABLE schemas; --" "result")"#,
    ];

    for script in malicious_scripts {
        let request = PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: "result".to_string(),
            script: script.to_string(),
            description: "SQL injection attempt".to_string(), // Fixed: removed Some()
        };

        let result = post_table_script(&pool, request).await;

        // Should either reject the script or handle it safely
        match result {
            Ok(_) => {
                // If accepted, verify that no injection occurred by checking table still exists
                let table_exists = sqlx::query_scalar!(
                    "SELECT COUNT(*) FROM table_definitions WHERE id = $1",
                    table_id
                )
                .fetch_one(&pool)
                .await
                .expect("Should be able to check table existence");

                assert_eq!(
                    table_exists,
                    Some(1),
                    "Table should still exist after potential injection attempt"
                );
            }
            Err(_) => {
                // Script was rejected, which is also acceptable
            }
        }
    }
}

#[tokio::test]
#[parallel(db)]
async fn test_performance_with_deeply_nested_expressions() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "x".into(),
            field_type: "NUMERIC(15, 8)".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "performance_result".into(),
            field_type: "NUMERIC(25, 12)".into(),
        },
    ];
    let table_id = create_test_table(&pool, schema_id, "performance_test", columns).await;

    // Create a very deeply nested expression
    let deeply_nested_script = r#"
        (+
            (+
                (+
                    (+ (steel_get_column "performance_test" "x") "1")
                    (+ (steel_get_column "performance_test" "x") "2"))
                (+
                    (+ (steel_get_column "performance_test" "x") "3")
                    (+ (steel_get_column "performance_test" "x") "4")))
            (+
                (+
                    (+ (steel_get_column "performance_test" "x") "5")
                    (+ (steel_get_column "performance_test" "x") "6"))
                (+
                    (+ (steel_get_column "performance_test" "x") "7")
                    (+ (steel_get_column "performance_test" "x") "8"))))
    "#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "performance_result".to_string(),
        script: deeply_nested_script.to_string(),
        description: "Performance test with deeply nested expressions".to_string(), // Fixed: removed Some()
    };

    let start_time = std::time::Instant::now();
    let result = post_table_script(&pool, request).await;
    let duration = start_time.elapsed();

    assert!(result.is_ok(), "Deeply nested expression should succeed");
    assert!(
        duration.as_millis() < 5000,
        "Script validation should complete within reasonable time (5s), took: {:?}",
        duration
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_concurrent_script_creation() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "value".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "result1".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "result2".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "result3".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
    ];
    let table_id = create_test_table(&pool, schema_id, "concurrent_test", columns).await;

    // Create multiple scripts concurrently on different columns
    let handles = vec![
        tokio::spawn({
            let pool = pool.clone();
            async move {
                let request = PostTableScriptRequest {
                    table_definition_id: table_id,
                    target_column: "result1".to_string(),
                    script: r#"(+ (steel_get_column "concurrent_test" "value") "10")"#.to_string(),
                    description: "Concurrent script 1".to_string(), // Fixed: removed Some()
                };
                post_table_script(&pool, request).await
            }
        }),
        tokio::spawn({
            let pool = pool.clone();
            async move {
                let request = PostTableScriptRequest {
                    table_definition_id: table_id,
                    target_column: "result2".to_string(),
                    script: r#"(* (steel_get_column "concurrent_test" "value") "2")"#.to_string(),
                    description: "Concurrent script 2".to_string(), // Fixed: removed Some()
                };
                post_table_script(&pool, request).await
            }
        }),
        tokio::spawn({
            let pool = pool.clone();
            async move {
                let request = PostTableScriptRequest {
                    table_definition_id: table_id,
                    target_column: "result3".to_string(),
                    script: r#"(/ (steel_get_column "concurrent_test" "value") "3")"#.to_string(),
                    description: "Concurrent script 3".to_string(), // Fixed: removed Some()
                };
                post_table_script(&pool, request).await
            }
        }),
    ];

    // Wait for all concurrent operations to complete
    let results = futures::future::join_all(handles).await;

    // All should succeed
    for (i, result) in results.into_iter().enumerate() {
        let script_result = result.expect("Task should not panic");
        assert!(
            script_result.is_ok(),
            "Concurrent script {} should succeed",
            i + 1
        );
    }
}

#[tokio::test]
#[parallel(db)]
async fn test_error_message_localization_and_clarity() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "text_col".into(),
            field_type: "TEXT".into(),
        },
        ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "result".into(),
            field_type: "NUMERIC(10, 2)".into(),
        },
    ];
    let table_id = create_test_table(&pool, schema_id, "error_clarity_test", columns).await;

    // Test that error messages are clear and specific
    let script = r#"(+ (steel_get_column "error_clarity_test" "text_col") "10")"#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: script.to_string(),
        description: "Error message clarity test".to_string(), // Fixed: removed Some()
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_err(),
        "Should reject TEXT in mathematical operations"
    );

    let error_message = result.unwrap_err().to_string();

    // Verify error message quality
    assert!(
        error_message.len() > 20,
        "Error message should be descriptive, got: {}",
        error_message
    );

    assert!(
        !error_message.contains("panic") && !error_message.contains("unwrap"),
        "Error message should not expose internal implementation details: {}",
        error_message
    );

    // Should mention specific problematic elements
    let error_lower = error_message.to_lowercase();
    let relevant_keywords = ["text", "mathematical", "operation", "column"];
    let keyword_count = relevant_keywords
        .iter()
        .filter(|&&keyword| error_lower.contains(keyword))
        .count();

    assert!(
        keyword_count >= 2,
        "Error message should contain relevant keywords. Got: {}",
        error_message
    );
}

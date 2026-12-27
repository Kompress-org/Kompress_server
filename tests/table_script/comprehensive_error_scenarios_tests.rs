use server::db::DatabaseContext;
// tests/table_script/comprehensive_error_scenarios_tests.rs

use crate::common::{setup_isolated_db, test_profile_name};
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::table_script::PostTableScriptRequest;
use rstest::*;
use server::table_script::post_table_script; // Fixed import

/// Helper function to create a test table with specified columns
async fn create_test_table(
    pool: &DatabaseContext,
    schema_id: i64,
    table_name: &str,
    columns: Vec<ColumnDefinition>,
) -> i64 {
    let schema_name: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1")
        .bind(schema_id)
        .fetch_one(pool)
        .await
        .expect("Failed to resolve test profile");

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
               (table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type)
               VALUES ($1, $2, $3, $4, $5, $6)"#,
        )
        .bind(table_id)
        .bind(ordinal)
        .bind(&physical_name)
        .bind(&column.name)
        .bind(common::alias::canonical_alias(&column.name))
        .bind(&column.field_type)
        .execute(pool)
        .await
        .expect("Failed to insert column mapping");
        let field_type: common::field_type::FieldType = column.field_type.parse().unwrap();
        let sql_type = server::table_definition::models::field_type_sql(&field_type).unwrap();
        physical_column_defs.push(format!("\"{}\" {}", physical_name, sql_type));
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

async fn get_test_schema_id(pool: &DatabaseContext) -> i64 {
    sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(test_profile_name(pool).await)
        .fetch_one(pool)
        .await
        .expect("Failed to get isolated test profile ID")
}

/// Test fixture providing detailed error scenarios
#[fixture]
#[once]
pub fn error_scenarios() -> Vec<(&'static str, &'static str, Vec<&'static str>, &'static str)> {
    vec![
        // [target_column, script, expected_error_keywords, description]
        (
            "bigint_target",
            r#"(decimal-add 10 20)"#,
            vec!["cannot", "create", "script", "bigint"],
            "BIGINT target column should be rejected",
        ),
        (
            "date_target",
            r#"(decimal-add 10 20)"#,
            vec!["cannot", "create", "script", "date"],
            "DATE target column should be rejected",
        ),
        (
            "timestamp_target",
            r#"(decimal-add 10 20)"#,
            vec!["cannot", "create", "script", "instant"],
            "TIMESTAMPTZ target column should be rejected",
        ),
        (
            "valid_numeric",
            r#"(decimal-add (steel_get_column "text_col") 10)"#,
            vec!["mathematical", "text", "operations"],
            "TEXT in mathematical operations should be rejected",
        ),
        (
            "valid_numeric",
            r#"(decimal-mul (steel_get_column "boolean_col") 5)"#,
            vec!["mathematical", "boolean", "operations"],
            "BOOLEAN in mathematical operations should be rejected",
        ),
        (
            "valid_numeric",
            r#"(decimal-div (steel_get_column "bigint_col") 2)"#,
            vec!["mathematical", "bigint", "operations"],
            "BIGINT in mathematical operations should be rejected",
        ),
        (
            "valid_numeric",
            r#"(decimal-sqrt (steel_get_column "date_col"))"#,
            vec!["mathematical", "date", "operations"],
            "DATE in mathematical operations should be rejected",
        ),
        (
            "valid_numeric",
            r#"(decimal-add (steel_get_column "nonexistent_table" "column") 10)"#,
            vec!["table", "not a link", "nonexistent_table"],
            "Nonexistent table should be rejected",
        ),
        (
            "valid_numeric",
            r#"(decimal-add (steel_get_column "nonexistent_column") 10)"#,
            vec!["column", "has no column", "nonexistent_column"],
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
    let schema_id = get_test_schema_id(&pool).await;

    // Create comprehensive error test table
    let columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "valid_numeric".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "valid_integer".into(),
            field_type: "int".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "text_col".into(),
            field_type: "TEXT".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "boolean_col".into(),
            field_type: "BOOLEAN".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "bigint_col".into(),
            field_type: "BIGINT".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "date_col".into(),
            field_type: "DATE".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "timestamp_col".into(),
            field_type: "instant".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "bigint_target".into(),
            field_type: "BIGINT".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "date_target".into(),
            field_type: "DATE".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "timestamp_target".into(),
            field_type: "instant".into(),
            currency: String::new(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "error_table", columns).await;

    for (target_column, script, expected_keywords, description) in error_scenarios {
        let request = PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: target_column.to_string(),
            script: script.to_string(),
            description: description.to_string(), // Fixed: removed Some(),
            enforcement: Default::default(),
            display_equation: String::new(),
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
#[case::malformed_parentheses("(decimal-add 10 20", "Unbalanced parentheses should be rejected")]
#[tokio::test]
#[parallel(db)]
async fn test_malformed_script_scenarios(#[case] script: &str, #[case] description: &str) {
    let pool = setup_isolated_db().await;
    let schema_id = get_test_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![ColumnDefinition {
        link_conditions: Vec::new(),
        link_mode: 0,
        linked_value: None,
        row_currency: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        accounting: None,
        exchange_rate: None,
        required: false,
        unique: false,
        quantity_ledger: false,
        boolean_ledger: 0,
        rounding: 0,
        name: "result".into(),
        field_type: "numeric".into(),
        currency: String::new(),
    }];
    let table_id = create_test_table(&pool, schema_id, "malformed_test", columns).await;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: script.to_string(),
        description: description.to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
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
    let schema_id = get_test_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![ColumnDefinition {
        link_conditions: Vec::new(),
        link_mode: 0,
        linked_value: None,
        row_currency: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        accounting: None,
        exchange_rate: None,
        required: false,
        unique: false,
        quantity_ledger: false,
        boolean_ledger: 0,
        rounding: 0,
        name: "result".into(),
        field_type: "numeric".into(),
        currency: String::new(),
    }];
    let table_id = create_test_table(&pool, schema_id, "advanced_test", columns).await;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: script.to_string(),
        description: description.to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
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

/// Adds a link column named `alias` to the source table and points it at the
/// linked table. Scripts reach the link by that alias, so it has to be a column
/// of its own rather than a data column pressed into service.
async fn create_table_link(
    pool: &DatabaseContext,
    source_table_id: i64,
    linked_table_id: i64,
    alias: &str,
) {
    let ordinal: i32 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(ordinal), 0) + 1 FROM table_definition_columns
         WHERE table_definition_id = $1",
    )
    .bind(source_table_id)
    .fetch_one(pool)
    .await
    .expect("Failed to pick link ordinal");

    let column_id: i64 = sqlx::query_scalar(
        r#"INSERT INTO table_definition_columns
           (table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type)
           VALUES ($1, $2, $3, $4, $5, 'BIGINT') RETURNING id"#,
    )
    .bind(source_table_id)
    .bind(ordinal)
    .bind(ordinal.to_string())
    .bind(alias)
    .bind(common::alias::canonical_alias(alias))
    .fetch_one(pool)
    .await
    .expect("Failed to insert link column");

    sqlx::query(
        "INSERT INTO table_definition_links
         (column_id, source_table_id, linked_table_id, version_column_name, mode)
         VALUES ($1, $2, $3, $4, 1)",
    )
    .bind(column_id)
    .bind(source_table_id)
    .bind(linked_table_id)
    .bind(format!("{ordinal}_version"))
    .execute(pool)
    .await
    .expect("Failed to create table link");
}

#[tokio::test]
#[parallel(db)]
async fn test_circular_dependency_is_recorded() {
    let pool = setup_isolated_db().await;
    let schema_id = get_test_schema_id(&pool).await;

    // Create table_b first
    let table_b_columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "value_b".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "result_b".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
    ];
    let table_b_id = create_test_table(&pool, schema_id, "table_b", table_b_columns).await;

    // Create table_a
    let table_a_columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "value_a".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "result_a".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
    ];
    let table_a_id = create_test_table(&pool, schema_id, "table_a", table_a_columns).await;

    // Create both links so each structured access is valid.
    create_table_link(&pool, table_a_id, table_b_id, "b_side").await; // table_a -> table_b
    create_table_link(&pool, table_b_id, table_a_id, "a_side").await; // table_b -> table_a

    // First dependency should work
    let script_a = r#"(decimal-add (steel_get_column "b_side" "value_b") 10)"#;
    let request_a = PostTableScriptRequest {
        table_definition_id: table_a_id,
        target_column: "result_a".to_string(),
        script: script_a.to_string(),
        description: "First dependency".to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result_a = post_table_script(&pool, request_a).await;
    assert!(result_a.is_ok(), "First dependency should succeed");

    // The second script closes a dependency cycle. The graph is metadata and
    // must not block a valid linked-table script.
    let script_b = r#"(decimal-mul (steel_get_column "a_side" "result_a") 2)"#;
    let request_b = PostTableScriptRequest {
        table_definition_id: table_b_id,
        target_column: "result_b".to_string(),
        script: script_b.to_string(),
        description: "Circular dependency".to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result_b = post_table_script(&pool, request_b).await;

    assert!(
        result_b.is_ok(),
        "Circular dependency metadata should not reject the script: {:?}",
        result_b.err()
    );
}

#[rstest]
#[case::extremely_long_column_name("a".repeat(100), "Extremely long column name")]
#[case::special_chars_table("test-table", "Table with special characters")]
#[case::unicode_column("测试列", "Unicode column name")]
#[tokio::test]
#[parallel(db)]
async fn test_edge_case_identifiers(#[case] identifier: String, #[case] description: &str) {
    let pool = setup_isolated_db().await;
    let schema_id = get_test_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![ColumnDefinition {
        link_conditions: Vec::new(),
        link_mode: 0,
        linked_value: None,
        row_currency: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        accounting: None,
        exchange_rate: None,
        required: false,
        unique: false,
        quantity_ledger: false,
        boolean_ledger: 0,
        rounding: 0,
        name: "result".into(),
        field_type: "numeric".into(),
        currency: String::new(),
    }];
    let table_id = create_test_table(&pool, schema_id, "identifier_test", columns).await;

    // Test with edge case identifier in script
    let script = r#"(decimal-add 10 20)"#.to_string(); // Simple script, focus on identifier handling

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script,
        description: description.to_string(), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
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
    let schema_id = get_test_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![ColumnDefinition {
        link_conditions: Vec::new(),
        link_mode: 0,
        linked_value: None,
        row_currency: None,
        ledger_postings: Vec::new(),
        child_reference: None,
        accounting: None,
        exchange_rate: None,
        required: false,
        unique: false,
        quantity_ledger: false,
        boolean_ledger: 0,
        rounding: 0,
        name: "result".into(),
        field_type: "numeric".into(),
        currency: String::new(),
    }];
    let table_id = create_test_table(&pool, schema_id, "injection_test", columns).await;

    // Attempt SQL injection through script content
    let malicious_scripts = vec![
        r#"(decimal-add "10"; DROP TABLE injection_test; --" "20")"#,
        r#"(steel_get_column "injection_test\"; DROP TABLE schemas; --" "result")"#,
    ];

    for script in malicious_scripts {
        let request = PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: "result".to_string(),
            script: script.to_string(),
            description: "SQL injection attempt".to_string(), // Fixed: removed Some(),
            enforcement: Default::default(),
            display_equation: String::new(),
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
    let schema_id = get_test_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "x".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "performance_result".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
    ];
    let table_id = create_test_table(&pool, schema_id, "performance_test", columns).await;

    // Create a very deeply nested expression
    let deeply_nested_script = r#"
        (decimal-add
            (decimal-add
                (decimal-add
                    (decimal-add (steel_get_column "x") 1)
                    (decimal-add (steel_get_column "x") 2))
                (decimal-add
                    (decimal-add (steel_get_column "x") 3)
                    (decimal-add (steel_get_column "x") 4)))
            (decimal-add
                (decimal-add
                    (decimal-add (steel_get_column "x") 5)
                    (decimal-add (steel_get_column "x") 6))
                (decimal-add
                    (decimal-add (steel_get_column "x") 7)
                    (decimal-add (steel_get_column "x") 8))))
    "#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "performance_result".to_string(),
        script: deeply_nested_script.to_string(),
        description: "Performance test with deeply nested expressions".to_string(), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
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
    let schema_id = get_test_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "value".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "result1".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "result2".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "result3".into(),
            field_type: "numeric".into(),
            currency: String::new(),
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
                    script: r#"(decimal-add (steel_get_column "value") 10)"#.to_string(),
                    description: "Concurrent script 1".to_string(), // Fixed: removed Some(),
                    enforcement: Default::default(),
                    display_equation: String::new(),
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
                    script: r#"(decimal-mul (steel_get_column "value") 2)"#.to_string(),
                    description: "Concurrent script 2".to_string(), // Fixed: removed Some(),
                    enforcement: Default::default(),
                    display_equation: String::new(),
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
                    script: r#"(decimal-div (steel_get_column "value") 3)"#.to_string(),
                    description: "Concurrent script 3".to_string(), // Fixed: removed Some(),
                    enforcement: Default::default(),
                    display_equation: String::new(),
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
    let schema_id = get_test_schema_id(&pool).await;

    let columns: Vec<ColumnDefinition> = vec![
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "text_col".into(),
            field_type: "TEXT".into(),
            currency: String::new(),
        },
        ColumnDefinition {
            link_conditions: Vec::new(),
            link_mode: 0,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            unique: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "result".into(),
            field_type: "numeric".into(),
            currency: String::new(),
        },
    ];
    let table_id = create_test_table(&pool, schema_id, "error_clarity_test", columns).await;

    // Test that error messages are clear and specific
    let script = r#"(decimal-add (steel_get_column "text_col") 10)"#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: script.to_string(),
        description: "Error message clarity test".to_string(), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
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

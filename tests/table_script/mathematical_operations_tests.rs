use server::db::DatabaseContext;
// tests/table_script/mathematical_operations_tests.rs

use crate::common::{setup_isolated_db, test_profile_name};
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::table_script::PostTableScriptRequest;
use rstest::*;
use server::table_script::post_table_script; // Fixed import

/// Helper function to create a test table with specified columns.
///
/// Besides the `table_definitions` metadata row, this also creates the
/// normalized `table_definition_columns` mapping and the physical Postgres
/// table. Both became prerequisites of `post_table_script` when the
/// "can't change script logic once a column has data" guard was added
/// (commit aa0f9a3): it resolves the target column's `physical_name` from
/// the mapping table and then probes the physical table for existing data.
///
/// Everything is created in this test's own isolated schema (unique per
/// test), so logical table names are preserved and there are no
/// cross-test collisions in the shared catalog.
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

/// Test fixture providing the decimal functions scripts calculate with
#[fixture]
#[once]
pub fn steel_decimal_operations() -> Vec<(&'static str, &'static str, &'static str)> {
    vec![
        // Basic arithmetic
        ("decimal-add", "addition", "binary"),
        ("decimal-sub", "subtraction", "binary"),
        ("decimal-mul", "multiplication", "binary"),
        ("decimal-div", "division", "binary"),
        // Advanced math
        ("decimal-sqrt", "square_root", "unary"),
        ("decimal-abs", "absolute_value", "unary"),
        ("decimal-min", "minimum", "binary"),
        ("decimal-max", "maximum", "binary"),
        ("decimal-pow", "power", "binary"),
        // Comparison operations
        ("decimal-gt", "greater_than", "binary"),
        ("decimal-lt", "less_than", "binary"),
        ("decimal-eq", "equals", "binary"),
        ("decimal-gte", "greater_equal", "binary"),
        ("decimal-lte", "less_equal", "binary"),
    ]
}

/// Test fixture providing precision test scenarios
#[fixture]
#[once]
pub fn precision_scenarios() -> Vec<(&'static str, &'static str, &'static str)> {
    vec![
        ("numeric", "999.99", "Low precision"),
        ("numeric", "999999.9999", "Medium precision"),
        (
            "numeric",
            "9999999999999.999999999999999",
            "High precision",
        ),
        ("numeric", "9999999999.9999", "Currency precision"),
        ("numeric", "9.9999", "Percentage precision"),
    ]
}

#[rstest]
#[case::basic_addition("decimal-add", "10", "20")]
#[case::decimal_multiplication("decimal-mul", "100.50", "2.5")]
#[case::high_precision_division("decimal-div", "123.456789012345", "3")]
#[case::small_decimals("decimal-add", "0.00000000015", "0.000000023")]
#[tokio::test]
#[parallel(db)]
async fn test_steel_decimal_literal_operations(
    #[case] operation: &str,
    #[case] value1: &str,
    #[case] value2: &str,
) {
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
        name: "result".to_string(),
        field_type: "numeric".to_string(),
        currency: String::new(),
    }];
    let table_id = create_test_table(&pool, schema_id, "literal_test", columns).await;

    let script = format!(r#"({} (decimal "{}") (decimal "{}"))"#, operation, value1, value2);

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script,
        description: format!("Steel decimal {} with literals", operation), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_ok(),
        "Steel decimal {} with literals should succeed: {:?}",
        operation,
        result.err()
    );
}

#[rstest]
#[case::integer_basic("int", "decimal-add")]
#[case::integer_multiplication("int", "decimal-mul")]
#[case::integer_sqrt("int", "decimal-sqrt")]
#[case::numeric_basic("numeric", "decimal-add")]
#[case::numeric_division("numeric", "decimal-div")]
#[case::numeric_power("numeric", "decimal-pow")]
#[case::high_precision("numeric", "decimal-mul")]
#[tokio::test]
#[parallel(db)]
async fn test_steel_decimal_column_operations(#[case] column_type: &str, #[case] operation: &str) {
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
            name: "test_value".to_string(),
            field_type: column_type.to_string(),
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
            name: "result".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        },
    ];
    let table_id = create_test_table(&pool, schema_id, "column_test", columns).await;

    let script = match operation {
        "decimal-sqrt" | "decimal-abs" => {
            format!(
                r#"({} (steel_get_column "test_value"))"#,
                operation
            )
        }
        _ => {
            format!(
                r#"({} (steel_get_column "test_value") 10)"#,
                operation
            )
        }
    };

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script,
        description: format!("Steel decimal {} with {} column", operation, column_type), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_ok(),
        "Steel decimal {} with {} column should succeed",
        operation,
        column_type
    );
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_complex_financial_calculation(
    precision_scenarios: &Vec<(&'static str, &'static str, &'static str)>,
) {
    let pool = setup_isolated_db().await;
    let schema_id = get_test_schema_id(&pool).await;

    // Create a realistic financial calculation table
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
            name: "principal".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        }, // Principal amount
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
            name: "annual_rate".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        }, // Interest rate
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
            name: "years".to_string(),
            field_type: "int".to_string(),
            currency: String::new(),
        }, // Time period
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
            name: "compounding_periods".to_string(),
            field_type: "int".to_string(),
            currency: String::new(),
        }, // Compounding frequency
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
            name: "compound_interest".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        }, // Result
    ];

    let table_id = create_test_table(&pool, schema_id, "financial_calc", columns).await;

    // Complex compound interest formula: P * (1 + r/n)^(n*t)
    let compound_script = r#"
        (decimal-mul
            (steel_get_column "principal")
            (decimal-pow
                (decimal-add 1
                   (decimal-div (steel_get_column "annual_rate")
                      (steel_get_column "compounding_periods")))
                (decimal-mul (steel_get_column "years")
                   (steel_get_column "compounding_periods"))))
    "#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "compound_interest".to_string(),
        script: compound_script.to_string(),
        description: "Complex compound interest calculation".to_string(), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_ok(),
        "Complex financial calculation should succeed"
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_scientific_precision_calculations() {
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
            name: "measurement_a".to_string(),
            field_type: "numeric".to_string(),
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
            name: "measurement_b".to_string(),
            field_type: "numeric".to_string(),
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
            name: "coefficient".to_string(),
            field_type: "numeric".to_string(),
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
            name: "scientific_result".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "scientific_data", columns).await;

    // Complex scientific calculation with high precision
    let scientific_script = r#"
        (decimal-add
            (decimal-sqrt (decimal-pow (steel_get_column "measurement_a") 2))
            (decimal-mul (steel_get_column "coefficient")
               (decimal-abs (decimal-sub (steel_get_column "measurement_b")
                       (steel_get_column "measurement_a")))))
    "#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "scientific_result".to_string(),
        script: scientific_script.to_string(),
        description: "High precision scientific calculation".to_string(), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_ok(),
        "High precision scientific calculation should succeed"
    );
}

#[rstest]
#[case::min_precision("numeric", "Minimum precision")]
#[case::max_scale("numeric", "Maximum relative scale")]
#[case::currency_standard("numeric", "Standard currency precision")]
#[case::percentage_precision("numeric", "Percentage precision")]
#[tokio::test]
#[parallel(db)]
async fn test_precision_boundary_conditions(#[case] numeric_type: &str, #[case] description: &str) {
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
            name: "boundary_value".to_string(),
            field_type: numeric_type.to_string(),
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
            name: "result".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "boundary_test", columns).await;

    let script = r#"(decimal-add (steel_get_column "boundary_value") (decimal "0.00001"))"#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: script.to_string(),
        description: description.to_string(), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_ok(),
        "{} should work with steel_decimal",
        description
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_mixed_integer_and_numeric_operations() {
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
            name: "integer_quantity".to_string(),
            field_type: "int".to_string(),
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
            name: "numeric_price".to_string(),
            field_type: "numeric".to_string(),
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
            name: "numeric_tax_rate".to_string(),
            field_type: "numeric".to_string(),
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
            name: "total_with_tax".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "mixed_types_calc", columns).await;

    // Calculate total with tax: (quantity * price) * (1 + tax_rate)
    let mixed_script = r#"
        (decimal-mul
            (decimal-mul (steel_get_column "integer_quantity")
               (steel_get_column "numeric_price"))
            (decimal-add 1 (steel_get_column "numeric_tax_rate")))
    "#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "total_with_tax".to_string(),
        script: mixed_script.to_string(),
        description: "Mixed INTEGER and NUMERIC calculation".to_string(), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_ok(),
        "Mixed INTEGER and NUMERIC operations should succeed"
    );
}

#[rstest]
#[case::zero_division("decimal-div", "0", "Division by zero should be handled")]
#[case::negative_sqrt("decimal-sqrt", "-1", "Square root of negative should be handled")]
#[case::large_power("decimal-pow", "999999999", "Very large power should be handled")]
#[tokio::test]
#[parallel(db)]
async fn test_mathematical_edge_cases(
    #[case] operation: &str,
    #[case] problematic_value: &str,
    #[case] description: &str,
) {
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
            name: "test_value".to_string(),
            field_type: "numeric".to_string(),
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
            name: "result".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "edge_case_test", columns).await;

    let script = match operation {
        "decimal-sqrt" => {
            format!(r#"(decimal-sqrt {})"#, problematic_value)
        }
        "decimal-div" => {
            format!(r#"(decimal-div 10 {})"#, problematic_value)
        }
        "decimal-pow" => {
            format!(r#"(decimal-pow 2 {})"#, problematic_value)
        }
        _ => {
            format!(r#"({} 10 {})"#, operation, problematic_value)
        }
    };

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script,
        description: description.to_string(), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    // Note: These operations should either succeed (if steel_decimal handles them gracefully)
    // or fail with appropriate error messages (if they're genuinely problematic)
    let result = post_table_script(&pool, request).await;

    // For now, we just ensure the validation doesn't crash
    // The specific behavior (success vs failure) depends on steel_decimal implementation
    match result {
        Ok(_) => {
            // Steel decimal handled the edge case gracefully
        }
        Err(error) => {
            // Should fail with meaningful error message, not a crash
            let error_msg = error.to_string();
            assert!(
                !error_msg.contains("panic") && !error_msg.contains("internal error"),
                "Should fail gracefully, not crash: {}",
                error_msg
            );
        }
    }
}

#[tokio::test]
#[parallel(db)]
async fn test_comparison_operations_with_valid_types() {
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
            name: "value_a".to_string(),
            field_type: "numeric".to_string(),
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
            name: "value_b".to_string(),
            field_type: "int".to_string(),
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
            name: "comparison_result".to_string(),
            field_type: "BOOLEAN".to_string(),
            currency: String::new(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "comparison_test", columns).await;

    let comparison_operations = vec![
        "decimal-gt",
        "decimal-lt",
        "decimal-eq",
        "decimal-gte",
        "decimal-lte",
    ];

    for operation in comparison_operations {
        let script = format!(
            r#"({} (steel_get_column "value_a")
                  (steel_get_column "value_b"))"#,
            operation
        );

        let request = PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: "comparison_result".to_string(),
            script,
            description: format!("Comparison operation: {}", operation), // Fixed: removed Some(),
            enforcement: Default::default(),
            display_equation: String::new(),
        };

        let result = post_table_script(&pool, request).await;
        assert!(
            result.is_ok(),
            "Comparison operation {} should succeed with allowed types",
            operation
        );
    }
}

#[tokio::test]
#[parallel(db)]
async fn test_nested_mathematical_expressions() {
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
            name: "x".to_string(),
            field_type: "numeric".to_string(),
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
            name: "y".to_string(),
            field_type: "numeric".to_string(),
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
            name: "z".to_string(),
            field_type: "int".to_string(),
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
            name: "nested_result".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "nested_calc", columns).await;

    // Deeply nested expression: sqrt((x^2 + y^2) / z) + abs(x - y)
    let nested_script = r#"
        (decimal-add
            (decimal-sqrt
                (decimal-div
                    (decimal-add (decimal-pow (steel_get_column "x") 2)
                       (decimal-pow (steel_get_column "y") 2))
                    (steel_get_column "z")))
            (decimal-abs
                (decimal-sub (steel_get_column "x")
                   (steel_get_column "y"))))
    "#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "nested_result".to_string(),
        script: nested_script.to_string(),
        description: "Deeply nested mathematical expression".to_string(), // Fixed: removed Some(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_ok(),
        "Deeply nested mathematical expressions should succeed"
    );
}

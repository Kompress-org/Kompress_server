use server::db::DatabaseContext;
// tests/table_script/type_safety_comprehensive_tests.rs

use crate::common::{setup_isolated_db, test_profile_name};
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::table_script::PostTableScriptRequest;
use rstest::*;
use server::table_script::post_table_script;

/// Test fixture for allowed mathematical types
#[fixture]
#[once]
pub fn allowed_math_types() -> Vec<(&'static str, &'static str)> {
    vec![
        ("basic_integer", "int"),
        ("small_numeric", "numeric"),
        ("currency_numeric", "numeric"),
        ("high_precision", "numeric"),
        ("zero_scale", "numeric"),
        ("percentage", "numeric"),
        ("scientific", "numeric"),
    ]
}

/// Test fixture for prohibited mathematical types
#[fixture]
#[once]
pub fn prohibited_math_types() -> Vec<(&'static str, &'static str)> {
    vec![
        ("text_field", "TEXT"),
        ("boolean_field", "BOOLEAN"),
        ("bigint_field", "BIGINT"),
        ("date_field", "DATE"),
        ("timestamp_field", "instant"),
    ]
}

/// Test fixture for prohibited target types
#[fixture]
#[once]
pub fn prohibited_target_types() -> Vec<(&'static str, &'static str)> {
    vec![
        ("bigint_target", "BIGINT"),
        ("date_target", "DATE"),
        ("timestamp_target", "instant"),
    ]
}

/// Test fixture for basic mathematical operations
#[fixture]
#[once]
pub fn basic_math_operations() -> Vec<(&'static str, &'static str)> {
    vec![
        ("decimal-add", "addition"),
        ("decimal-sub", "subtraction"),
        ("decimal-mul", "multiplication"),
        ("decimal-div", "division"),
    ]
}

/// Test fixture for advanced mathematical operations
#[fixture]
#[once]
pub fn advanced_math_operations() -> Vec<(&'static str, &'static str)> {
    vec![
        ("decimal-sqrt", "square root"),
        ("decimal-abs", "absolute value"),
        ("decimal-min", "minimum"),
        ("decimal-max", "maximum"),
        ("decimal-pow", "power"),
    ]
}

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

#[rstest]
#[case::integer_addition("basic_integer", "decimal-add", "INTEGER addition should work")]
#[case::numeric_multiplication("currency_numeric", "decimal-mul", "NUMERIC multiplication should work")]
#[case::high_precision_division("high_precision", "decimal-div", "High precision division should work")]
#[case::zero_scale_subtraction("zero_scale", "decimal-sub", "Zero scale NUMERIC subtraction should work")]
#[tokio::test]
#[parallel(db)]
async fn test_allowed_types_in_math_operations(
    #[case] column_name: &str,
    #[case] operation: &str,
    #[case] description: &str,
    allowed_math_types: &Vec<(&'static str, &'static str)>,
) {
    let pool = setup_isolated_db().await;
    let schema_id = get_test_schema_id(&pool).await;

    // Create table with all allowed mathematical types plus a result column
    let mut columns: Vec<ColumnDefinition> = allowed_math_types
        .iter()
        .map(|(name, field_type)| ColumnDefinition {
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
            name: name.to_string(),
            field_type: field_type.to_string(),
            currency: String::new(),
        })
        .collect();
    columns.push(ColumnDefinition {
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
    });

    let table_id = create_test_table(&pool, schema_id, "math_test_table", columns).await;

    // Create script using the specified operation and column
    let script = match operation {
        "decimal-sqrt" | "decimal-abs" => {
            format!(
                r#"({} (steel_get_column "{}"))"#,
                operation, column_name
            )
        }
        _ => {
            format!(
                r#"({} (steel_get_column "{}") 10)"#,
                operation, column_name
            )
        }
    };

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script,
        description: description.to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(result.is_ok(), "{}", description);
}

#[rstest]
#[case::text_addition("text_field", "decimal-add", "TEXT in addition should fail")]
#[case::boolean_multiplication("boolean_field", "decimal-mul", "BOOLEAN in multiplication should fail")]
#[case::bigint_division("bigint_field", "decimal-div", "BIGINT in division should fail")]
#[case::date_subtraction("date_field", "decimal-sub", "DATE in subtraction should fail")]
#[case::timestamp_sqrt("timestamp_field", "decimal-sqrt", "TIMESTAMPTZ in sqrt should fail")]
#[tokio::test]
#[parallel(db)]
async fn test_prohibited_types_in_math_operations(
    #[case] column_name: &str,
    #[case] operation: &str,
    #[case] description: &str,
    prohibited_math_types: &Vec<(&'static str, &'static str)>,
) {
    let pool = setup_isolated_db().await;
    let schema_id = get_test_schema_id(&pool).await;

    // Create table with prohibited types plus a valid result column
    let mut columns: Vec<ColumnDefinition> = prohibited_math_types
        .iter()
        .map(|(name, field_type)| ColumnDefinition {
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
            name: name.to_string(),
            field_type: field_type.to_string(),
            currency: String::new(),
        })
        .collect();
    columns.push(ColumnDefinition {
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
    });

    let table_id = create_test_table(&pool, schema_id, "prohibited_math_table", columns).await;

    // Create script using prohibited type in mathematical operation
    let script = match operation {
        "decimal-sqrt" | "decimal-abs" => {
            format!(
                r#"({} (steel_get_column "{}"))"#,
                operation, column_name
            )
        }
        _ => {
            format!(
                r#"({} (steel_get_column "{}") 10)"#,
                operation, column_name
            )
        }
    };

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script,
        description: description.to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(result.is_err(), "{}", description);

    let error_message = result.unwrap_err().to_string();
    assert!(
        error_message.contains("mathematical operations") || error_message.contains("prohibited"),
        "Error should mention mathematical operations or prohibited types: {}",
        error_message
    );
}

#[rstest]
#[case::bigint_target("bigint_target", "BIGINT target should be rejected")]
#[case::date_target("date_target", "DATE target should be rejected")]
#[case::timestamp_target("timestamp_target", "TIMESTAMPTZ target should be rejected")]
#[tokio::test]
#[parallel(db)]
async fn test_prohibited_target_column_types(
    #[case] target_column: &str,
    #[case] description: &str,
    prohibited_target_types: &Vec<(&'static str, &'static str)>,
) {
    let pool = setup_isolated_db().await;
    let schema_id = get_test_schema_id(&pool).await;

    // Create table with prohibited target types plus some valid source columns
    let mut columns: Vec<ColumnDefinition> = prohibited_target_types
        .iter()
        .map(|(name, field_type)| ColumnDefinition {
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
            name: name.to_string(),
            field_type: field_type.to_string(),
            currency: String::new(),
        })
        .collect();
    columns.push(ColumnDefinition {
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
        name: "amount".to_string(),
        field_type: "numeric".to_string(),
        currency: String::new(),
    });

    let table_id = create_test_table(&pool, schema_id, "prohibited_target_table", columns).await;

    // Try to create script targeting prohibited column type
    let script = r#"(decimal-add 10 20)"#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: target_column.to_string(),
        script: script.to_string(),
        description: description.to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(result.is_err(), "{}", description);

    let error_message = result.unwrap_err().to_string();
    assert!(
        error_message
            .to_lowercase()
            .contains("cannot create script")
            || error_message.contains("prohibited type"),
        "Error should mention prohibited type: {}",
        error_message
    );
}

#[rstest]
#[case::system_id("id", "System column 'id' should be rejected")]
#[case::system_deleted("deleted", "System column 'deleted' should be rejected")]
#[case::system_created_at("created_at", "System column 'created_at' should be rejected")]
#[tokio::test]
#[parallel(db)]
async fn test_system_column_restrictions(#[case] target_column: &str, #[case] description: &str) {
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
        name: "amount".to_string(),
        field_type: "numeric".to_string(),
        currency: String::new(),
    }];
    let table_id = create_test_table(&pool, schema_id, "system_test_table", columns).await;

    let script = r#"(decimal-add 10 20)"#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: target_column.to_string(),
        script: script.to_string(),
        description: description.to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let error = post_table_script(&pool, request)
        .await
        .expect_err(description);
    assert_eq!(
        error.code(),
        tonic::Code::InvalidArgument,
        "{}",
        description
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_comprehensive_type_matrix() {
    let pool = setup_isolated_db().await;
    let schema_id = get_test_schema_id(&pool).await;

    // Create comprehensive table with all type categories
    let all_columns: Vec<ColumnDefinition> = vec![
        // Allowed math types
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
            name: "integer_col".to_string(),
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
            name: "numeric_col".to_string(),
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
            name: "high_precision".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        },
        // Prohibited math types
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
            name: "text_col".to_string(),
            field_type: "TEXT".to_string(),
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
            name: "boolean_col".to_string(),
            field_type: "BOOLEAN".to_string(),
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
            name: "bigint_col".to_string(),
            field_type: "BIGINT".to_string(),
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
            name: "date_col".to_string(),
            field_type: "DATE".to_string(),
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
            name: "timestamp_col".to_string(),
            field_type: "instant".to_string(),
            currency: String::new(),
        },
        // Result columns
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
            name: "result_numeric".to_string(),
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
            name: "result_text".to_string(),
            field_type: "TEXT".to_string(),
            currency: String::new(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "comprehensive_table", all_columns).await;

    // Test matrix: [source_column, operation, target_column, should_succeed]
    let test_matrix = vec![
        // Valid combinations
        ("integer_col", "decimal-add", "result_numeric", true),
        ("numeric_col", "decimal-mul", "result_numeric", true),
        ("high_precision", "decimal-div", "result_numeric", true),
        // Invalid source types in math
        ("text_col", "decimal-add", "result_numeric", false),
        ("boolean_col", "decimal-mul", "result_numeric", false),
        ("bigint_col", "decimal-div", "result_numeric", false),
        ("date_col", "decimal-sub", "result_numeric", false),
        ("timestamp_col", "decimal-add", "result_numeric", false),
    ];

    for (source_col, operation, target_col, should_succeed) in test_matrix {
        let script = format!(
            r#"({} (steel_get_column "{}") 10)"#,
            operation, source_col
        );

        let request = PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: target_col.to_string(),
            script,
            description: format!(
                "Matrix test: {} {} -> {}",
                source_col, operation, target_col
            ),
            enforcement: Default::default(),
            display_equation: String::new(),
        };

        let result = post_table_script(&pool, request).await;

        if should_succeed {
            assert!(
                result.is_ok(),
                "Should succeed: {} {} -> {}",
                source_col,
                operation,
                target_col
            );
        } else {
            assert!(
                result.is_err(),
                "Should fail: {} {} -> {}",
                source_col,
                operation,
                target_col
            );
        }
    }
}

#[tokio::test]
#[parallel(db)]
async fn test_complex_mathematical_expressions() {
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
            name: "principal".to_string(),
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
            name: "rate".to_string(),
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
            name: "years".to_string(),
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
            name: "compound_result".to_string(),
            field_type: "numeric".to_string(),
            currency: String::new(),
        },
    ];

    let table_id = create_test_table(&pool, schema_id, "financial_table", columns).await;

    // Complex compound interest calculation - all using allowed types
    let complex_script = r#"
        (decimal-mul
            (steel_get_column "principal")
            (decimal-pow
                (decimal-add 1 (steel_get_column "rate"))
                (steel_get_column "years")))
    "#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "compound_result".to_string(),
        script: complex_script.to_string(),
        description: "Complex compound interest calculation".to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_ok(),
        "Complex mathematical expression with allowed types should succeed"
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_nonexistent_column_reference() {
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
            name: "amount".to_string(),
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

    let table_id = create_test_table(&pool, schema_id, "simple_table", columns).await;

    let script = r#"(decimal-add (steel_get_column "nonexistent_column") 10)"#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: script.to_string(),
        description: "Test nonexistent column".to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_err(),
        "Should reject script referencing nonexistent column"
    );

    let error_message = result.unwrap_err().to_string().to_lowercase();
    assert!(
        error_message.contains("does not exist")
            || error_message.contains("not found")
            || error_message.contains("has no column"),
        "Error should mention column not found: {}",
        error_message
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_nonexistent_table_reference() {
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
            name: "amount".to_string(),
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

    let table_id = create_test_table(&pool, schema_id, "existing_table", columns).await;

    let script = r#"(decimal-add (steel_get_column "nonexistent_table" "amount") 10)"#;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: script.to_string(),
        description: "Test nonexistent table".to_string(),
        enforcement: Default::default(),
        display_equation: String::new(),
    };

    let result = post_table_script(&pool, request).await;
    assert!(
        result.is_err(),
        "Should reject script referencing nonexistent table"
    );

    let error_message = result.unwrap_err().to_string().to_lowercase();
    assert!(
        error_message.contains("does not exist")
            || error_message.contains("not found")
            || error_message.contains("not a link"),
        "Error should mention table not found: {}",
        error_message
    );
}

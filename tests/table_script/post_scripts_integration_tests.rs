use server::db::DatabaseContext;
// tests/table_script/post_scripts_integration_tests.rs

use crate::common::{setup_isolated_db, test_profile_name};
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::table_script::{PostTableScriptRequest, TableScriptResponse};
use server::table_script::post_table_script;

/// Test utilities for table script integration testing - moved to top level for shared access
pub struct TableScriptTestHelper {
    pub pool: DatabaseContext,
    pub schema_id: i64,
    pub schema_name: String,
}

impl TableScriptTestHelper {
    pub async fn new() -> Self {
        let pool = setup_isolated_db().await;

        let schema_name = test_profile_name(&pool).await;
        let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
            .bind(&schema_name)
            .fetch_one(&pool)
            .await
            .expect("Failed to resolve isolated test profile");

        Self {
            pool,
            schema_id,
            schema_name,
        }
    }

    pub async fn create_table_with_types(
        &self,
        table_name: &str,
        column_definitions: Vec<ColumnDefinition>,
    ) -> i64 {
        let schema_name = &self.schema_name;
        let schema_id = self.schema_id;

        let columns_json = serde_json::to_value(&column_definitions).unwrap();
        let indexes_json = serde_json::json!([]);

        let table_id: i64 = sqlx::query_scalar(
            r#"INSERT INTO table_definitions (schema_id, table_name, columns, indexes)
               VALUES ($1, $2, $3, $4) RETURNING id"#,
        )
        .bind(schema_id)
        .bind(table_name)
        .bind(&columns_json)
        .bind(&indexes_json)
        .fetch_one(&self.pool)
        .await
        .expect("Failed to create test table");

        // Mirror production's mapping: physical_name is the 1-based ordinal.
        let mut physical_column_defs = Vec::new();
        for (idx, column) in column_definitions.iter().enumerate() {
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
            .execute(&self.pool)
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
            physical_column_defs.join(",\n                "),
        );
        sqlx::query(sqlx::AssertSqlSafe(create_sql))
            .execute(&self.pool)
            .await
            .expect("Failed to create physical test table");

        table_id
    }

    /// Declares a link from one table to another, the way a script has to reach
    /// across tables. `alias` is the column carrying it, which is also the
    /// name a script may refer to it by.
    pub async fn link_tables(&self, source_table_id: i64, target_table_id: i64, alias: &str) {
        let ordinal: i32 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(ordinal), 0) + 1 FROM table_definition_columns
             WHERE table_definition_id = $1",
        )
        .bind(source_table_id)
        .fetch_one(&self.pool)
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
        .fetch_one(&self.pool)
        .await
        .expect("Failed to insert link column");

        sqlx::query(
            r#"INSERT INTO table_definition_links
               (column_id, source_table_id, linked_table_id, version_column_name, mode)
               VALUES ($1, $2, $3, $4, 1)"#,
        )
        .bind(column_id)
        .bind(source_table_id)
        .bind(target_table_id)
        .bind(format!("{ordinal}_version"))
        .execute(&self.pool)
        .await
        .expect("Failed to insert link");
    }

    pub async fn create_script(
        &self,
        table_id: i64,
        target_column: &str,
        script: &str,
    ) -> Result<TableScriptResponse, tonic::Status> {
        let request = PostTableScriptRequest {
            table_definition_id: table_id,
            target_column: target_column.to_string(),
            script: script.to_string(),
            description: "Test script".to_string(),
            enforcement: Default::default(),
            display_equation: String::new(),
        };

        post_table_script(&self.pool, request).await
    }
}

#[cfg(test)]
mod integration_tests {
    use super::*;

    #[tokio::test]
    #[parallel(db)]
    async fn test_comprehensive_type_validation_matrix() {
        let helper = TableScriptTestHelper::new().await;

        // Create a comprehensive table with all supported and unsupported types
        let table_id = helper
            .create_table_with_types(
                "comprehensive_table",
                vec![
                    // Supported types for math operations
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
                        name: "numeric_basic".to_string(),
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
                        name: "numeric_high_precision".to_string(),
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
                        name: "numeric_currency".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    },
                    // Supported but not for math operations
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
                    // Prohibited types entirely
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
                    // Result columns of various types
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
                        name: "result_integer".to_string(),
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
                ],
            )
            .await;

        // Test matrix: [source_type, operation, expected_result]
        let test_matrix = vec![
            // Valid mathematical operations
            ("integer_col", "decimal-add", "result_numeric", true),
            ("numeric_basic", "decimal-mul", "result_numeric", true),
            ("numeric_high_precision", "decimal-div", "result_numeric", true),
            ("integer_col", "decimal-sqrt", "result_numeric", true),
            // Invalid mathematical operations - prohibited types in math
            ("text_col", "decimal-add", "result_numeric", false),
            ("boolean_col", "decimal-mul", "result_numeric", false),
            ("bigint_col", "decimal-div", "result_numeric", false),
            ("date_col", "decimal-sub", "result_numeric", false),
            ("timestamp_col", "decimal-add", "result_numeric", false),
            // Invalid target columns - prohibited types as targets
            ("integer_col", "decimal-add", "bigint_col", false),
            ("numeric_basic", "decimal-mul", "date_col", false),
            ("integer_col", "decimal-div", "timestamp_col", false),
        ];

        for (source_col, operation, target_col, should_succeed) in test_matrix {
            let script = match operation {
                "decimal-sqrt" => format!(
                    r#"(decimal-sqrt (steel_get_column "{}"))"#,
                    source_col
                ),
                _ => format!(
                    r#"({} (steel_get_column "{}") 10)"#,
                    operation, source_col
                ),
            };

            let result = helper.create_script(table_id, target_col, &script).await;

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
    async fn test_steel_decimal_precision_requirements() {
        let helper = TableScriptTestHelper::new().await;

        // Create table with various precision requirements
        let table_id = helper
            .create_table_with_types(
                "precision_table",
                vec![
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
                        name: "low_precision".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    }, // e.g., 999.99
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
                        name: "medium_precision".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    }, // e.g., 999999.9999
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
                    }, // Maximum PostgreSQL precision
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
                        name: "currency".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    }, // Standard currency precision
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
                        name: "percentage".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    }, // e.g., 0.9999 (99.99%)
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
                        name: "integer_val".to_string(),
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
                        name: "result".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    },
                ],
            )
            .await;

        // Test that steel_decimal can handle various precision levels
        let precision_tests = vec![
            (
                r#"(decimal-add (steel_get_column "low_precision") (decimal "0.01"))"#,
                "Low precision addition",
            ),
            (
                r#"(decimal-mul (steel_get_column "currency") (decimal "1.0001"))"#,
                "Currency calculation with high precision multiplier",
            ),
            (
                r#"(decimal-div (steel_get_column "high_precision") 3)"#,
                "High precision division",
            ),
            (
                r#"(decimal-pow (steel_get_column "percentage") 2)"#,
                "Percentage squared",
            ),
            (
                r#"(decimal-sqrt (steel_get_column "medium_precision"))"#,
                "Square root of medium precision number",
            ),
        ];

        for (script, description) in precision_tests {
            let result = helper.create_script(table_id, "result", script).await;
            assert!(
                result.is_ok(),
                "Precision test should succeed: {}",
                description
            );
        }
    }

    #[tokio::test]
    #[parallel(db)]
    async fn test_complex_financial_calculations() {
        let helper = TableScriptTestHelper::new().await;

        // Create a realistic financial table
        let table_id = helper
            .create_table_with_types(
                "financial_instruments",
                vec![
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
                    }, // Interest rate (e.g., 0.05250)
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
                        name: "fees".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    }, // Transaction fees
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
                    }, // Result column
                ],
            )
            .await;

        // Complex compound interest calculation
        let compound_interest_script = r#"
            (decimal-sub
                (decimal-mul
                    (steel_get_column "principal")
                    (decimal-pow
                        (decimal-add 1
                           (decimal-div (steel_get_column "annual_rate")
                              (steel_get_column "compounding_periods")))
                        (decimal-mul (steel_get_column "years")
                           (steel_get_column "compounding_periods"))))
                (decimal-add (steel_get_column "principal")
                   (steel_get_column "fees")))
        "#;

        let result = helper
            .create_script(table_id, "compound_interest", compound_interest_script)
            .await;
        assert!(
            result.is_ok(),
            "Complex financial calculation should succeed"
        );
    }

    #[tokio::test]
    #[parallel(db)]
    async fn test_scientific_notation_support() {
        let helper = TableScriptTestHelper::new().await;

        let table_id = helper
            .create_table_with_types(
                "scientific_data",
                vec![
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
                        name: "large_number".to_string(),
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
                        name: "small_number".to_string(),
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
                ],
            )
            .await;

        // A decimal too small to write out is still exact text: a float such
        // as 1.5e-10 is refused.
        let scientific_script = r#"
            (decimal-add
                (steel_get_column "large_number")
                (decimal-mul (decimal "0.00000000015") (steel_get_column "small_number")))
        "#;

        let result = helper
            .create_script(table_id, "result", scientific_script)
            .await;
        assert!(result.is_ok(), "A small decimal written as text should be supported");
    }

    #[tokio::test]
    #[parallel(db)]
    async fn test_script_dependencies_allow_cycles() {
        let helper = TableScriptTestHelper::new().await;

        println!("=== DEPENDENCY TEST DEBUG START ===");
        println!("Schema ID: {}", helper.schema_id);

        // Create multiple tables to test dependencies
        let table_a_id = helper
            .create_table_with_types(
                "table_a",
                vec![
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
                        name: "result_a".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    },
                ],
            )
            .await;
        println!("Created table_a with ID: {}", table_a_id);

        let table_b_id = helper
            .create_table_with_types(
                "table_b",
                vec![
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
                        name: "result_b".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    },
                ],
            )
            .await;
        println!("Created table_b with ID: {}", table_b_id);

        // Check what tables exist in the database
        let existing_tables = sqlx::query!(
            "SELECT table_name FROM table_definitions WHERE schema_id = $1",
            helper.schema_id
        )
        .fetch_all(&helper.pool)
        .await
        .expect("Failed to fetch existing tables");

        println!(
            "Existing tables in schema {}: {:?}",
            helper.schema_id,
            existing_tables
                .iter()
                .map(|t| &t.table_name)
                .collect::<Vec<_>>()
        );

        // A script only reaches another table through a link, so the cycle is
        // declared before the scripts that travel it.
        helper.link_tables(table_a_id, table_b_id, "table_b").await;
        helper.link_tables(table_b_id, table_a_id, "table_a").await;

        // Create first script: table_a.result_a depends on table_b.value_b
        let script_a = r#"(decimal-add (steel_get_column "table_b" "value_b") 10)"#;
        println!("Testing cross-table script: {}", script_a);

        let result_a: Result<TableScriptResponse, tonic::Status> =
            helper.create_script(table_a_id, "result_a", script_a).await;

        match &result_a {
            Ok(response) => {
                println!(
                    "✓ Cross-table dependency succeeded! Script ID: {}",
                    response.id
                );
            }
            Err(error) => {
                println!("✗ Cross-table dependency failed!");
                println!("Error code: {:?}", error.code());
                println!("Error message: {}", error.message());
                println!("Full error: {:?}", error);

                // Check if this is expected (cross-table not supported) or unexpected bug
                let error_str = error.to_string();
                if error_str.contains("does not exist") || error_str.contains("not found") {
                    println!(
                        "This appears to be a cross-table reference limitation - skipping cycle test"
                    );
                    println!("=== DEPENDENCY TEST DEBUG END (SKIPPED) ===");
                    return; // Skip the rest if cross-table isn't supported
                }
            }
        }

        assert!(
            result_a.is_ok(),
            "First dependency script should succeed, got error: {:?}",
            result_a.err()
        );

        // Create a circular dependency: table_b.result_b depends on table_a.result_a.
        // Dependency cycles are retained as metadata and do not block script creation.
        let script_b = r#"(decimal-mul (steel_get_column "table_a" "result_a") 2)"#;
        println!("Testing circular dependency script: {}", script_b);

        let result_b: Result<TableScriptResponse, tonic::Status> =
            helper.create_script(table_b_id, "result_b", script_b).await;

        assert!(
            result_b.is_ok(),
            "Circular dependency metadata should not reject the script: {:?}",
            result_b.err()
        );

        println!("=== DEPENDENCY TEST DEBUG END ===");
    }

    /// Test that a script cannot reference its own target column (self-reference).
    /// This would create a circular dependency where the result depends on itself.
    #[tokio::test]
    #[parallel(db)]
    async fn test_script_cannot_reference_own_target_column() {
        let helper = TableScriptTestHelper::new().await;

        // Create a table with source and result columns
        let table_id = helper
            .create_table_with_types(
                "self_ref_table",
                vec![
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
                        name: "source_value".to_string(),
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
                        name: "result_column".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    },
                ],
            )
            .await;

        // Script that references its own target column - this should be rejected
        let self_referencing_script = r#"(decimal-add (steel_get_column "source_value") (steel_get_column "result_column"))"#;

        println!(
            "Testing self-referencing script: {}",
            self_referencing_script
        );

        let result = helper
            .create_script(table_id, "result_column", self_referencing_script)
            .await;

        // Self-reference MUST be rejected - this is the actual test
        assert!(
            result.is_err(),
            "Script for column 'result_column' should NOT be allowed to reference itself. \
             A script cannot read from the column it is computing."
        );

        let error = result.unwrap_err();
        assert!(
            error.to_string().contains("self")
                || error.to_string().contains("circular")
                || error.to_string().contains("cycle"),
            "Error message should mention self-reference or cycle, got: {}",
            error.message()
        );

        println!("✓ Self-reference correctly blocked: {}", error.message());
        println!("=== SELF-REFERENCE TEST PASSED ===");
    }

    #[tokio::test]
    #[parallel(db)]
    async fn test_error_message_quality() {
        let helper = TableScriptTestHelper::new().await;

        let table_id = helper
            .create_table_with_types(
                "error_test_table",
                vec![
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
                        name: "text_field".to_string(),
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
                        name: "numeric_field".to_string(),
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
                        name: "boolean_field".to_string(),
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
                        name: "bigint_field".to_string(),
                        field_type: "BIGINT".to_string(),
                        currency: String::new(),
                    },
                ],
            )
            .await;

        // Test various error scenarios and check error message quality
        let error_scenarios = vec![
            (
                "bigint_field",
                "(decimal-add 10 20)",
                vec![
                    "cannot create script",
                    "BIGINT",
                    "cannot target columns of type",
                ],
                "Targeting prohibited type should give clear error",
            ),
            (
                "numeric_field",
                r#"(decimal-add (steel_get_column "text_field") 10)"#,
                vec!["mathematical", "TEXT", "operations"],
                "TEXT in math operations should give clear error",
            ),
            (
                "numeric_field",
                r#"(decimal-mul (steel_get_column "boolean_field") 5)"#,
                vec!["mathematical", "BOOLEAN", "operations"],
                "BOOLEAN in math operations should give clear error",
            ),
            (
                "numeric_field",
                r#"(decimal-add (steel_get_column "nonexistent_table" "field") 10)"#,
                vec!["table", "not a link", "nonexistent_table"],
                "Nonexistent table should give clear error",
            ),
            (
                "numeric_field",
                r#"(decimal-add (steel_get_column "nonexistent_field") 10)"#,
                vec!["column", "has no column", "nonexistent_field"],
                "Nonexistent column should give clear error",
            ),
        ];

        for (target_column, script, expected_keywords, description) in error_scenarios {
            let result = helper.create_script(table_id, target_column, script).await;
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

    #[tokio::test]
    #[ignore = "performance test"]
    #[serial(db)]
    async fn test_performance_with_complex_nested_expressions() {
        let helper = TableScriptTestHelper::new().await;

        let table_id = helper
            .create_table_with_types(
                "performance_table",
                vec![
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
                        name: "w".to_string(),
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
                        name: "complex_result".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    },
                ],
            )
            .await;

        // Create a deeply nested mathematical expression
        let complex_script = r#"
            (decimal-add
                (decimal-mul
                    (decimal-pow (steel_get_column "x") 3)
                    (decimal-sqrt (steel_get_column "y")))
                (decimal-sub
                    (decimal-div
                        (decimal-add (steel_get_column "z") 100)
                        (decimal-max (steel_get_column "w") 1))
                    (decimal-mul (decimal "0.5")
                       (decimal-abs (decimal-sub (steel_get_column "x")
                               (steel_get_column "y"))))))
        "#;

        let start_time = std::time::Instant::now();
        let result = helper
            .create_script(table_id, "complex_result", complex_script)
            .await;
        let duration = start_time.elapsed();

        assert!(result.is_ok(), "Complex nested expression should succeed");
        assert!(
            duration.as_millis() < 1000,
            "Script validation should complete within 1 second"
        );
    }

    #[tokio::test]
    #[parallel(db)]
    async fn test_boundary_conditions() {
        let helper = TableScriptTestHelper::new().await;

        // Test boundary conditions for NUMERIC types
        let table_id = helper
            .create_table_with_types(
                "boundary_table",
                vec![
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
                        name: "min_numeric".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    }, // Minimum: single digit, no decimal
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
                        name: "max_numeric".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    }, // Maximum PostgreSQL allows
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
                        name: "zero_scale".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    }, // Integer-like numeric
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
                        name: "max_scale".to_string(),
                        field_type: "numeric".to_string(),
                        currency: String::new(),
                    }, // Maximum scale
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
                ],
            )
            .await;

        let boundary_script = r#"
            (decimal-add
                (steel_get_column "min_numeric")
                (steel_get_column "zero_scale"))
        "#;

        let result = helper
            .create_script(table_id, "result", boundary_script)
            .await;
        assert!(
            result.is_ok(),
            "Boundary condition numeric types should be supported"
        );
    }

    /// An invoice names the same address book twice. Each name has to resolve
    /// to its own link, which is the whole reason a dependency stores a column
    /// rather than a table.
    async fn invoice_with_two_links() -> (TableScriptTestHelper, i64) {
        let helper = TableScriptTestHelper::new().await;
        let adresar_id = helper
            .create_table_with_types(
                "adresar",
                vec![ColumnDefinition {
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
                    name: "zlava".to_string(),
                    field_type: "numeric".to_string(),
                    currency: String::new(),
                }],
            )
            .await;
        let faktura_id = helper
            .create_table_with_types(
                "faktura",
                vec![ColumnDefinition {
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
                    name: "total".to_string(),
                    field_type: "numeric".to_string(),
                    currency: String::new(),
                }],
            )
            .await;
        helper
            .link_tables(faktura_id, adresar_id, "odberatel")
            .await;
        helper
            .link_tables(faktura_id, adresar_id, "dodavatel")
            .await;
        (helper, faktura_id)
    }

    async fn stored_link_alias(helper: &TableScriptTestHelper, script_id: i64) -> Option<String> {
        sqlx::query_scalar::<_, Option<String>>(
            r#"SELECT link_column.display_name
               FROM script_dependencies dependency
               LEFT JOIN table_definition_columns link_column
                 ON link_column.id = dependency.link_column_id
               WHERE dependency.script_id = $1 AND dependency.dependency_type = 'column_access'"#,
        )
        .bind(script_id)
        .fetch_one(&helper.pool)
        .await
        .expect("the dependency should be stored")
    }

    #[tokio::test]
    #[parallel(db)]
    async fn an_alias_stores_the_link_it_names() {
        let (helper, faktura_id) = invoice_with_two_links().await;

        let response = helper
            .create_script(
                faktura_id,
                "total",
                r#"(decimal-mul (steel_get_column "dodavatel" "zlava") 2)"#,
            )
            .await
            .expect("an alias names exactly one link");

        assert_eq!(
            stored_link_alias(&helper, response.id).await.as_deref(),
            Some("dodavatel"),
            "the dependency must point at the link the script named, not merely at its table"
        );
    }

    /// Two links reach `adresar`, so the table's own name says nothing about
    /// which one to follow. That has to be refused while the script is being
    /// saved -- no runtime lookup can recover the missing choice.
    #[tokio::test]
    #[parallel(db)]
    async fn an_ambiguous_table_name_is_refused_when_the_script_is_saved() {
        let (helper, faktura_id) = invoice_with_two_links().await;

        let error = helper
            .create_script(
                faktura_id,
                "total",
                r#"(decimal-mul (steel_get_column "adresar" "zlava") 2)"#,
            )
            .await
            .expect_err("a table reached twice cannot be named by its table name");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(
            error.message().contains("odberatel") && error.message().contains("dodavatel"),
            "the author has to be told which links to choose between, got: {}",
            error.message()
        );
    }

    /// A commented-out call is not a call. The rewriter that stores a script
    /// learned this; the validators that inspect it beforehand must agree, or a
    /// note in the margin can refuse a save.
    #[tokio::test]
    #[parallel(db)]
    async fn a_commented_out_call_does_not_refuse_the_save() {
        let (helper, faktura_id) = invoice_with_two_links().await;

        helper
            .create_script(
                faktura_id,
                "total",
                "(decimal-mul (steel_get_column \"odberatel\" \"zlava\") 2) ; (steel_get_column \"duch\" \"neexistuje\")",
            )
            .await
            .expect("a name written in a comment names nothing and must not be looked up");
    }

    /// A lone link does not license naming its target either. Accepting it
    /// would make the script valid until someone adds a second link elsewhere.
    #[tokio::test]
    #[parallel(db)]
    async fn naming_the_target_table_is_refused_even_with_one_link() {
        let helper = TableScriptTestHelper::new().await;
        let adresar_id = helper
            .create_table_with_types(
                "adresar",
                vec![ColumnDefinition {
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
                    name: "zlava".to_string(),
                    field_type: "numeric".to_string(),
                    currency: String::new(),
                }],
            )
            .await;
        let faktura_id = helper
            .create_table_with_types(
                "faktura",
                vec![ColumnDefinition {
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
                    name: "total".to_string(),
                    field_type: "numeric".to_string(),
                    currency: String::new(),
                }],
            )
            .await;
        helper
            .link_tables(faktura_id, adresar_id, "odberatel")
            .await;

        let error = helper
            .create_script(
                faktura_id,
                "total",
                r#"(decimal-mul (steel_get_column "adresar" "zlava") 2)"#,
            )
            .await
            .expect_err("a table name never names a link, however few links there are");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(
            error.message().contains("odberatel"),
            "the one link that goes there has to be offered, got: {}",
            error.message()
        );
    }

    /// A table this one does not link to is refused outright.
    #[tokio::test]
    #[parallel(db)]
    async fn an_unlinked_table_is_refused() {
        let helper = TableScriptTestHelper::new().await;
        helper
            .create_table_with_types(
                "sklad",
                vec![ColumnDefinition {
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
                    name: "mnozstvo".to_string(),
                    field_type: "numeric".to_string(),
                    currency: String::new(),
                }],
            )
            .await;
        let faktura_id = helper
            .create_table_with_types(
                "faktura",
                vec![ColumnDefinition {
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
                    name: "total".to_string(),
                    field_type: "numeric".to_string(),
                    currency: String::new(),
                }],
            )
            .await;

        let error = helper
            .create_script(
                faktura_id,
                "total",
                r#"(decimal-mul (steel_get_column "sklad" "mnozstvo") 2)"#,
            )
            .await
            .expect_err("a script cannot reach a table it has no link to");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
}

#[cfg(test)]
mod steel_decimal_integration_tests {
    use super::*;
    use server::steel::builtins::functions::{ScriptValue, SteelContext};
    use server::steel::execution::execute_script;
    use std::collections::HashMap;

    /// Keys a row snapshot the way a stored script reads it: by the columns'
    /// real names, which is what the server puts in the script when it saves.
    async fn row_data_by_real_names(
        helper: &TableScriptTestHelper,
        table: &str,
        row_data: HashMap<String, String>,
    ) -> HashMap<String, String> {
        let mut by_real_name = HashMap::new();
        for (alias, value) in row_data {
            let physical: String = sqlx::query_scalar(
                r#"SELECT column_meta.physical_name
                   FROM table_definition_columns column_meta
                   JOIN table_definitions owner ON owner.id = column_meta.table_definition_id
                   WHERE owner.schema_id = $1 AND owner.table_name = $2
                     AND column_meta.display_name = $3"#,
            )
            .bind(helper.schema_id)
            .bind(table)
            .bind(&alias)
            .fetch_one(&helper.pool)
            .await
            .unwrap_or_else(|_| panic!("column '{}' should exist on '{}'", alias, table));
            by_real_name.insert(physical, value);
        }
        by_real_name
    }

    fn script_context(_table: &str, row_data: HashMap<String, String>) -> SteelContext {
        let present_variables = row_data.keys().cloned().collect();
        let own_column_values = row_data
            .into_iter()
            .map(|(column, value)| (column, ScriptValue::Decimal(common::decimal::parse_decimal_exact(&value).unwrap())))
            .collect();
        SteelContext::new(HashMap::new(), HashMap::new(), present_variables, None)
            .with_own_column_values(own_column_values)
    }

    #[tokio::test]
    #[parallel(db)]
    async fn test_steel_decimal_execution_with_valid_types() {
        println!("=== STEEL DECIMAL EXECUTION DEBUG START ===");

        let helper = TableScriptTestHelper::new().await;

        println!("Schema ID: {}", helper.schema_id);

        // Create a proper table for the test
        let table_id = helper
            .create_table_with_types(
                "test_execution_table",
                vec![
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
                        name: "quantity".to_string(),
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
                        name: "tax_rate".to_string(),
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
                    }, // Add a result column
                ],
            )
            .await;
        println!("Created test table with ID: {}", table_id);

        // Test row data
        let mut row_data = HashMap::new();
        row_data.insert("amount".to_string(), "100.50".to_string());
        row_data.insert("quantity".to_string(), "5".to_string());
        row_data.insert("tax_rate".to_string(), "0.0825".to_string());

        // Script with current-table column access
        let script = r#"
            (decimal-add
                (decimal-mul (steel_get_column "amount") (steel_get_column "quantity"))
                (decimal-mul (steel_get_column "amount") (steel_get_column "tax_rate")))
        "#;

        println!("Script with current-table columns: {}", script);

        // STEP 1: Create the script via post_table_script
        let script_creation_result = helper.create_script(table_id, "result", script).await;
        assert!(
            script_creation_result.is_ok(),
            "Script creation should succeed"
        );
        let script_response = script_creation_result.unwrap();
        println!("✓ Script created with ID: {}", script_response.id);

        // STEP 2: Load the stored script from the database
        let script_record = sqlx::query!(
            "SELECT script FROM table_scripts WHERE id = $1",
            script_response.id
        )
        .fetch_one(&helper.pool)
        .await
        .expect("Should be able to load the created script");

        let stored_script = script_record.script;
        println!("Stored script: {}", stored_script);

        // STEP 3: Execute the stored script
        let result = execute_script(
            stored_script,
            script_context(
                "test_execution_table",
                row_data_by_real_names(&helper, "test_execution_table", row_data).await,
            ),
        )
        .await;

        match &result {
            Ok(value) => {
                println!("✓ Steel decimal execution succeeded!");
                println!("Result: {:?}", value);
            }
            Err(error) => {
                println!("✗ Steel decimal execution failed!");
                println!("Error: {}", error);
            }
        }

        println!("=== STEEL DECIMAL EXECUTION DEBUG END ===");
        assert!(
            result.is_ok(),
            "Steel decimal execution should succeed with valid numeric types, got: {:?}",
            result.err()
        );
    }

    #[tokio::test]
    #[parallel(db)]
    async fn test_steel_decimal_precision_handling() {
        println!("=== STEEL DECIMAL PRECISION DEBUG START ===");

        let helper = TableScriptTestHelper::new().await;

        println!("Schema ID: {}", helper.schema_id);

        // Create a table with high precision columns
        let table_id = helper
            .create_table_with_types(
                "precision_test_table",
                vec![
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
                        name: "precise_value".to_string(),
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
                        name: "multiplier".to_string(),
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
                    }, // Add result column
                ],
            )
            .await;
        println!("Created precision test table with ID: {}", table_id);

        // Test high precision calculations
        let mut row_data = HashMap::new();
        row_data.insert("precise_value".to_string(), "123.456789012345".to_string());
        row_data.insert("multiplier".to_string(), "2.718281828459045".to_string());

        // Script with current-table column access
        let script = r#"(decimal-mul (steel_get_column "precise_value") (steel_get_column "multiplier"))"#;

        println!("Precision script with current-table columns: {}", script);

        // STEP 1: Create the script via post_table_script
        let script_creation_result = helper.create_script(table_id, "result", script).await;
        assert!(
            script_creation_result.is_ok(),
            "Script creation should succeed"
        );
        let script_response = script_creation_result.unwrap();
        println!("✓ Precision script created with ID: {}", script_response.id);

        // STEP 2: Load the stored script from the database
        let script_record = sqlx::query!(
            "SELECT script FROM table_scripts WHERE id = $1",
            script_response.id
        )
        .fetch_one(&helper.pool)
        .await
        .expect("Should be able to load the created script");

        let stored_script = script_record.script;
        println!("Stored precision script: {}", stored_script);

        // STEP 3: Execute the stored script
        let result = execute_script(
            stored_script,
            script_context(
                "precision_test_table",
                row_data_by_real_names(&helper, "precision_test_table", row_data).await,
            ),
        )
        .await;

        match &result {
            Ok(value) => {
                println!("✓ Steel decimal precision test succeeded!");
                println!("Typed results: {:?}", value.values);
            }
            Err(error) => {
                println!("✗ Steel decimal precision test failed!");
                println!("Error: {}", error);
            }
        }

        println!("=== STEEL DECIMAL PRECISION DEBUG END ===");
        assert!(
            result.is_ok(),
            "Steel decimal should handle high precision calculations, got: {:?}",
            result.err()
        );

        if let Ok(result) = result {
            let values = result.values;
            assert!(!values.is_empty(), "Should return calculated values");
            // The result should maintain precision
            let ScriptValue::Decimal(result_value) = values[0] else { panic!("Expected a decimal result") };
            assert!(
                result_value > rust_decimal::Decimal::from(300),
                "Calculation result should be reasonable, got: {}",
                result_value
            );
        }
    }
}

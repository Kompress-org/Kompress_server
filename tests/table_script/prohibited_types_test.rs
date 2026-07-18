// tests/table_script/prohibited_types_test.rs

use crate::common::setup_isolated_db;
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::table_script::PostTableScriptRequest;
use server::table_script::handlers::post_table_script::post_table_script;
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

/// Helper function to create a table link (for cross-table references)
async fn create_table_link(
    pool: &PgPool,
    source_table_id: i64,
    linked_table_id: i64,
    is_required: bool,
) {
    sqlx::query!(
        r#"INSERT INTO table_definition_links (source_table_id, linked_table_id, is_required)
           VALUES ($1, $2, $3)
           ON CONFLICT (source_table_id, linked_table_id) DO NOTHING"#,
        source_table_id,
        linked_table_id,
        is_required
    )
    .execute(pool)
    .await
    .expect("Failed to create table link");
}

/// Helper function to get default schema ID
async fn get_default_schema_id(pool: &PgPool) -> i64 {
    sqlx::query_scalar!("SELECT id FROM schemas WHERE name = 'default'")
        .fetch_one(pool)
        .await
        .expect("Failed to get default schema ID")
}

#[tokio::test]
#[parallel(db)]
async fn test_reject_bigint_target_column() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create a table with a BIGINT column
    let table_id = create_test_table(
        &pool,
        schema_id,
        "bigint_table",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "name".to_string(),
                field_type: "TEXT".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "big_number".to_string(),
                field_type: "BIGINT".to_string(),
            },
        ],
    )
    .await;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "big_number".to_string(), // This is BIGINT
        script: r#"(+ "10" "20")"#.to_string(),
        description: "Test script".to_string(),
    };

    let result = post_table_script(&pool, request).await;

    // Should fail with prohibited type error
    assert!(result.is_err());
    let error_msg = result.unwrap_err().to_string();
    assert!(
        error_msg.contains("prohibited type") || error_msg.contains("BIGINT"),
        "Error should mention prohibited type or BIGINT: {}",
        error_msg
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_reject_date_target_column() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create a table with a DATE column
    let table_id = create_test_table(
        &pool,
        schema_id,
        "date_table",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "name".to_string(),
                field_type: "TEXT".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "event_date".to_string(),
                field_type: "DATE".to_string(),
            },
        ],
    )
    .await;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "event_date".to_string(), // This is DATE
        script: r#"(+ "10" "20")"#.to_string(),
        description: "Test script".to_string(),
    };

    let result = post_table_script(&pool, request).await;

    // Should fail with prohibited type error
    assert!(result.is_err());
    let error_msg = result.unwrap_err().to_string();
    assert!(
        error_msg.contains("prohibited type") || error_msg.contains("DATE"),
        "Error should mention prohibited type or DATE: {}",
        error_msg
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_reject_timestamptz_target_column() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create a table with a TIMESTAMPTZ column
    let table_id = create_test_table(
        &pool,
        schema_id,
        "timestamp_table",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "name".to_string(),
                field_type: "TEXT".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "created_time".to_string(),
                field_type: "TIMESTAMPTZ".to_string(),
            },
        ],
    )
    .await;

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "created_time".to_string(), // This is TIMESTAMPTZ
        script: r#"(+ "10" "20")"#.to_string(),
        description: "Test script".to_string(),
    };

    let result = post_table_script(&pool, request).await;

    // Should fail with prohibited type error
    assert!(result.is_err());
    let error_msg = result.unwrap_err().to_string();
    assert!(
        error_msg.contains("prohibited type") || error_msg.contains("TIMESTAMPTZ"),
        "Error should mention prohibited type or TIMESTAMPTZ: {}",
        error_msg
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_reject_text_in_mathematical_operations() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create a table with TEXT and NUMERIC columns
    let table_id = create_test_table(
        &pool,
        schema_id,
        "text_math_table",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "description".to_string(),
                field_type: "TEXT".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "amount".to_string(),
                field_type: "NUMERIC(10, 2)".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "result".to_string(),
                field_type: "NUMERIC(10, 2)".to_string(),
            },
        ],
    )
    .await;

    // No self-link needed - self-references are automatically allowed

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: r#"(+ (steel_get_column "text_math_table" "description") "10")"#.to_string(),
        description: "Script that tries to use TEXT in math".to_string(),
    };

    let result = post_table_script(&pool, request).await;

    // Should fail because script uses TEXT in mathematical operation
    assert!(result.is_err());
    let error_msg = result.unwrap_err().to_string();
    assert!(
        error_msg.contains("mathematical operations") || error_msg.contains("TEXT"),
        "Error should mention mathematical operations or TEXT: {}",
        error_msg
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_reject_boolean_in_mathematical_operations() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create a table with BOOLEAN and NUMERIC columns
    let table_id = create_test_table(
        &pool,
        schema_id,
        "boolean_math_table",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "is_active".to_string(),
                field_type: "BOOLEAN".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "amount".to_string(),
                field_type: "NUMERIC(10, 2)".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "result".to_string(),
                field_type: "NUMERIC(10, 2)".to_string(),
            },
        ],
    )
    .await;

    // No self-link needed - self-references are automatically allowed

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: r#"(* (steel_get_column "boolean_math_table" "is_active") "5")"#.to_string(),
        description: "Script that tries to use BOOLEAN in math".to_string(),
    };

    let result = post_table_script(&pool, request).await;

    // Should fail because script uses BOOLEAN in mathematical operation
    assert!(result.is_err());
    let error_msg = result.unwrap_err().to_string();
    assert!(
        error_msg.contains("mathematical operations") || error_msg.contains("BOOLEAN"),
        "Error should mention mathematical operations or BOOLEAN: {}",
        error_msg
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_reject_bigint_in_mathematical_operations() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create a table with BIGINT and NUMERIC columns
    let table_id = create_test_table(
        &pool,
        schema_id,
        "bigint_math_table",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "big_value".to_string(),
                field_type: "BIGINT".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "result".to_string(),
                field_type: "NUMERIC(10, 2)".to_string(),
            },
        ],
    )
    .await;

    // No self-link needed - self-references are automatically allowed

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "result".to_string(),
        script: r#"(/ (steel_get_column "bigint_math_table" "big_value") "2")"#.to_string(),
        description: "Script that tries to use BIGINT in math".to_string(),
    };

    let result = post_table_script(&pool, request).await;

    // Should fail because script uses BIGINT in mathematical operation
    assert!(result.is_err());
    let error_msg = result.unwrap_err().to_string();
    assert!(
        error_msg.contains("mathematical operations") || error_msg.contains("BIGINT"),
        "Error should mention mathematical operations or BIGINT: {}",
        error_msg
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_allow_valid_script_with_allowed_types() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create a table with allowed column types
    let table_id = create_test_table(
        &pool,
        schema_id,
        "allowed_types_table",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "name".to_string(),
                field_type: "TEXT".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "count".to_string(),
                field_type: "INTEGER".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "amount".to_string(),
                field_type: "NUMERIC(10, 2)".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "computed_value".to_string(),
                field_type: "TEXT".to_string(),
            },
        ],
    )
    .await;

    // No self-link needed - self-references are automatically allowed

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "computed_value".to_string(), // This is TEXT (allowed as target)
        script: r#"(steel_get_column "allowed_types_table" "name")"#.to_string(),
        description: "Valid script using allowed types".to_string(),
    };

    let result = post_table_script(&pool, request).await;

    // Should succeed
    assert!(
        result.is_ok(),
        "Valid script with allowed types should succeed"
    );
    let response = result.unwrap();
    assert!(response.id > 0);
}

#[tokio::test]
#[parallel(db)]
async fn test_allow_integer_and_numeric_in_math_operations() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create a table with allowed mathematical types
    let table_id = create_test_table(
        &pool,
        schema_id,
        "math_allowed_table",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "quantity".to_string(),
                field_type: "INTEGER".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "price".to_string(),
                field_type: "NUMERIC(10, 2)".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "total".to_string(),
                field_type: "NUMERIC(12, 2)".to_string(),
            },
        ],
    )
    .await;

    println!("Created table with ID: {}", table_id);
    println!("Schema ID: {}", schema_id);

    // Verify the table exists
    let table_check = sqlx::query!(
        "SELECT table_name FROM table_definitions WHERE id = $1",
        table_id
    )
    .fetch_one(&pool)
    .await;

    println!("Table verification: {:?}", table_check);

    let request = PostTableScriptRequest {
        table_definition_id: table_id,
        target_column: "total".to_string(),
        script: r#"(* (steel_get_column "math_allowed_table" "quantity")
                      (steel_get_column "math_allowed_table" "price"))"#
            .to_string(),
        description: "Valid mathematical operation with INTEGER and NUMERIC".to_string(),
    };

    println!("About to call post_table_script");
    let result = post_table_script(&pool, request).await;

    // SHOW THE ACTUAL ERROR
    if let Err(e) = &result {
        println!("ERROR: {}", e);
        println!("ERROR DEBUG: {:?}", e);
    }

    assert!(
        result.is_ok(),
        "Mathematical operations with INTEGER and NUMERIC should succeed"
    );
    let response = result.unwrap();
    assert!(response.id > 0);
}

#[tokio::test]
#[parallel(db)]
async fn test_script_without_table_links_should_fail() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create two separate tables
    let table_a_id = create_test_table(
        &pool,
        schema_id,
        "table_a",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "value_a".to_string(),
                field_type: "INTEGER".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "result".to_string(),
                field_type: "INTEGER".to_string(),
            },
        ],
    )
    .await;

    let _table_b_id = create_test_table(
        &pool,
        schema_id,
        "table_b",
        vec![ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "value_b".to_string(),
            field_type: "INTEGER".to_string(),
        }],
    )
    .await;

    // DON'T create a link between the tables

    let request = PostTableScriptRequest {
        table_definition_id: table_a_id,
        target_column: "result".to_string(),
        script: r#"(+ (steel_get_column "table_b" "value_b") "10")"#.to_string(),
        description: "Script trying to access unlinked table".to_string(),
    };

    let result = post_table_script(&pool, request).await;

    // Should fail because tables aren't linked
    assert!(result.is_err(), "Should fail when tables aren't linked");
    let error_msg = result.unwrap_err().to_string();
    assert!(
        error_msg.contains("not linked") || error_msg.contains("link"),
        "Error should mention table linking requirement: {}",
        error_msg
    );
}

#[tokio::test]
#[parallel(db)]
async fn test_script_with_table_links_should_succeed() {
    let pool = setup_isolated_db().await;
    let schema_id = get_default_schema_id(&pool).await;

    // Create two separate tables
    let table_a_id = create_test_table(
        &pool,
        schema_id,
        "linked_table_a",
        vec![
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "value_a".to_string(),
                field_type: "INTEGER".to_string(),
            },
            ColumnDefinition {
                rounding: 0,
                recompute_on_dependency_change: false,
                name: "result".to_string(),
                field_type: "INTEGER".to_string(),
            },
        ],
    )
    .await;

    let table_b_id = create_test_table(
        &pool,
        schema_id,
        "linked_table_b",
        vec![ColumnDefinition {
            rounding: 0,
            recompute_on_dependency_change: false,
            name: "value_b".to_string(),
            field_type: "INTEGER".to_string(),
        }],
    )
    .await;

    // Create a link between the tables (table_a can access table_b)
    create_table_link(&pool, table_a_id, table_b_id, false).await;

    let request = PostTableScriptRequest {
        table_definition_id: table_a_id,
        target_column: "result".to_string(),
        script: r#"(+ (steel_get_column "linked_table_b" "value_b") "10")"#.to_string(),
        description: "Script accessing properly linked table".to_string(),
    };

    let result = post_table_script(&pool, request).await;

    // Should succeed because tables are properly linked
    assert!(
        result.is_ok(),
        "Should succeed when tables are properly linked"
    );
    let response = result.unwrap();
    assert!(response.id > 0);
}

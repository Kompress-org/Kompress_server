use server::db::DatabaseContext;
// tests/table_definition/post_table_definition_test.rs

// Keep all your normal use statements
use crate::common::{
    resolve_db_column_name, setup_isolated_db, test_profile_name, unique_profile_name,
};
use common::proto::kompress::table_definition::{
    ColumnDefinition, CreateCustomExchangeRatesTableRequest, PostTableDefinitionRequest,
};
use rand::RngExt;
use rand::distr::Alphanumeric;
use rstest::{fixture, rstest};
use server::table_definition::{create_custom_exchange_rates_table, post_table_definition};
use sqlx::Row;
use tonic::Code;

// ========= Fixtures for THIS FILE ONLY =========

#[fixture]
async fn pool() -> DatabaseContext {
    setup_isolated_db().await
}

#[fixture]
async fn closed_pool(#[future] pool: DatabaseContext) -> DatabaseContext {
    let pool = pool.await;
    pool.close().await;
    pool
}

/// This fixture now works perfectly and is also isolated,
/// because it depends on the `pool` fixture above. No changes needed here!
#[fixture]
async fn pool_with_preexisting_table(#[future] pool: DatabaseContext) -> DatabaseContext {
    let pool = pool.await;
    let create_customers_req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "customers".into(),
        columns: vec![ColumnDefinition {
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
            name: "customer_name".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        unique_groups: Vec::new(),
        indexes: vec!["customer_name".into()],
        row_display_columns: vec!["customer_name".to_string()],
    };
    post_table_definition(&pool, create_customers_req)
        .await
        .expect("Failed to create pre-requisite 'customers' table");
    pool
}

// ========= Helper Functions =========

/// Checks the PostgreSQL information_schema to verify a table and its columns exist.
async fn assert_table_structure_is_correct(
    pool: &DatabaseContext,
    schema_name: &str, // ADD: schema parameter
    table_name: &str,
    expected_cols: &[(&str, &str)],
) {
    let table_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (
            SELECT FROM information_schema.tables
            WHERE table_schema = $1 AND table_name = $2
        )",
    )
    .bind(schema_name) // CHANGE: use dynamic schema instead of 'gen'
    .bind(table_name)
    .fetch_one(pool)
    .await
    .unwrap();

    assert!(
        table_exists,
        "Table '{}.{}' was not created",
        schema_name, table_name
    ); // CHANGE: dynamic schema in error message

    for (col_name, col_type) in expected_cols {
        let db_col_name = resolve_db_column_name(pool, schema_name, table_name, col_name).await;
        let record = sqlx::query(
            "SELECT data_type FROM information_schema.columns
             WHERE table_schema = $1 AND table_name = $2 AND column_name = $3",
        )
        .bind(schema_name) // CHANGE: use dynamic schema instead of 'gen'
        .bind(table_name)
        .bind(&db_col_name)
        .fetch_optional(pool)
        .await
        .unwrap();

        let found_type = record
            .unwrap_or_else(|| {
                panic!(
                    "Column '{}' (physical '{}') not found in table '{}.{}'",
                    col_name, db_col_name, schema_name, table_name
                )
            })
            .get::<String, _>("data_type"); // CHANGE: dynamic schema in error message

        // Handle type mappings, e.g., TEXT -> character varying, NUMERIC -> numeric
        let normalized_found_type = found_type.to_lowercase();
        let normalized_expected_type = col_type.to_lowercase();

        assert!(
            normalized_found_type.contains(&normalized_expected_type),
            "Column '{}' has wrong type. Expected: {}, Found: {}",
            col_name,
            col_type,
            found_type
        );
    }
}

/// Foreign keys as PostgreSQL holds them: constraint, column and referenced table.
async fn foreign_keys(
    pool: &DatabaseContext,
    schema_name: &str,
    table_name: &str,
) -> Vec<(String, String, String)> {
    sqlx::query_as(
        r#"SELECT key.conname::text, attribute.attname::text, target_schema.nspname || '.' || target.relname
           FROM pg_constraint key
           JOIN pg_class source ON source.oid = key.conrelid
           JOIN pg_namespace source_schema ON source_schema.oid = source.relnamespace
           JOIN pg_class target ON target.oid = key.confrelid
           JOIN pg_namespace target_schema ON target_schema.oid = target.relnamespace
           JOIN pg_attribute attribute ON attribute.attrelid = key.conrelid
             AND attribute.attnum = key.conkey[1]
           WHERE key.contype = 'f' AND source_schema.nspname = $1 AND source.relname = $2
           ORDER BY key.conname"#,
    )
    .bind(schema_name)
    .bind(table_name)
    .fetch_all(pool)
    .await
    .unwrap()
}

fn foreign_key(physical: &str, schema_name: &str, target: &str) -> (String, String, String) {
    (format!("fk_{physical}"), physical.into(), format!("{schema_name}.{target}"))
}

async fn index_names(pool: &DatabaseContext, schema_name: &str, table_name: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT indexname::text FROM pg_indexes WHERE schemaname = $1 AND tablename = $2")
        .bind(schema_name)
        .bind(table_name)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn accounting_system_table_count(pool: &DatabaseContext, profile_name: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1
             AND definition.table_kind <> 'dynamic'
             AND definition.table_name IN (
                 'journal_books', 'journal_lines',
                 'custom_rates', 'ledger_accounts'
             )"#,
    )
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn quantity_ledger_table_count(pool: &DatabaseContext, profile_name: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1
             AND definition.table_kind <> 'dynamic'
             AND definition.table_name = 'quantity_ledger'"#,
    )
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn assert_table_does_not_exist(pool: &DatabaseContext, schema_name: &str, table_name: &str) {
    let table_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (
            SELECT FROM information_schema.tables
            WHERE table_schema = $1 AND table_name = $2
        )",
    )
    .bind(schema_name)
    .bind(table_name)
    .fetch_one(pool)
    .await
    .unwrap();

    assert!(
        !table_exists,
        "Table '{}.{}' should not have been created",
        schema_name, table_name
    );
}

// ========= Tests =========

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_success(#[future] pool: DatabaseContext) {
    // Arrange
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "invoices".into(),
        columns: vec![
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
                name: "invoice_number".into(),
                field_type: "text".into(),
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
                name: "amount".into(),
                field_type: "numeric".into(),
                currency: String::new(),
            },
        ],
        unique_groups: Vec::new(),
        indexes: vec!["invoice_number".into()],
        row_display_columns: vec!["invoice_number".to_string()],
    };

    // Act
    post_table_definition(&pool, request).await.unwrap();

    // Assert
    let profile_name = test_profile_name(&pool).await;
    assert_table_structure_is_correct(&pool, &profile_name, "invoices", &[("invoice_number", "text")]).await;
    // The index is named after the column's physical name, so renaming the
    // `invoice_number` alias later leaves the index alone.
    assert!(index_names(&pool, &profile_name, "invoices").await.contains(&"idx_invoices_1".into()));

    let row_display_columns: Vec<String> = sqlx::query_scalar(
        r#"
        SELECT td.row_display_columns
        FROM table_definitions td
        JOIN schemas s ON s.id = td.schema_id
        WHERE s.name = $1 AND td.table_name = $2
        "#,
    )
    .bind(test_profile_name(&pool).await)
    .bind("invoices")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row_display_columns, ["invoice_number"]);

    // Verify actual DB state - FIXED: Added schema parameter
    assert_table_structure_is_correct(
        &pool,
        &test_profile_name(&pool).await, // Schema name parameter
        "invoices",
        &[
            ("id", "bigint"),
            ("deleted", "boolean"),
            ("invoice_number", "text"),
            ("amount", "numeric"),
            ("created_at", "timestamp with time zone"),
        ],
    )
    .await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_create_table_with_link(#[future] pool_with_preexisting_table: DatabaseContext) {
    // Arrange
    let pool = pool_with_preexisting_table.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "orders".into(),
        columns: vec![ColumnDefinition {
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
            name: "customers".into(),
            field_type: "link(customers)".into(),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        }],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: Vec::new(),
    };

    // Act
    post_table_definition(&pool, request).await.unwrap();

    // Assert
    let profile_name = test_profile_name(&pool).await;
    assert!(
        foreign_keys(&pool, &profile_name, "orders")
            .await
            .contains(&foreign_key("1", &profile_name, "customers"))
    );
    assert!(index_names(&pool, &profile_name, "orders").await.contains(&"idx_orders_1_fk".into()));

    // Verify actual DB state - FIXED: Added schema parameter
    assert_table_structure_is_correct(
        &pool,
        &test_profile_name(&pool).await, // Schema name parameter
        "orders",
        &[("1", "bigint")],
    )
    .await;
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_duplicate_table_name(#[future] pool: DatabaseContext) {
    // Arrange
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "reused_name".into(),
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    // Create it once
    post_table_definition(&pool, request.clone()).await.unwrap();

    // Act: Try to create it again with different display casing.
    let result = post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            table_name: "Reused_Name".into(),
            ..request
        },
    )
    .await;

    // Assert
    let err = result.unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
    assert_eq!(err.message(), "Table already exists in this profile");
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_invalid_table_name(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let mut request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "deleted".into(), // Reserved: a system column name
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, request.clone()).await;
    assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);

    request.table_name = "row_revision".into(); // Also a system column name
    let result = post_table_definition(&pool, request.clone()).await;
    assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_invalid_column_type(#[future] pool: DatabaseContext) {
    // Arrange
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "bad_col_type".into(),
        columns: vec![ColumnDefinition {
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
            name: "some_col".into(),
            field_type: "super_string_9000".into(), // Invalid type
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    // Act
    let result = post_table_definition(&pool, request).await;

    // Assert
    let err = result.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("Invalid field type"));
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_index_for_nonexistent_column(#[future] pool: DatabaseContext) {
    // Arrange
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "bad_index".into(),
        columns: vec![ColumnDefinition {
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
            name: "real_column".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        indexes: vec!["fake_column".into()], // Index on a column not in the list
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err());
    if let Err(err) = result {
        assert!(
            err.message()
                .contains("Index column 'fake_column' not found")
        );
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_link_to_nonexistent_table(#[future] pool: DatabaseContext) {
    // Arrange
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "bad_link".into(),
        columns: vec![ColumnDefinition {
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
            name: "missing".into(),
            field_type: "link(i_do_not_exist)".into(),
            rounding: 0,
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    // Act
    let result = post_table_definition(&pool, request).await;

    // Assert
    let err = result.unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert!(
        err.message()
            .contains("Linked table i_do_not_exist not found")
    );
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_database_error_on_closed_pool(#[future] closed_pool: DatabaseContext) {
    // Arrange
    let pool = closed_pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: unique_profile_name(),
        table_name: "wont_be_created".into(),
        row_display_columns: Vec::new(),
        ..Default::default()
    };

    // Act
    let result = post_table_definition(&pool, request).await;

    // Assert
    assert_eq!(result.unwrap_err().code(), Code::Internal);
}

// Invalid visible aliases are rejected independently of SQL identifier syntax.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_invalid_column_names(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let bad_names = vec!["", " col", "col ", "col\nname", "🙂"];
    for name in bad_names {
        let request = PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: test_profile_name(&pool).await,
            table_name: "tbl_invalid_cols".into(),
            columns: vec![ColumnDefinition {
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
                name: name.into(),
                field_type: "text".into(),
                currency: String::new(),
            }],
            row_display_columns: Vec::new(),
            ..Default::default()
        };
        let err = post_table_definition(&pool, request).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{}", name);
    }
}

// Tests that a user‐supplied column ending in "_id" is rejected
// to avoid collision with system‐generated FKs.
#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_fail_on_system_column_name(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "valid_table".into(), // FIXED: Use valid table name
        columns: vec![ColumnDefinition { link_conditions: Vec::new(), link_mode: 0, unique: false,
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
            required: false,
            quantity_ledger: false,
            boolean_ledger: 0,
            rounding: 0,
            name: "id".into(), // A system column name, unlike a plain `_id` suffix
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err());
    if let Err(status) = result {
        assert!(
            status
                .message()
                .contains("Column alias cannot be a system column name")
        );
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn accounting_table_rejects_user_account_column(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: "ecb".into(),
        foreign_currencies: Vec::new(),
        generated_aliases: Vec::new(),
        global: false,
        accounting_currency: "EUR".into(),
        profile_name: test_profile_name(&pool).await,
        table_name: "account_alias_collision".into(),
        columns: vec![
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
                name: "accounting".into(),
                field_type: "accounting".into(),
                currency: "EUR".into(),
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
                name: "account".into(),
                field_type: "text".into(),
                currency: String::new(),
            },
        ],
        unique_groups: Vec::new(),
        indexes: vec![],
        row_display_columns: vec![],
    };

    let error = post_table_definition(&pool, request).await.unwrap_err();

    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "Column 'account' conflicts with a column generated for ACCOUNTING"
    );
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_invalid_characters_are_rejected(#[future] pool: DatabaseContext) {
    // RENAMED: was test_name_sanitization
    let pool = pool.await;
    let req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "My-Table!".into(), // Invalid characters
        columns: vec![ColumnDefinition {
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
            name: "col".into(),
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    // CHANGED: Now expects error instead of sanitization
    let result = post_table_definition(&pool, req).await;
    assert!(result.is_err());
    if let Err(status) = result {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(
            status
                .message()
                .contains("Table name contains invalid characters")
        );
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_unicode_characters_are_rejected(#[future] pool: DatabaseContext) {
    // RENAMED: was test_sanitization_of_unicode_and_special_chars
    let pool = pool.await;
    let request = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "produits_😂".into(), // Invalid unicode
        columns: vec![ColumnDefinition {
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
            name: "col_normal".into(), // Valid name
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    // CHANGED: Now expects error instead of sanitization
    let result = post_table_definition(&pool, request).await;
    assert!(result.is_err());
    if let Err(status) = result {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(
            status
                .message()
                .contains("Table name contains invalid characters")
        );
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn test_sql_injection_attempts_are_rejected(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let req = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        global: false,
        accounting_currency: String::new(),
        profile_name: test_profile_name(&pool).await,
        table_name: "users; DROP TABLE users;".into(), // SQL injection attempt
        columns: vec![ColumnDefinition {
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
            name: "col_normal".into(), // Valid name
            field_type: "text".into(),
            currency: String::new(),
        }],
        row_display_columns: Vec::new(),
        ..Default::default()
    };
    // CHANGED: Now expects error instead of sanitization
    let result = post_table_definition(&pool, req).await;
    assert!(result.is_err());
    if let Err(status) = result {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(
            status
                .message()
                .contains("Table name contains invalid characters")
        );
    }
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn concurrent_local_and_global_creation_cannot_claim_the_same_name(
    #[future] pool: DatabaseContext,
) {
    let pool = pool.await;
    let profile_name = test_profile_name(&pool).await;
    let table_name = format!(
        "scope_lock_{}",
        rand::rng()
            .sample_iter(&Alphanumeric)
            .take(8)
            .map(char::from)
            .collect::<String>()
            .to_lowercase(),
    );
    let column = ColumnDefinition {
        name: "name".to_string(),
        field_type: "text".to_string(),
        ..Default::default()
    };
    let local = PostTableDefinitionRequest {
        rate_source_id: String::new(),
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        columns: vec![column.clone()],
        accounting_currency: String::new(),
        ..Default::default()
    };
    let global = PostTableDefinitionRequest {
        profile_name,
        table_name,
        columns: vec![column],
        global: true,
        ..Default::default()
    };

    let (local_result, global_result) = tokio::join!(
        post_table_definition(&pool, local),
        post_table_definition(&pool, global),
    );

    assert_ne!(local_result.is_ok(), global_result.is_ok());
    let rejected = local_result.err().or_else(|| global_result.err()).unwrap();
    assert_eq!(rejected.code(), Code::AlreadyExists);
}

#[rstest]
#[tokio::test]
#[parallel(db)]
async fn accounting_system_tables_are_registered_on_activation(#[future] pool: DatabaseContext) {
    let pool = pool.await;
    let profile_name = unique_profile_name();
    let unconfigured_profile_error = create_custom_exchange_rates_table(
        &pool,
        CreateCustomExchangeRatesTableRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(unconfigured_profile_error.code(), Code::FailedPrecondition);
    assert!(
        unconfigured_profile_error
            .message()
            .contains("exchange_rates")
    );
    let profile_exists =
        sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
            .bind(&profile_name)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        !profile_exists,
        "rejected custom-rate creation must not create a profile"
    );

    crate::common::enable_profile_modules(&pool, &profile_name, &["accounting", "exchange_rates"])
        .await;
    assert_eq!(accounting_system_table_count(&pool, &profile_name).await, 4);
    assert_eq!(quantity_ledger_table_count(&pool, &profile_name).await, 1);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: "ecb".into(),
            profile_name: profile_name.clone(),
            table_name: "ordinary_rows".into(),
            accounting_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(accounting_system_table_count(&pool, &profile_name).await, 4);
    assert_eq!(quantity_ledger_table_count(&pool, &profile_name).await, 1);

    let accounting_error = post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "posting_rows".into(),
            columns: vec![ColumnDefinition {
                name: "accounting".into(),
                field_type: "accounting".into(),
                currency: "EUR".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(accounting_error.code(), Code::FailedPrecondition);
    assert_eq!(accounting_system_table_count(&pool, &profile_name).await, 4);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
            columns: vec![ColumnDefinition {
                name: "code".into(),
                field_type: "account".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(accounting_system_table_count(&pool, &profile_name).await, 4);

    let custom_rate_kind = sqlx::query_scalar::<_, String>(
        r#"SELECT definition.table_kind
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = 'custom_rates'"#,
    )
    .bind(&profile_name)
    .fetch_optional(&pool)
    .await
    .unwrap();
    assert_ne!(custom_rate_kind.as_deref(), Some("dynamic"));

    let generic_creation_error = post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "custom_rates".into(),
            columns: vec![
                ColumnDefinition {
                    name: "rate_date".into(),
                    field_type: "date".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "accounting_currency".into(),
                    field_type: "text".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "accounting_units".into(),
                    field_type: "numeric".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "foreign_currency".into(),
                    field_type: "text".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "foreign_units".into(),
                    field_type: "numeric".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "note".into(),
                    field_type: "text".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(generic_creation_error.code(), Code::FailedPrecondition);

    let creation = create_custom_exchange_rates_table(
        &pool,
        CreateCustomExchangeRatesTableRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .unwrap();
    assert!(!creation.created);
    assert!(creation.table_definition_id > 0);

    let repeated = create_custom_exchange_rates_table(
        &pool,
        CreateCustomExchangeRatesTableRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .unwrap();
    assert!(!repeated.created);
    assert_eq!(repeated.table_definition_id, creation.table_definition_id);

    let custom_rate_kind = sqlx::query_scalar::<_, String>(
        r#"SELECT definition.table_kind
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = 'custom_rates'"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_ne!(custom_rate_kind, "dynamic");
}

#[tokio::test]
#[parallel(db)]
async fn fixture_module_activation_provisions_profiles_and_preserves_existing_metadata() {
    let pool = setup_isolated_db().await;
    for existing in [true, false] {
        let profile_name = unique_profile_name();
        if existing {
            post_table_definition(
                &pool,
                PostTableDefinitionRequest {
                    profile_name: profile_name.clone(),
                    table_name: "ordinary_rows".into(),
                    ..Default::default()
                },
            )
            .await
            .expect("ordinary profile must be created without modules");
        }
        let profile_before = sqlx::query_as::<_, (i64, Option<String>)>(
            "SELECT id, accounting_currency FROM schemas WHERE name = $1",
        )
        .bind(&profile_name)
        .fetch_optional(&pool)
        .await
        .unwrap();
        assert_eq!(profile_before.is_some(), existing);
        crate::common::enable_profile_modules(&pool, &profile_name, &["accounting"]).await;
        crate::common::enable_profile_modules(&pool, &profile_name, &["exchange_rates"]).await;
        let selected = sqlx::query_scalar::<_, String>(
            r#"SELECT module_id
               FROM profile_modules
               WHERE scope_name = $1
               ORDER BY module_id"#,
        )
        .bind(&profile_name)
        .fetch_all(&pool)
        .await
        .expect("selected modules must be readable");
        assert_eq!(selected, vec!["accounting", "exchange_rates"]);
        let profile_after = sqlx::query_as::<_, (i64, Option<String>)>(
            "SELECT id, accounting_currency FROM schemas WHERE name = $1",
        )
        .bind(&profile_name)
        .fetch_one(&pool)
        .await
        .expect("module fixture must provide an existing profile");
        if let Some(profile_before) = profile_before {
            assert_eq!(profile_after, profile_before);
        } else {
            assert_eq!(profile_after.1.as_deref(), Some("EUR"));
        }
        assert_eq!(quantity_ledger_table_count(&pool, &profile_name).await, 1);
        let tables = sqlx::query_scalar::<_, String>(
            r#"SELECT definition.table_name
               FROM table_definitions definition
               JOIN schemas profile
                   ON profile.id = definition.schema_id
               WHERE profile.name = $1
                   AND definition.table_kind <> 'dynamic'
                   AND definition.table_name IN ('conversions', 'rate_evidence')
               ORDER BY definition.table_name"#,
        )
        .bind(&profile_name)
        .fetch_all(&pool)
        .await
        .expect("activated exchange-rate storage must be registered");
        assert_eq!(
            tables,
            vec!["conversions", "rate_evidence"]
        );
    }
}

include!("post_table_definition_test2.rs");
include!("post_table_definition_test3.rs");
include!("post_table_definition_test4.rs");
include!("post_table_definition_test5.rs");

#[tokio::test]
#[parallel(db)]
async fn money_columns_inherit_table_then_profile_currency() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    crate::common::enable_profile_modules(&pool, &profile_name, &["accounting"]).await;
    for (table_name, default_currency, expected_currency) in [
        ("initial_money", "EUR", "EUR"),
        ("foreign_money", "USD", "USD"),
        ("profile_money", "", "EUR"),
    ] {
        post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                profile_name: profile_name.clone(),
                table_name: table_name.into(),
                accounting_currency: default_currency.into(),
                columns: vec![
                    ColumnDefinition {
                        name: "inherited".into(),
                        field_type: "money".into(),
                        ..Default::default()
                    },
                    ColumnDefinition {
                        name: "explicit".into(),
                        field_type: "money".into(),
                        currency: "GBP".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .expect("table currency should not change the profile currency");
        server::table_definition::add_table_columns(
            &pool,
            common::proto::kompress::table_definition::AddTableColumnsRequest {
                profile_name: profile_name.clone(),
                table_name: table_name.into(),
                columns: vec![ColumnDefinition {
                    name: "added".into(),
                    field_type: "money".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .expect("added money column should inherit the saved table default");
        let columns: Vec<(String, String)> = sqlx::query_as(
            "SELECT column_meta.display_name, column_meta.currency
             FROM table_definition_columns column_meta
             JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = $2
               AND LOWER(column_meta.field_type) = 'money' ORDER BY column_meta.display_name",
        )
        .bind(&profile_name)
        .bind(table_name)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            columns,
            vec![
                ("added".into(), expected_currency.into()),
                ("explicit".into(), "GBP".into()),
                ("inherited".into(), expected_currency.into()),
            ]
        );
        let saved: (String, String) = sqlx::query_as(
            "SELECT profile.accounting_currency, definition.default_currency
             FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = $2",
        ).bind(&profile_name).bind(table_name).fetch_one(&pool).await.unwrap();
        assert_eq!(saved, ("EUR".into(), expected_currency.into()));
    }
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "accounts_with_table_default".into(),
            accounting_currency: "USD".into(),
            columns: vec![ColumnDefinition {
                name: "account".into(),
                field_type: "account".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("account provisioning must use the profile currency, not the table default");
    let currency: String =
        sqlx::query_scalar("SELECT accounting_currency FROM schemas WHERE name = $1")
            .bind(&profile_name)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(currency, "EUR");
}

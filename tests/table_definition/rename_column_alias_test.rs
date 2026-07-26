use crate::common::setup_isolated_db;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, DeleteTableRequest, PostTableDefinitionRequest, RenameColumnAliasRequest,
};
use server::table_definition::handlers::delete_table::delete_table;
use server::table_definition::handlers::post_table_definition::post_table_definition;
use server::table_definition::handlers::rename_column_alias::rename_column_alias;
use sqlx::{PgPool, Row};
use std::time::{SystemTime, UNIX_EPOCH};
use tonic::Code;

fn unique_profile_name(prefix: &str) -> String {
    format!(
        "{}_{}",
        prefix,
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time should be after unix epoch")
            .as_nanos()
    )
}

async fn create_table(pool: &PgPool, profile_name: &str, table_name: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            fiscal_year_start_month: 1,
            base_currency: String::new(),
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            columns: vec![
                ColumnDefinition {
                    rounding: 0,
                    recompute_on_dependency_change: false,
                    name: "amount".to_string(),
                    field_type: "text".to_string(),
                },
                ColumnDefinition {
                    rounding: 0,
                    recompute_on_dependency_change: false,
                    name: "status".to_string(),
                    field_type: "text".to_string(),
                },
            ],
            indexes: vec![],
            links: vec![],
            row_display_column: "id".to_string(),
        },
    )
    .await
    .expect("failed to create test table");

    sqlx::query_scalar!(
        r#"
        SELECT td.id
        FROM table_definitions td
        JOIN schemas s ON td.schema_id = s.id
        WHERE s.name = $1 AND td.table_name = $2
        "#,
        profile_name,
        table_name
    )
    .fetch_one(pool)
    .await
    .expect("failed to fetch created table id")
}

#[tokio::test]
#[parallel(db)]
async fn rename_column_alias_records_history_and_keeps_it_after_table_delete() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("rename_history");
    let table_id = create_table(&pool, &profile_name, "orders").await;

    rename_column_alias(
        &pool,
        RenameColumnAliasRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
            old_column_name: "amount".to_string(),
            new_column_name: "total_amount".to_string(),
        },
    )
    .await
    .expect("rename should succeed");

    let history_rows = sqlx::query(
        r#"
        SELECT profile_name, table_definition_id, table_name, old_column_name, new_column_name
        FROM column_alias_rename_history
        WHERE table_definition_id = $1
        ORDER BY id
        "#,
    )
    .bind(table_id)
    .fetch_all(&pool)
    .await
    .expect("failed to load rename history");

    assert_eq!(history_rows.len(), 1);
    let row = &history_rows[0];
    assert_eq!(
        row.try_get::<String, _>("profile_name")
            .expect("profile_name should exist"),
        profile_name
    );
    assert_eq!(
        row.try_get::<i64, _>("table_definition_id")
            .expect("table_definition_id should exist"),
        table_id
    );
    assert_eq!(
        row.try_get::<String, _>("table_name")
            .expect("table_name should exist"),
        "orders"
    );
    assert_eq!(
        row.try_get::<String, _>("old_column_name")
            .expect("old_column_name should exist"),
        "amount"
    );
    assert_eq!(
        row.try_get::<String, _>("new_column_name")
            .expect("new_column_name should exist"),
        "total_amount"
    );

    delete_table(
        &pool,
        DeleteTableRequest {
            profile_name,
            table_name: "orders".to_string(),
        },
    )
    .await
    .expect("table delete should succeed");

    let remaining_history = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM column_alias_rename_history WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("failed to count rename history after delete");

    assert_eq!(remaining_history, 1);
}

#[tokio::test]
#[parallel(db)]
async fn rename_column_alias_does_not_record_history_when_transaction_fails() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("rename_history_failure");
    let table_id = create_table(&pool, &profile_name, "orders").await;

    let err = rename_column_alias(
        &pool,
        RenameColumnAliasRequest {
            profile_name,
            table_name: "orders".to_string(),
            old_column_name: "amount".to_string(),
            new_column_name: "status".to_string(),
        },
    )
    .await
    .expect_err("rename should fail for duplicate alias");

    assert_eq!(err.code(), Code::AlreadyExists);

    let history_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM column_alias_rename_history WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_one(&pool)
    .await
    .expect("failed to count rename history");

    assert_eq!(history_count, 0);
}

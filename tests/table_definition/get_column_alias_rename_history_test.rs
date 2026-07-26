use crate::common::setup_isolated_db;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, DeleteTableRequest, GetColumnAliasRenameHistoryRequest,
    PostTableDefinitionRequest, RenameColumnAliasRequest,
};
use server::table_definition::handlers::delete_table::delete_table;
use server::table_definition::handlers::get_column_alias_rename_history::get_column_alias_rename_history;
use server::table_definition::handlers::post_table_definition::post_table_definition;
use server::table_definition::handlers::rename_column_alias::rename_column_alias;
use sqlx::PgPool;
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

async fn rename_alias(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    old_column_name: &str,
    new_column_name: &str,
) {
    rename_column_alias(
        pool,
        RenameColumnAliasRequest {
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            old_column_name: old_column_name.to_string(),
            new_column_name: new_column_name.to_string(),
        },
    )
    .await
    .expect("rename should succeed");
}

#[tokio::test]
#[parallel(db)]
async fn get_column_alias_rename_history_returns_entries_and_supports_table_filter() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("history_list");
    let orders_table_id = create_table(&pool, &profile_name, "orders").await;
    let invoices_table_id = create_table(&pool, &profile_name, "invoices").await;

    rename_alias(&pool, &profile_name, "orders", "amount", "total_amount").await;
    rename_alias(&pool, &profile_name, "invoices", "amount", "net_amount").await;
    rename_alias(
        &pool,
        &profile_name,
        "orders",
        "total_amount",
        "gross_amount",
    )
    .await;

    let response = get_column_alias_rename_history(
        &pool,
        GetColumnAliasRenameHistoryRequest {
            profile_name: profile_name.clone(),
            table_definition_id: None,
        },
    )
    .await
    .expect("history request should succeed");

    assert_eq!(response.profile_name, profile_name);
    assert_eq!(response.entries.len(), 3);
    assert_eq!(response.entries[0].table_definition_id, orders_table_id);
    assert_eq!(response.entries[0].old_column_name, "total_amount");
    assert_eq!(response.entries[0].new_column_name, "gross_amount");
    assert_eq!(response.entries[1].table_definition_id, invoices_table_id);
    assert_eq!(response.entries[1].old_column_name, "amount");
    assert_eq!(response.entries[1].new_column_name, "net_amount");
    assert_eq!(response.entries[2].table_definition_id, orders_table_id);
    assert_eq!(response.entries[2].old_column_name, "amount");
    assert_eq!(response.entries[2].new_column_name, "total_amount");
    assert!(!response.entries[0].created_at.is_empty());

    let filtered = get_column_alias_rename_history(
        &pool,
        GetColumnAliasRenameHistoryRequest {
            profile_name: response.profile_name,
            table_definition_id: Some(orders_table_id),
        },
    )
    .await
    .expect("filtered history request should succeed");

    assert_eq!(filtered.entries.len(), 2);
    assert!(
        filtered
            .entries
            .iter()
            .all(|entry| entry.table_definition_id == orders_table_id)
    );
}

#[tokio::test]
#[parallel(db)]
async fn get_column_alias_rename_history_returns_rows_after_table_and_profile_are_deleted() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("history_deleted");
    let table_id = create_table(&pool, &profile_name, "orders").await;

    rename_alias(&pool, &profile_name, "orders", "amount", "total_amount").await;

    delete_table(
        &pool,
        DeleteTableRequest {
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
        },
    )
    .await
    .expect("table delete should succeed");

    let response = get_column_alias_rename_history(
        &pool,
        GetColumnAliasRenameHistoryRequest {
            profile_name,
            table_definition_id: Some(table_id),
        },
    )
    .await
    .expect("history request after delete should succeed");

    assert_eq!(response.entries.len(), 1);
    assert_eq!(response.entries[0].table_definition_id, table_id);
    assert_eq!(response.entries[0].old_column_name, "amount");
    assert_eq!(response.entries[0].new_column_name, "total_amount");
}

#[tokio::test]
#[parallel(db)]
async fn get_column_alias_rename_history_rejects_invalid_inputs() {
    let pool = setup_isolated_db().await;

    let blank_err = get_column_alias_rename_history(
        &pool,
        GetColumnAliasRenameHistoryRequest {
            profile_name: "   ".to_string(),
            table_definition_id: None,
        },
    )
    .await
    .expect_err("blank profile should fail");

    assert_eq!(blank_err.code(), Code::InvalidArgument);
    assert_eq!(
        blank_err.message(),
        "profile_name cannot have leading or trailing whitespace"
    );

    let negative_err = get_column_alias_rename_history(
        &pool,
        GetColumnAliasRenameHistoryRequest {
            profile_name: "valid_profile".to_string(),
            table_definition_id: Some(-1),
        },
    )
    .await
    .expect_err("negative table_definition_id should fail");

    assert_eq!(negative_err.code(), Code::InvalidArgument);
    assert_eq!(
        negative_err.message(),
        "table_definition_id must be positive when provided"
    );
}

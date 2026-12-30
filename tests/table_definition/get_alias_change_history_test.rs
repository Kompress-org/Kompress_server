use crate::common::{SingleColumnAliasChange, set_single_column_alias, setup_isolated_db};
use common::proto::kompress::table_definition::{
    AliasChangeKind, ColumnDefinition, DeleteTableRequest, GetAliasChangeHistoryRequest,
    PostTableDefinitionRequest,
};
use server::db::DatabaseContext;
use server::table_definition::delete_table;
use server::table_definition::get_alias_change_history;
use server::table_definition::post_table_definition;
use tonic::Code;

fn unique_profile_name(prefix: &str) -> String {
    format!("{}_{}", prefix, jiff::Timestamp::now().as_nanosecond())
}

async fn create_table(pool: &DatabaseContext, profile_name: &str, table_name: &str) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            foreign_currencies: Vec::new(),
            generated_aliases: Vec::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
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
                    name: "amount".to_string(),
                    field_type: "text".to_string(),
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
                    name: "status".to_string(),
                    field_type: "text".to_string(),
                    currency: String::new(),
                },
            ],
            unique_groups: Vec::new(),
            indexes: vec![],
            row_display_columns: Vec::new(),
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
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    old_column_name: &str,
    new_column_name: &str,
) {
    set_single_column_alias(
        pool,
        SingleColumnAliasChange {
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
async fn get_alias_change_history_returns_column_entries_and_supports_table_filter() {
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

    let response = get_alias_change_history(
        &pool,
        GetAliasChangeHistoryRequest {
            profile_name: profile_name.clone(),
            table_definition_id: None,
            column_id: None,
            alias_kind: AliasChangeKind::Column as i32,
            option_value: None,
            limit: 0,
        },
    )
    .await
    .expect("history request should succeed");

    assert_eq!(response.profile_name, profile_name);
    assert_eq!(response.entries.len(), 3);
    assert_eq!(response.entries[0].table_definition_id, orders_table_id);
    assert_eq!(
        response.entries[0].old_alias.as_deref(),
        Some("total_amount")
    );
    assert_eq!(
        response.entries[0].new_alias.as_deref(),
        Some("gross_amount")
    );
    assert_eq!(response.entries[1].table_definition_id, invoices_table_id);
    assert_eq!(response.entries[1].old_alias.as_deref(), Some("amount"));
    assert_eq!(response.entries[1].new_alias.as_deref(), Some("net_amount"));
    assert_eq!(response.entries[2].table_definition_id, orders_table_id);
    assert_eq!(response.entries[2].old_alias.as_deref(), Some("amount"));
    assert_eq!(
        response.entries[2].new_alias.as_deref(),
        Some("total_amount")
    );
    assert!(!response.entries[0].changed_at.is_empty());

    let filtered = get_alias_change_history(
        &pool,
        GetAliasChangeHistoryRequest {
            profile_name: response.profile_name,
            table_definition_id: Some(orders_table_id),
            column_id: None,
            alias_kind: AliasChangeKind::Column as i32,
            option_value: None,
            limit: 0,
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
async fn get_alias_change_history_returns_rows_after_table_and_profile_are_deleted() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("history_deleted");
    let table_id = create_table(&pool, &profile_name, "orders").await;

    rename_alias(&pool, &profile_name, "orders", "amount", "total_amount").await;

    delete_table(
        &pool,
        DeleteTableRequest {
            expected_removed_navigations: Vec::new(),
            expected_table_revision: server::table_definition::get_table_deletion_plan(
                &pool,
                common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
                    profile_name: profile_name.clone(),
                    table_name: "orders".to_string(),
                },
            ).await.expect("deletion plan should load").table_revision,
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
        },
        true,
    )
    .await
    .expect("table delete should succeed");

    let response = get_alias_change_history(
        &pool,
        GetAliasChangeHistoryRequest {
            profile_name,
            table_definition_id: Some(table_id),
            column_id: None,
            alias_kind: AliasChangeKind::Column as i32,
            option_value: None,
            limit: 0,
        },
    )
    .await
    .expect("history request after delete should succeed");

    assert_eq!(response.entries.len(), 1);
    assert_eq!(response.entries[0].table_definition_id, table_id);
    assert_eq!(response.entries[0].old_alias.as_deref(), Some("amount"));
    assert_eq!(
        response.entries[0].new_alias.as_deref(),
        Some("total_amount")
    );
}

#[tokio::test]
#[parallel(db)]
async fn deleting_the_final_table_without_superadmin_authority_keeps_the_profile() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name("profile_kept");
    create_table(&pool, &profile_name, "orders").await;

    delete_table(
        &pool,
        DeleteTableRequest {
            expected_removed_navigations: Vec::new(),
            expected_table_revision: server::table_definition::get_table_deletion_plan(
                &pool,
                common::proto::kompress::table_definition::GetTableDeletionPlanRequest {
                    profile_name: profile_name.clone(),
                    table_name: "orders".to_string(),
                },
            ).await.expect("deletion plan should load").table_revision,
            profile_name: profile_name.clone(),
            table_name: "orders".to_string(),
        },
        false,
    )
    .await
    .expect("table delete should succeed");

    let profile_exists =
        sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
            .bind(&profile_name)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(profile_exists);
}

#[tokio::test]
#[parallel(db)]
async fn get_alias_change_history_rejects_invalid_inputs() {
    let pool = setup_isolated_db().await;

    let blank_err = get_alias_change_history(
        &pool,
        GetAliasChangeHistoryRequest {
            profile_name: "   ".to_string(),
            table_definition_id: None,
            column_id: None,
            alias_kind: AliasChangeKind::Unspecified as i32,
            option_value: None,
            limit: 0,
        },
    )
    .await
    .expect_err("blank profile should fail");

    assert_eq!(blank_err.code(), Code::InvalidArgument);
    assert_eq!(
        blank_err.message(),
        "profile_name cannot have leading or trailing whitespace"
    );

    let negative_err = get_alias_change_history(
        &pool,
        GetAliasChangeHistoryRequest {
            profile_name: "valid_profile".to_string(),
            table_definition_id: Some(-1),
            column_id: None,
            alias_kind: AliasChangeKind::Unspecified as i32,
            option_value: None,
            limit: 0,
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

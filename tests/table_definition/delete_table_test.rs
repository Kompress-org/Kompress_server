use server::db::DatabaseContext;
use crate::common::setup_isolated_db;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, DeleteProfileRequest, DeleteTableRequest, PostTableDefinitionRequest,
};
use common::proto::komp_ac::tables_data::PostTableDataRequest;
use prost_types::{Value, value::Kind};
use server::search::IndexCommand;
use server::table_definition::{delete_profile, delete_table, post_table_definition};
use server::tables_data::post_table_data;
use std::collections::HashMap;
use tonic::Code;
use uuid::Uuid;

async fn create_account_catalogue(pool: &DatabaseContext, profile_name: &str) {
    crate::common::enable_profile_modules(pool, profile_name, &["accounting"]).await;
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.to_string(),
            table_name: "chart_of_accounts".to_string(),
            accounting_currency: "EUR".to_string(),
            rate_source_id: String::new(),
            columns: vec![ColumnDefinition {
                name: "account".to_string(),
                field_type: "account".to_string(),
                ..Default::default()
            }],
            row_display_columns: vec!["account".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("account catalogue creation should succeed");
}

async fn account_catalogue_exists(pool: &DatabaseContext, profile_name: &str) -> bool {
    sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM profile_account_definitions account_definition
               JOIN schemas profile ON profile.id = account_definition.schema_id
               WHERE profile.name = $1
           )"#,
    )
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .expect("account catalogue registration should be readable")
}

#[tokio::test]
#[parallel(db)]
async fn deleting_an_empty_account_catalogue_unregisters_it() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("delete_account_{}", Uuid::new_v4().simple());

    create_account_catalogue(&pool, &profile_name).await;

    delete_table(
        &pool,
        DeleteTableRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
        },
        false,
    )
    .await
    .expect("empty account catalogue deletion should succeed");

    assert!(!account_catalogue_exists(&pool, &profile_name).await);

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name,
            table_name: "replacement_accounts".to_string(),
            columns: vec![ColumnDefinition {
                name: "account".to_string(),
                field_type: "account".to_string(),
                ..Default::default()
            }],
            row_display_columns: vec!["account".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("a replacement account catalogue should be allowed");
}

#[tokio::test]
#[parallel(db)]
async fn deleting_a_nonempty_account_catalogue_is_rejected_without_unregistering_it() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("delete_used_account_{}", Uuid::new_v4().simple());
    create_account_catalogue(&pool, &profile_name).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);

    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
            data: HashMap::from([(
                "account".to_string(),
                Value {
                    kind: Some(Kind::StringValue("100".to_string())),
                },
            )]),
            inventory_review: None,
        },
        &indexer_tx,
    )
    .await
    .expect("account row creation should succeed");

    let error = delete_table(
        &pool,
        DeleteTableRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
        },
        false,
    )
    .await
    .expect_err("a nonempty account catalogue must not be deleted");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("after data has been posted"));
    assert!(account_catalogue_exists(&pool, &profile_name).await);
}

#[tokio::test]
#[parallel(db)]
async fn accounting_dependencies_are_named_and_must_be_deleted_first() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("delete_account_deps_{}", Uuid::new_v4().simple());
    create_account_catalogue(&pool, &profile_name).await;

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "posting_rows".to_string(),
            columns: vec![ColumnDefinition {
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                currency: "EUR".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("accounting table creation should succeed");
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "period_transfers".to_string(),
            columns: vec![ColumnDefinition {
                name: "accounting_transfer".to_string(),
                field_type: "accounting_transfer".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("accounting transfer table creation should succeed");

    let error = delete_table(
        &pool,
        DeleteTableRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
        },
        false,
    )
    .await
    .expect_err("accounting dependencies must block catalogue deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("period_transfers (ACCOUNTING_TRANSFER)"));
    assert!(error.message().contains("posting_rows (ACCOUNTING)"));
    assert!(account_catalogue_exists(&pool, &profile_name).await);

    for table_name in ["posting_rows", "period_transfers"] {
        delete_table(
            &pool,
            DeleteTableRequest {
                profile_name: profile_name.clone(),
                table_name: table_name.to_string(),
            },
            false,
        )
        .await
        .expect("empty accounting dependency deletion should succeed");
    }

    delete_table(
        &pool,
        DeleteTableRequest {
            profile_name,
            table_name: "chart_of_accounts".to_string(),
        },
        false,
    )
    .await
    .expect("catalogue deletion should succeed after its dependencies are deleted");
}

#[tokio::test]
#[parallel(db)]
async fn deleting_a_profile_with_only_empty_user_tables_removes_system_tables_too() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("delete_empty_profile_{}", Uuid::new_v4().simple());
    create_account_catalogue(&pool, &profile_name).await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "empty_orders".to_string(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("empty user table creation should succeed");

    let link_columns = sqlx::query_scalar::<_, i64>(
        r#"SELECT link.column_id
           FROM table_definition_links link
           JOIN table_definitions source
               ON source.id = link.source_table_id
           JOIN schemas profile
               ON profile.id = source.schema_id
           WHERE profile.name = $1"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("profile-owned links must be readable");
    assert!(!link_columns.is_empty(), "fixture must cover linked system tables");

    let response = delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .expect("profile with only empty user tables should be deletable");

    assert!(response.success);
    assert_eq!(response.tables_deleted, 2);
    let links_remain = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM table_definition_links
               WHERE column_id = ANY($1)
           )"#,
    )
    .bind(&link_columns)
    .fetch_one(&pool)
    .await
    .expect("deleted profile links must be inspectable");
    assert!(!links_remain);
    let profile_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("profile metadata should be readable");
    assert!(!profile_exists);
}

#[tokio::test]
#[parallel(db)]
async fn profile_deletion_names_user_tables_that_contain_data_and_changes_nothing() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("keep_used_profile_{}", Uuid::new_v4().simple());
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "used_orders".to_string(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("user table creation should succeed");
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "used_orders".to_string(),
            data: HashMap::from([(
                "name".to_string(),
                Value {
                    kind: Some(Kind::StringValue("keep me".to_string())),
                },
            )]),
            inventory_review: None,
        },
        &indexer_tx,
    )
    .await
    .expect("user row creation should succeed");

    let error = delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .expect_err("profile data must block deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("used_orders"));
    let profile_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("profile metadata should be readable");
    assert!(profile_exists);
}

#[tokio::test]
#[parallel(db)]
async fn profile_deletion_is_rejected_when_accounting_periods_exist() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("keep_accounting_profile_{}", Uuid::new_v4().simple());
    create_account_catalogue(&pool, &profile_name).await;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_one(&pool)
        .await
        .expect("profile should exist");
    sqlx::query(
        r#"INSERT INTO accounting_periods
           (schema_id, period_start, period_end, period_type)
           VALUES ($1, DATE '2030-01-01', DATE '2030-12-31', 'year')"#,
    )
    .bind(schema_id)
    .execute(&pool)
    .await
    .expect("accounting period creation should succeed");

    let error = delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .expect_err("accounting data must block profile deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("accounting_periods"));
    assert!(account_catalogue_exists(&pool, &profile_name).await);
}

#[tokio::test]
#[parallel(db)]
async fn profile_deletion_fails_closed_when_a_managed_system_table_contains_rows() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("keep_system_data_{}", Uuid::new_v4().simple());
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "empty_user_table".to_string(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("profile creation should succeed");
    sqlx::query(
        r#"INSERT INTO quantity_ledger (schema_id, name, quantity_type, unit, added_amount, balance)
           SELECT id, 'manual', 1, 'unit', 1, 1 FROM schemas WHERE name = $1"#,
    )
        .bind(&profile_name)
        .execute(&pool)
        .await
        .expect("managed data fixture should be created");

    let error = delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .expect_err("managed table data must block profile deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("quantity_ledger"));
}

#[tokio::test]
#[parallel(db)]
async fn profile_deletion_is_rejected_when_an_import_contains_staged_user_data() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("keep_staged_import_{}", Uuid::new_v4().simple());
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "empty_user_table".to_string(),
            accounting_currency: String::new(),
            rate_source_id: String::new(),
            columns: vec![ColumnDefinition {
                name: "name".to_string(),
                field_type: "text".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("profile creation should succeed");
    sqlx::query(
        r#"INSERT INTO table_data_imports (id, actor_id, profile_name)
           VALUES ($1, $2, $3)"#,
    )
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .bind(&profile_name)
    .execute(&pool)
    .await
    .expect("staged import fixture should be created");

    let error = delete_profile(
        &pool,
        DeleteProfileRequest {
            profile_name,
        },
    )
    .await
    .expect_err("staged import data must block profile deletion");

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("import"));
}

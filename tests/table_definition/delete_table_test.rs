use crate::common::setup_isolated_db;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, DeleteTableRequest, PostTableDefinitionRequest,
};
use common::proto::komp_ac::tables_data::PostTableDataRequest;
use prost_types::{Value, value::Kind};
use server::search::IndexCommand;
use server::table_definition::{delete_table, post_table_definition};
use server::tables_data::post_table_data;
use sqlx::PgPool;
use std::collections::HashMap;
use tonic::Code;
use uuid::Uuid;

async fn create_account_catalogue(pool: &PgPool, profile_name: &str) {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.to_string(),
            table_name: "chart_of_accounts".to_string(),
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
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

async fn account_catalogue_exists(pool: &PgPool, profile_name: &str) -> bool {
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

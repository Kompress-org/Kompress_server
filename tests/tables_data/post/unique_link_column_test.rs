// tests/tables_data/post/unique_link_column_test.rs
//! A unique link makes the relation one to one: each target row is linked by
//! at most one active row. Empty links and deleted rows do not count, an
//! existing link can become unique, and a projected linked value never can.

use crate::common::{link_cell, setup_isolated_db, unique_profile_name};
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::table_definition::{
    ColumnDefinition, GetProfileDetailsRequest, LinkedValueDefinition, PostTableDefinitionRequest,
    SetColumnUniqueRequest,
};
use common::proto::kompress::tables_data::{DeleteTableDataRequest, PostTableDataRequest};
use server::db::DatabaseContext;
use server::table_definition::{get_profile_details, post_table_definition, set_column_unique};
use server::tables_data::{delete_table_data, post_table_data};
use std::collections::HashMap;
use tokio::sync::mpsc;

const CARDS: &str = "cards";
const RECEIPTS: &str = "receipts";
const LINK_ALIAS: &str = "card";

fn column(name: &str, field_type: &str, unique: bool) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        unique,
        ..Default::default()
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

async fn define(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    columns: Vec<ColumnDefinition>,
) -> Result<(), tonic::Status> {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            columns,
            ..Default::default()
        },
    )
    .await
    .map(|_| ())
}

async fn insert(
    pool: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
    data: HashMap<String, Value>,
) -> Result<i64, tonic::Status> {
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            data: common::cell_input::value_writes(data),
        },
        &indexer_tx,
    )
    .await
    .map(|response| response.inserted_id)
}

/// Cards and receipts, where each receipt links one card.
async fn cards_and_receipts(unique: bool) -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    define(&pool, &profile_name, CARDS, vec![column("name", "text", false)])
        .await
        .expect("the card table must be created");
    define(
        &pool,
        &profile_name,
        RECEIPTS,
        vec![
            column("label", "text", false),
            column(LINK_ALIAS, &format!("link({CARDS})"), unique),
        ],
    )
    .await
    .expect("a table with a unique link must be created");
    (pool, profile_name)
}

async fn card(pool: &DatabaseContext, profile_name: &str, name: &str) -> i64 {
    insert(pool, profile_name, CARDS, HashMap::from([("name".to_string(), text(name))]))
        .await
        .expect("a card must be inserted")
}

fn receipt(label: &str, card: Option<i64>) -> HashMap<String, Value> {
    let mut data = HashMap::from([("label".to_string(), text(label))]);
    if let Some(card) = card {
        data.insert(LINK_ALIAS.to_string(), link_cell(card));
    }
    data
}

fn assert_duplicate(error: tonic::Status) {
    assert_eq!(error.code(), tonic::Code::AlreadyExists, "{}", error.message());
    assert!(
        error.message().contains(LINK_ALIAS),
        "the caller must be told which link already points at the row, got: {}",
        error.message()
    );
}

#[tokio::test]
#[parallel(db)]
async fn a_second_row_linking_the_same_target_is_rejected() {
    let (pool, profile_name) = cards_and_receipts(true).await;
    let first_card = card(&pool, &profile_name, "first").await;
    let second_card = card(&pool, &profile_name, "second").await;
    insert(&pool, &profile_name, RECEIPTS, receipt("a", Some(first_card))).await.unwrap();
    insert(&pool, &profile_name, RECEIPTS, receipt("b", Some(second_card)))
        .await
        .expect("links to different targets must not collide");

    let error = insert(&pool, &profile_name, RECEIPTS, receipt("c", Some(first_card)))
        .await
        .expect_err("a second link to the same target must be rejected");
    assert_duplicate(error);
}

#[tokio::test]
#[parallel(db)]
async fn empty_links_do_not_collide() {
    let (pool, profile_name) = cards_and_receipts(true).await;
    insert(&pool, &profile_name, RECEIPTS, receipt("a", None)).await.unwrap();
    insert(&pool, &profile_name, RECEIPTS, receipt("b", None))
        .await
        .expect("rows without a link must not count as duplicates");
}

#[tokio::test]
#[parallel(db)]
async fn a_deleted_row_frees_its_target() {
    let (pool, profile_name) = cards_and_receipts(true).await;
    let target = card(&pool, &profile_name, "first").await;
    let first = insert(&pool, &profile_name, RECEIPTS, receipt("a", Some(target))).await.unwrap();
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: RECEIPTS.to_string(),
            record_id: first,
            expected_revision: 1,
        },
        &indexer_tx,
        None,
    )
    .await
    .unwrap();

    insert(&pool, &profile_name, RECEIPTS, receipt("b", Some(target)))
        .await
        .expect("a deleted row must not keep its target taken");
}

#[tokio::test]
#[parallel(db)]
async fn an_existing_link_becomes_unique() {
    let (pool, profile_name) = cards_and_receipts(false).await;
    let target = card(&pool, &profile_name, "first").await;
    insert(&pool, &profile_name, RECEIPTS, receipt("a", Some(target))).await.unwrap();

    let details = get_profile_details(
        &pool,
        crate::common::superadmin_request(GetProfileDetailsRequest {
            profile_name: profile_name.clone(),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let receipts = details.tables.iter().find(|table| table.name == RECEIPTS).unwrap();
    let response = set_column_unique(
        &pool,
        SetColumnUniqueRequest {
            profile_name: profile_name.clone(),
            table_name: RECEIPTS.to_string(),
            column_id: receipts.column_behaviors[LINK_ALIAS].column_id,
            unique: true,
            expected_table_revision: receipts.table_revision,
        },
    )
    .await
    .expect("a link with distinct targets must become unique");
    assert!(response.unique);

    let error = insert(&pool, &profile_name, RECEIPTS, receipt("b", Some(target)))
        .await
        .expect_err("a link made unique must reject a second row on the same target");
    assert_duplicate(error);
}

#[tokio::test]
#[parallel(db)]
async fn a_linked_value_cannot_be_unique() {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    define(&pool, &profile_name, CARDS, vec![column("name", "text", false)])
        .await
        .expect("the card table must be created");

    let error = define(
        &pool,
        &profile_name,
        RECEIPTS,
        vec![
            column(LINK_ALIAS, &format!("link({CARDS})"), false),
            ColumnDefinition {
                name: "card_name".to_string(),
                unique: true,
                linked_value: Some(LinkedValueDefinition {
                    link_column: LINK_ALIAS.to_string(),
                    source_column: "name".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
    )
    .await
    .expect_err("a projected linked value must not be unique");
    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{}", error.message());
}

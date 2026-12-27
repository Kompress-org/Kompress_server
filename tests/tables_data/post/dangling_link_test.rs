// tests/tables_data/post/dangling_link_test.rs
//! A link that points at no row is the caller's mistake, and the caller has to
//! be told which of their columns is wrong. The database discovers it, but the
//! database only knows the column by its ordinal -- so these tests pin the
//! translation back into the caller's own vocabulary.

use crate::common::{resolve_db_column_name, setup_isolated_db, unique_profile_name};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::tables_data::{PostTableDataRequest, PutTableDataRequest};
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use server::db::DatabaseContext;
use server::table_definition::post_table_definition;
use server::tables_data::{post_table_data, put_table_data};
use std::collections::HashMap;
use tokio::sync::mpsc;

const LINK_ALIAS: &str = "category";
const MISSING_ROW_ID: i64 = 999_999;

struct LinkedTables {
    pool: DatabaseContext,
    profile_name: String,
    child_table: String,
}

async fn linked_tables() -> LinkedTables {
    let pool = setup_isolated_db().await;
    let profile_name = unique_profile_name();
    let parent_table = "categories";
    let child_table = "products";

    let column = |name: &str, field_type: &str| ColumnDefinition {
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
        name: name.to_string(),
        field_type: field_type.to_string(),
        rounding: 0,
        quantity_ledger: false,
        boolean_ledger: 0,
        currency: String::new(),
    };

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            profile_name: profile_name.clone(),
            table_name: parent_table.to_string(),
            columns: vec![column("name", "text")],
            row_display_columns: vec!["name".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .expect("parent table must be created");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            profile_name: profile_name.clone(),
            table_name: child_table.to_string(),
            columns: vec![
                column("label", "text"),
                column(LINK_ALIAS, &format!("link({parent_table})")),
            ],
            row_display_columns: vec!["label".to_string()],
            accounting_currency: String::new(),
            ..Default::default()
        },
    )
    .await
    .expect("child table must be created");

    LinkedTables {
        pool,
        profile_name,
        child_table: child_table.to_string(),
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

#[tokio::test]
#[parallel(db)]
async fn inserting_a_link_to_a_missing_row_names_the_alias() {
    let context = linked_tables().await;
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);

    let mut data = HashMap::new();
    data.insert("label".to_string(), text("a product"));
    data.insert(LINK_ALIAS.to_string(), crate::common::link_cell(MISSING_ROW_ID));

    let error = post_table_data(
        &context.pool,
        PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.child_table.clone(),
            data: common::cell_input::value_writes(data),
        },
        &indexer_tx,
    )
    .await
    .expect_err("a link to a row that is not there must be rejected");

    // A dangling link is the caller's error, not the server's.
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error.message().contains(LINK_ALIAS),
        "the caller must be told which column is wrong, got: {}",
        error.message()
    );

    let physical_name = resolve_db_column_name(
        &context.pool,
        &context.profile_name,
        &context.child_table,
        LINK_ALIAS,
    )
    .await;
    assert!(
        !error.message().contains(&physical_name),
        "the ordinal '{physical_name}' must not reach the caller, got: {}",
        error.message()
    );
}

#[tokio::test]
#[parallel(db)]
async fn updating_a_link_to_a_missing_row_names_the_alias() {
    let context = linked_tables().await;
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);

    let mut data = HashMap::new();
    data.insert("label".to_string(), text("a product"));
    let inserted = post_table_data(
        &context.pool,
        PostTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.child_table.clone(),
            data: common::cell_input::value_writes(data),
        },
        &indexer_tx,
    )
    .await
    .expect("a product without a category must be insertable");

    let mut update = HashMap::new();
    update.insert(LINK_ALIAS.to_string(), crate::common::link_cell(MISSING_ROW_ID));

    let error = put_table_data(
        &context.pool,
        PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: context.child_table.clone(),
            id: inserted.inserted_id,
            data: common::cell_input::value_writes(update),
            expected_revision: 1,
        },
        &indexer_tx,
    )
    .await
    .expect_err("a link to a row that is not there must be rejected");

    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(
        error.message().contains(LINK_ALIAS),
        "the caller must be told which column is wrong, got: {}",
        error.message()
    );
}

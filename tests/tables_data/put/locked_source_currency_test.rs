// tests/tables_data/put/locked_source_currency_test.rs
//! A source's currency is final once a row locked to it has taken it.

use crate::common::{setup_isolated_db, unique_profile_name};
use common::proto::komp_ac::common::cell_value::Kind;
use common::proto::komp_ac::common::{CellValue as Value, CurrencyFill, LinkValue};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, DeleteTableRequest, PostTableDefinitionRequest,
    PutTableDefinitionRequest, RowCurrencyDefinition,
};
use common::proto::komp_ac::tables_data::{
    DeleteTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use server::db::DatabaseContext;
use server::table_definition::{delete_table, post_table_definition, put_table_definition};
use server::tables_data::{
    delete_table_data, post_table_data, put_table_data, put_table_data_confirmed_for_timezone,
};
use std::collections::HashMap;
use tokio::sync::mpsc;

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        linked_value: None,
        row_currency: None,
        required: false,
        name: name.to_string(),
        field_type: field_type.to_string(),
        rounding: 0,
        quantity_ledger: false,
        boolean_ledger: 0,
        currency: String::new(),
    }
}

fn row(values: &[(&str, Kind)]) -> HashMap<String, Value> {
    values
        .iter()
        .map(|(name, kind)| (name.to_string(), Value { kind: Some(kind.clone()) }))
        .collect()
}

fn text(value: &str) -> Kind {
    Kind::Text(value.to_string())
}

async fn customers_and_invoices(pool: &DatabaseContext) -> String {
    let profile_name = unique_profile_name();
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
            columns: vec![column("name", "text"), column("currency", "text")],
            ..Default::default()
        },
    )
    .await
    .expect("customers must be created");
    let mut price = column("price", "money");
    price.row_currency = Some(RowCurrencyDefinition {
        column: "mena".to_string(),
        fill: CurrencyFill::LockedToSource as i32,
        source_link_column: "customer".to_string(),
        source_column: "currency".to_string(),
    });
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "invoices".to_string(),
            columns: vec![column("customer", "link(customers)"), price, column("note", "text")],
            ..Default::default()
        },
    )
    .await
    .expect("invoices must be created");
    profile_name
}

#[tokio::test]
async fn a_source_currency_is_final_once_a_locked_row_took_it() {
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let (indexer_tx, _indexer_rx) = mpsc::channel(16);
    let customer = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
            data: row(&[("name", text("Acme")), ("currency", text("CZK"))]),
        },
        &indexer_tx,
    )
    .await
    .expect("customer must be saved");

    // Nothing depends on it yet, so a typo can still be fixed.
    let fixed = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
            id: customer.inserted_id,
            data: row(&[("currency", text("EUR"))]),
            expected_revision: customer.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect("an unused source can change its currency");

    let invoice = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "invoices".to_string(),
            data: row(&[("customer", Kind::Link(LinkValue { id: customer.inserted_id, version: None }))]),
        },
        &indexer_tx,
    )
    .await
    .expect("invoice must take the customer's currency");

    // Editing a row others link to needs confirming; the rule still applies then.
    let edit_customer = async |values: &[(&str, Kind)], expected_revision: i64| {
        put_table_data_confirmed_for_timezone(
            &pool,
            PutTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "customers".to_string(),
                id: customer.inserted_id,
                data: row(values),
                expected_revision,
            },
            &indexer_tx,
            "UTC",
            None,
            vec![profile_name.clone()],
        )
        .await
    };

    let refused = edit_customer(&[("currency", text("USD"))], fixed.row_revision)
        .await
        .expect_err("a used source must keep its currency");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("invoices"), "{}", refused.message());

    // Other fields of the same row stay editable.
    let renamed = edit_customer(&[("name", text("Acme s.r.o."))], fixed.row_revision)
        .await
        .expect("a used source keeps its other fields editable");

    // Deleting the row that took the currency does not reopen it.
    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "invoices".to_string(),
            record_id: invoice.inserted_id,
            expected_revision: invoice.row_revision,
        },
        &indexer_tx,
        None,
    )
    .await
    .expect("invoice must be deleted");
    let refused = edit_customer(&[("currency", text("USD"))], renamed.row_revision)
        .await
        .expect_err("a source stays final after its rows are deleted");
    assert!(refused.message().contains("invoices"), "{}", refused.message());
}

async fn column_id(pool: &DatabaseContext, profile_name: &str, table: &str, column: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT column_definition.id FROM table_definition_columns column_definition
         JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = $2 AND column_definition.display_name = $3",
    )
    .bind(profile_name)
    .bind(table)
    .bind(column)
    .fetch_one(pool)
    .await
    .expect("column must exist")
}

#[tokio::test]
async fn what_a_currency_depends_on_cannot_be_removed() {
    let pool = setup_isolated_db().await;
    let profile_name = customers_and_invoices(&pool).await;
    let remove = async |table: &str, ids: Vec<i64>| {
        put_table_definition(
            &pool,
            PutTableDefinitionRequest {
                profile_name: profile_name.clone(),
                table_name: table.to_string(),
                new_table_name: table.to_string(),
                remove_column_ids: ids,
                expected_row_version: 1,
                ..Default::default()
            },
        )
        .await
    };
    let source = column_id(&pool, &profile_name, "customers", "currency").await;
    let link = column_id(&pool, &profile_name, "invoices", "customer").await;
    let currency = column_id(&pool, &profile_name, "invoices", "mena").await;
    let price = column_id(&pool, &profile_name, "invoices", "price").await;

    for (table, id) in [("customers", source), ("invoices", link), ("invoices", currency)] {
        let refused = remove(table, vec![id]).await.expect_err("a dependency must stay");
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{table}: {}", refused.message());
        assert!(refused.message().contains("Cascade"), "{}", refused.message());
    }

    let refused = delete_table(
        &pool,
        DeleteTableRequest {
            profile_name: profile_name.clone(),
            table_name: "customers".to_string(),
        },
        false,
    )
    .await
    .expect_err("a source table must stay");
    assert!(refused.message().contains("Cascade"), "{}", refused.message());

    remove("invoices", vec![link, currency, price])
        .await
        .expect("columns removed together do not hold each other back");
    remove("customers", vec![source])
        .await
        .expect("nothing depends on the source any more");
}

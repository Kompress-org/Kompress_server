use common::proto::komp_ac::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest, TableLink,
};
use common::proto::komp_ac::table_script::PostTableScriptRequest;
use common::proto::komp_ac::tables_data::{
    GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use prost_types::Value;
use prost_types::value::Kind;
use server::indexer::IndexCommand;
use server::table_definition::handlers::post_table_definition::post_table_definition;
use server::table_script::handlers::post_table_script::post_table_script;
use server::tables_data::handlers::get_table_data::get_table_data;
use server::tables_data::handlers::post_table_data::post_table_data;
use server::tables_data::handlers::put_table_data::put_table_data;
use sqlx::PgPool;
use std::collections::HashMap;
use tokio::sync::mpsc;

fn number_value(value: f64) -> Value {
    Value {
        kind: Some(Kind::NumberValue(value)),
    }
}

fn bool_value(value: bool) -> Value {
    Value {
        kind: Some(Kind::BoolValue(value)),
    }
}

fn indexer_channel() -> mpsc::Sender<IndexCommand> {
    let (tx, mut rx) = mpsc::channel(100);
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    tx
}

async fn table_id(pool: &PgPool, profile: &str, table: &str) -> i64 {
    sqlx::query_scalar(
        r#"SELECT td.id
           FROM table_definitions td
           JOIN schemas s ON s.id = td.schema_id
           WHERE s.name = $1 AND td.table_name = $2"#,
    )
    .bind(profile)
    .bind(table)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn total(pool: &PgPool, profile: &str, row_id: i64) -> String {
    get_table_data(
        pool,
        GetTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "invoice_line".to_string(),
            id: row_id,
        },
    )
    .await
    .unwrap()
    .data
    .get("total")
    .unwrap()
    .clone()
}

#[sqlx::test]
async fn derived_integer_recomputes_for_local_and_linked_changes(pool: PgPool) {
    let profile = "derived_integer";
    let indexer_tx = indexer_channel();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            fiscal_year_start_month: 1,
            profile_name: profile.to_string(),
            table_name: "item".to_string(),
            columns: vec![ColumnDefinition {
                name: "price".to_string(),
                field_type: "int".to_string(),
                rounding: MoneyRounding::None.into(),
                recompute_on_dependency_change: false,
            }],
            indexes: vec![],
            links: vec![],
            base_currency: String::new(),
            row_display_column: "id".to_string(),
        },
    )
    .await
    .unwrap();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            fiscal_year_start_month: 1,
            profile_name: profile.to_string(),
            table_name: "invoice_line".to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "quantity".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: false,
                },
                ColumnDefinition {
                    name: "total".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: true,
                },
            ],
            indexes: vec![],
            links: vec![TableLink {
                linked_table_name: "item".to_string(),
                required: true,
            }],
            base_currency: String::new(),
            row_display_column: "id".to_string(),
        },
    )
    .await
    .unwrap();

    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id(&pool, profile, "invoice_line").await,
            target_column: "total".to_string(),
            script: r#"(* (steel_get_column "item" "price") (steel_get_column "invoice_line" "quantity"))"#.to_string(),
            description: "Price multiplied by quantity".to_string(),
        },
    )
    .await
    .unwrap();

    let item = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "item".to_string(),
            data: HashMap::from([("price".to_string(), number_value(10.0))]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    let line = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "invoice_line".to_string(),
            data: HashMap::from([
                ("quantity".to_string(), number_value(2.0)),
                ("total".to_string(), number_value(20.0)),
                ("item_id".to_string(), number_value(item.inserted_id as f64)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(total(&pool, profile, line.inserted_id).await, "20");

    let item_update = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "item".to_string(),
            id: item.inserted_id,
            data: HashMap::from([("price".to_string(), number_value(12.0))]),
            expected_revision: item.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let line_revision = item_update
        .recomputed_rows
        .iter()
        .find(|row| row.table_name == "invoice_line" && row.row_id == line.inserted_id)
        .map(|row| row.row_revision)
        .expect("Item update should return the recomputed invoice line revision");
    assert_eq!(total(&pool, profile, line.inserted_id).await, "24");

    let line_update = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "invoice_line".to_string(),
            id: line.inserted_id,
            data: HashMap::from([
                ("quantity".to_string(), number_value(3.0)),
                ("total".to_string(), number_value(36.0)),
            ]),
            expected_revision: line_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(total(&pool, profile, line.inserted_id).await, "36");

    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "invoice_line".to_string(),
            id: line.inserted_id,
            data: HashMap::from([("total".to_string(), number_value(36.0))]),
            expected_revision: line_update.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
}

#[sqlx::test]
async fn post_rejects_deleted_row_when_derived_recomputation_is_required(pool: PgPool) {
    let profile = "deleted_derived_source";
    let indexer_tx = indexer_channel();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            fiscal_year_start_month: 1,
            profile_name: profile.to_string(),
            table_name: "line".to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "quantity".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: false,
                },
                ColumnDefinition {
                    name: "total".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    recompute_on_dependency_change: true,
                },
            ],
            indexes: vec![],
            links: vec![],
            base_currency: String::new(),
            row_display_column: "id".to_string(),
        },
    )
    .await
    .unwrap();

    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id(&pool, profile, "line").await,
            target_column: "total".to_string(),
            script: r#"(* (steel_get_column "line" "quantity") 2)"#.to_string(),
            description: "Quantity doubled".to_string(),
        },
    )
    .await
    .unwrap();

    let error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "line".to_string(),
            data: HashMap::from([
                ("quantity".to_string(), number_value(2.0)),
                ("total".to_string(), number_value(4.0)),
                ("deleted".to_string(), bool_value(true)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("required row 'line."));
    assert!(error.message().contains("is deleted"));
}

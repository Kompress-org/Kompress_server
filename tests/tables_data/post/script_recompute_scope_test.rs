use common::cell_input::value_writes;
use common::proto::kompress::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::kompress::table_script::PostTableScriptRequest;
use common::proto::kompress::tables_data::{
    SaveRowVersionRequest, GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::table_script::post_table_script;
use server::tables_data::save_row_version;
use server::tables_data::get_table_data;
use server::tables_data::post_table_data;
use server::tables_data::put_table_data;
use tokio::sync::mpsc;

fn number_value(value: i64) -> Value {
    Value {
        kind: Some(Kind::Integer(value)),
    }
}

fn indexer_channel() -> mpsc::Sender<IndexCommand> {
    let (tx, mut rx) = mpsc::channel(100);
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    tx
}

async fn table_id(pool: &DatabaseContext, profile: &str, table: &str) -> i64 {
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

async fn total(pool: &DatabaseContext, profile: &str, row_id: i64) -> String {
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
async fn linked_changes_do_not_recompute_but_owner_put_still_runs_script(pool: sqlx::PgPool) {
    let pool = crate::common::start_like_server(pool).await;
    let profile = "script_recompute_scope";
    let indexer_tx = indexer_channel();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile.to_string(),
            table_name: "item".to_string(),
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
                name: "price".to_string(),
                field_type: "int".to_string(),
                rounding: MoneyRounding::None.into(),
                currency: String::new(),
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile.to_string(),
            table_name: "invoice_line".to_string(),
            columns: vec![
                ColumnDefinition {
                    link_conditions: Vec::new(),
                    link_mode: common::proto::kompress::table_definition::LinkMode::Copied as i32,
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    child_reference: None,
                    accounting: None,
                    exchange_rate: None,
                    required: false,
                    unique: false,
                    name: "item".into(),
                    field_type: "link(item)".into(),
                    rounding: 0,
                    quantity_ledger: false,
                    boolean_ledger: 0,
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
                    name: "quantity".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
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
                    name: "total".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    currency: String::new(),
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id(&pool, profile, "invoice_line").await,
            target_column: "total".to_string(),
            script: r#"(decimal-mul (steel_get_column "item" "price") (steel_get_column "quantity"))"#.to_string(),
            description: "Price multiplied by quantity".to_string(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap();

    let item = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "item".to_string(),
            data: value_writes([("price".to_string(), number_value(10))]),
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
            data: value_writes([
                ("quantity".to_string(), number_value(2)),
                ("total".to_string(), number_value(20)),
                ("item".to_string(), crate::common::link_cell(item.inserted_id)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    let archived = save_row_version(
        &pool,
        SaveRowVersionRequest {
            profile_name: profile.to_string(),
            table_name: "item".to_string(),
            id: item.inserted_id,
            expected_revision: item.row_revision,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();

    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "item".to_string(),
            id: item.inserted_id,
            data: value_writes([("price".to_string(), number_value(12))]),
            expected_revision: archived.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(total(&pool, profile, line.inserted_id).await, "20");

    let line_update = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: "invoice_line".to_string(),
            id: line.inserted_id,
            data: value_writes([
                ("quantity".to_string(), number_value(3)),
                ("total".to_string(), number_value(30)),
            ]),
            expected_revision: line.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    assert_eq!(line_update.updated_id, line.inserted_id);
    assert_eq!(total(&pool, profile, line.inserted_id).await, "30");
}

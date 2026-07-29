use common::proto::komp_ac::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest, TableLink,
};
use common::proto::komp_ac::table_script::PostTableScriptRequest;
use common::proto::komp_ac::table_structure::GetTableStructureRequest;
use common::proto::komp_ac::tables_data::{
    DeleteTableDataRequest, GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use prost_types::Value;
use prost_types::value::Kind;
use server::indexer::IndexCommand;
use server::table_definition::handlers::post_table_definition::post_table_definition;
use server::table_script::handlers::post_table_script::post_table_script;
use server::table_structure::handlers::get_table_structure;
use server::tables_data::handlers::get_table_data::get_table_data;
use server::tables_data::handlers::delete_table_data::delete_table_data;
use server::tables_data::handlers::post_table_data::post_table_data;
use server::tables_data::handlers::put_table_data::put_table_data;
use sqlx::PgPool;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tonic::Code;

fn number_value(value: f64) -> Value {
    Value {
        kind: Some(Kind::NumberValue(value)),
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

#[sqlx::test]
async fn quantity_ledger_column_is_zero_read_only_and_cannot_own_a_script(pool: PgPool) {
    let profile = "quantity_ledger_column";
    let table = "products";
    let indexer_tx = indexer_channel();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            profile_name: profile.to_string(),
            table_name: table.to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                },
                ColumnDefinition {
                    name: "stock".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: true,
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let structure = get_table_structure(
        &pool,
        GetTableStructureRequest {
            profile_name: profile.to_string(),
            table_names: vec![table.to_string()],
        },
    )
    .await
    .unwrap();
    let stock = structure.table_structures[table]
        .columns
        .iter()
        .find(|column| column.name == "stock")
        .unwrap();
    assert!(stock.quantity_ledger);
    assert!(stock.read_only);
    assert!(!stock.is_nullable);

    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
            data: HashMap::from([(
                "name".to_string(),
                Value {
                    kind: Some(Kind::StringValue("Chair".to_string())),
                },
            )]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let row = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
            id: inserted.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(row.data["stock"], "0");

    let post_error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
            data: HashMap::from([
                (
                    "name".to_string(),
                    Value {
                        kind: Some(Kind::StringValue("Desk".to_string())),
                    },
                ),
                ("stock".to_string(), number_value(5.0)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap_err();
    assert_eq!(post_error.code(), Code::InvalidArgument);

    let put_error = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
            id: inserted.inserted_id,
            data: HashMap::from([("stock".to_string(), number_value(5.0))]),
            expected_revision: inserted.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap_err();
    assert_eq!(put_error.code(), Code::InvalidArgument);

    let script_error = post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id(&pool, profile, table).await,
            target_column: "stock".to_string(),
            script: "1".to_string(),
            description: String::new(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(script_error.code(), Code::InvalidArgument);
}

#[sqlx::test]
async fn steel_quantity_effects_follow_fk_and_reconcile_source_contribution(pool: PgPool) {
    let profile = "quantity_effect";
    let product_table = "product";
    let delivery_table = "delivery";
    let indexer_tx = indexer_channel();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            profile_name: profile.to_string(),
            table_name: product_table.to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                },
                ColumnDefinition {
                    name: "stock".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: true,
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            columns: vec![
                ColumnDefinition {
                    name: "quantity".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                },
                ColumnDefinition {
                    name: "processed".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                },
            ],
            links: vec![TableLink {
                linked_table_name: product_table.to_string(),
                required: true,
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_script(
        &pool,
        PostTableScriptRequest {
            table_definition_id: table_id(&pool, profile, delivery_table).await,
            target_column: "processed".to_string(),
            script: r#"(quantity-add "product" "stock" (steel_get_column "delivery" "quantity"))"#
                .to_string(),
            description: String::new(),
        },
    )
    .await
    .unwrap();

    let first_product = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: product_table.to_string(),
            data: HashMap::from([(
                "name".to_string(),
                Value {
                    kind: Some(Kind::StringValue("Chair".to_string())),
                },
            )]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let second_product = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: product_table.to_string(),
            data: HashMap::from([(
                "name".to_string(),
                Value {
                    kind: Some(Kind::StringValue("Desk".to_string())),
                },
            )]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let delivery = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            data: HashMap::from([
                ("quantity".to_string(), number_value(5.0)),
                ("processed".to_string(), number_value(5.0)),
                (
                    "product_id".to_string(),
                    number_value(first_product.inserted_id as f64),
                ),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(
        get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile.to_string(),
                table_name: product_table.to_string(),
                id: first_product.inserted_id,
            },
        )
        .await
        .unwrap()
        .data["stock"],
        "5"
    );

    let updated = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            id: delivery.inserted_id,
            data: HashMap::from([
                ("quantity".to_string(), number_value(8.0)),
                ("processed".to_string(), number_value(8.0)),
            ]),
            expected_revision: delivery.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(
        get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile.to_string(),
                table_name: product_table.to_string(),
                id: first_product.inserted_id,
            },
        )
        .await
        .unwrap()
        .data["stock"],
        "8"
    );
    let ledger_count_before_rerun = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*) FROM "quantity_effect"."quantity_ledger"
           WHERE name LIKE 'column:%'"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let unchanged = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            id: delivery.inserted_id,
            data: HashMap::from([
                ("quantity".to_string(), number_value(8.0)),
                ("processed".to_string(), number_value(8.0)),
            ]),
            expected_revision: updated.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let ledger_count_after_rerun = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*) FROM "quantity_effect"."quantity_ledger"
           WHERE name LIKE 'column:%'"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ledger_count_after_rerun, ledger_count_before_rerun);

    let moved = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            id: delivery.inserted_id,
            data: HashMap::from([(
                "product_id".to_string(),
                number_value(second_product.inserted_id as f64),
            )]),
            expected_revision: unchanged.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(
        get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile.to_string(),
                table_name: product_table.to_string(),
                id: first_product.inserted_id,
            },
        )
        .await
        .unwrap()
        .data["stock"],
        "0"
    );
    assert_eq!(
        get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile.to_string(),
                table_name: product_table.to_string(),
                id: second_product.inserted_id,
            },
        )
        .await
        .unwrap()
        .data["stock"],
        "8"
    );

    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            record_id: delivery.inserted_id,
            expected_revision: moved.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    assert_eq!(
        get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile.to_string(),
                table_name: product_table.to_string(),
                id: second_product.inserted_id,
            },
        )
        .await
        .unwrap()
        .data["stock"],
        "0"
    );
}

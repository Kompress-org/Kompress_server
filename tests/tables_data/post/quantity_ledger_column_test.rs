use common::cell_input::value_writes;
use common::proto::kompress::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::kompress::table_script::PostTableScriptRequest;
use common::proto::kompress::table_structure::GetTableStructureRequest;
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::table_script::post_table_script;
use server::table_structure::get_table_structure;
use server::tables_data::delete_table_data;
use server::tables_data::get_table_data;
use server::tables_data::post_table_data;
use server::tables_data::put_table_data;
use std::sync::Arc;
use tokio::sync::{Barrier, mpsc};
use tonic::Code;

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

async fn post_concurrent_deliveries(
    pool: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    profile: &str,
    delivery_table: &str,
    product_ids: &[i64],
    deliveries_per_product: usize,
) {
    let request_count = product_ids.len() * deliveries_per_product;
    let barrier = Arc::new(Barrier::new(request_count));
    let mut tasks = Vec::with_capacity(request_count);
    for product_id in product_ids {
        for _ in 0..deliveries_per_product {
            let pool = pool.clone();
            let indexer_tx = indexer_tx.clone();
            let profile = profile.to_string();
            let delivery_table = delivery_table.to_string();
            let product_id = *product_id;
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                post_table_data(
                    &pool,
                    PostTableDataRequest {
                        profile_name: profile,
                        table_name: delivery_table,
                        data: value_writes([
                            ("quantity".to_string(), number_value(1)),
                            ("processed".to_string(), number_value(1)),
                            ("product".to_string(), crate::common::link_cell(product_id)),
                        ]),
                    },
                    &indexer_tx,
                )
                .await
            }));
        }
    }

    let results = tokio::time::timeout(
        std::time::Duration::from_secs(120),
        futures::future::join_all(tasks),
    )
    .await
    .expect("concurrent quantity-effect inserts must finish");
    let errors = results
        .into_iter()
        .enumerate()
        .filter_map(|(index, result)| match result {
            Ok(Ok(_)) => None,
            Ok(Err(error)) => Some(format!("request {index}: {error}")),
            Err(error) => Some(format!("task {index}: {error}")),
        })
        .collect::<Vec<_>>();
    assert!(
        errors.is_empty(),
        "all concurrent quantity-effect inserts must succeed: {errors:#?}"
    );
}

#[sqlx::test]
async fn quantity_ledger_column_is_zero_read_only_and_cannot_own_a_script(pool: sqlx::PgPool) {
    let pool = crate::common::start_like_server(pool).await;
    let profile = "quantity_ledger_column";
    let table = "products";
    let indexer_tx = indexer_channel();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile.to_string(),
            table_name: table.to_string(),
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
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                    rounding: MoneyRounding::None.into(),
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
                    name: "stock".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: true,
                    boolean_ledger: 0,
                    currency: String::new(),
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
            data: value_writes([(
                "name".to_string(),
                Value {
                    kind: Some(Kind::Text("Chair".to_string())),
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
            data: value_writes([
                (
                    "name".to_string(),
                    Value {
                        kind: Some(Kind::Text("Desk".to_string())),
                    },
                ),
                ("stock".to_string(), number_value(5)),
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
            data: value_writes([("stock".to_string(), number_value(5))]),
            expected_revision: inserted.record_revision,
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
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(script_error.code(), Code::InvalidArgument);
}

#[sqlx::test]
#[serial]
async fn concurrent_quantity_effect_inserts_preserve_every_contribution_and_balance(
    pool: sqlx::PgPool,
) {
    let pool = crate::common::start_like_server(pool).await;
    const SAME_PRODUCT_DELIVERIES: usize = 32;
    const DISTRIBUTED_PRODUCTS: usize = 8;
    const DELIVERIES_PER_DISTRIBUTED_PRODUCT: usize = 8;

    let profile = "quantity_effect_concurrency";
    let product_table = "product";
    let delivery_table = "delivery";
    let indexer_tx = indexer_channel();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile.to_string(),
            table_name: product_table.to_string(),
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
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                    rounding: MoneyRounding::None.into(),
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
                    name: "stock".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: true,
                    boolean_ledger: 0,
                    currency: String::new(),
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
            global: false,
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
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
                    name: product_table.to_string(),
                    field_type: format!("link({})", product_table),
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
                    name: "quantity".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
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
                    name: "processed".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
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
            table_definition_id: table_id(&pool, profile, delivery_table).await,
            target_column: "processed".to_string(),
            script: r#"(quantity-add "product" "stock" (steel_get_column "quantity"))"#
                .to_string(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap();

    let mut product_ids = Vec::with_capacity(DISTRIBUTED_PRODUCTS + 1);
    for index in 0..=DISTRIBUTED_PRODUCTS {
        let product = post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.to_string(),
                table_name: product_table.to_string(),
                data: value_writes([(
                    "name".to_string(),
                    Value {
                        kind: Some(Kind::Text(format!("Product {index}"))),
                    },
                )]),
            },
            &indexer_tx,
        )
        .await
        .unwrap();
        product_ids.push(product.inserted_id);
    }

    post_concurrent_deliveries(
        &pool,
        &indexer_tx,
        profile,
        delivery_table,
        &product_ids[..1],
        SAME_PRODUCT_DELIVERIES,
    )
    .await;
    for _ in 0..4 {
        post_concurrent_deliveries(
            &pool,
            &indexer_tx,
            profile,
            delivery_table,
            &product_ids[1..],
            DELIVERIES_PER_DISTRIBUTED_PRODUCT / 4,
        )
        .await;
    }

    let same_product = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.to_string(),
            table_name: product_table.to_string(),
            id: product_ids[0],
        },
    )
    .await
    .unwrap();
    assert_eq!(
        same_product.data["stock"],
        SAME_PRODUCT_DELIVERIES.to_string()
    );
    for product_id in &product_ids[1..] {
        let product = get_table_data(
            &pool,
            GetTableDataRequest {
                profile_name: profile.to_string(),
                table_name: product_table.to_string(),
                id: *product_id,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            product.data["stock"],
            DELIVERIES_PER_DISTRIBUTED_PRODUCT.to_string()
        );
    }

    let expected_deliveries =
        SAME_PRODUCT_DELIVERIES + DISTRIBUTED_PRODUCTS * DELIVERIES_PER_DISTRIBUTED_PRODUCT;
    let delivery_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*) FROM "quantity_effect_concurrency"."delivery"
           WHERE deleted = FALSE"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(delivery_count, expected_deliveries as i64);

    let contribution_count =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger_contributions")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(contribution_count, expected_deliveries as i64);
    let contribution_totals = sqlx::query_as::<_, (i64, i64, i64)>(
        r#"SELECT target_row_id, COUNT(*), SUM(signed_amount)::BIGINT
           FROM quantity_ledger_contributions
           GROUP BY target_row_id
           ORDER BY target_row_id"#,
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(contribution_totals.len(), product_ids.len());
    for (product_id, contribution_count, contribution_total) in contribution_totals {
        let expected = if product_id == product_ids[0] {
            SAME_PRODUCT_DELIVERIES
        } else {
            DELIVERIES_PER_DISTRIBUTED_PRODUCT
        };
        assert_eq!(contribution_count, expected as i64);
        assert_eq!(contribution_total, expected as i64);
    }

    let ledger_totals = sqlx::query_as::<_, (i64, i64)>(
        r#"SELECT COUNT(*), COALESCE(SUM(added_amount), 0)::BIGINT
           FROM quantity_ledger
           WHERE schema_id = (SELECT id FROM schemas WHERE name = 'quantity_effect_concurrency') AND name LIKE 'column:%'"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ledger_totals.0, expected_deliveries as i64);
    assert_eq!(ledger_totals.1, expected_deliveries as i64);
    let mut latest_ledger_balances = sqlx::query_scalar::<_, i64>(
        r#"SELECT balance::BIGINT
           FROM (
               SELECT DISTINCT ON (name) name, balance
               FROM quantity_ledger
               WHERE schema_id = (SELECT id FROM schemas WHERE name = 'quantity_effect_concurrency') AND name LIKE 'column:%'
               ORDER BY name, id DESC
           ) latest"#,
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    latest_ledger_balances.sort_unstable();
    let mut expected_balances =
        vec![DELIVERIES_PER_DISTRIBUTED_PRODUCT as i64; DISTRIBUTED_PRODUCTS];
    expected_balances.push(SAME_PRODUCT_DELIVERIES as i64);
    expected_balances.sort_unstable();
    assert_eq!(latest_ledger_balances, expected_balances);
}

#[sqlx::test]
#[serial_test::serial(db)]
async fn steel_quantity_effects_follow_fk_and_reconcile_source_contribution(pool: sqlx::PgPool) {
    let pool = crate::common::start_like_server(pool).await;
    let profile = "quantity_effect";
    let product_table = "product";
    let delivery_table = "delivery";
    let indexer_tx = indexer_channel();

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            rate_source_id: String::new(),
            global: false,
            accounting_currency: String::new(),
            profile_name: profile.to_string(),
            table_name: product_table.to_string(),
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
                    name: "name".to_string(),
                    field_type: "text".to_string(),
                    rounding: MoneyRounding::None.into(),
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
                    name: "stock".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: true,
                    boolean_ledger: 0,
                    currency: String::new(),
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
            global: false,
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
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
                    name: product_table.to_string(),
                    field_type: format!("link({})", product_table),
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
                    name: "quantity".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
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
                    name: "processed".to_string(),
                    field_type: "int".to_string(),
                    rounding: MoneyRounding::None.into(),
                    quantity_ledger: false,
                    boolean_ledger: 0,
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
            table_definition_id: table_id(&pool, profile, delivery_table).await,
            target_column: "processed".to_string(),
            script: r#"(quantity-add "product" "stock" (steel_get_column "quantity"))"#
                .to_string(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .unwrap();

    let first_product = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: product_table.to_string(),
            data: value_writes([(
                "name".to_string(),
                Value {
                    kind: Some(Kind::Text("Chair".to_string())),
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
            data: value_writes([(
                "name".to_string(),
                Value {
                    kind: Some(Kind::Text("Desk".to_string())),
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
            data: value_writes([
                ("quantity".to_string(), number_value(80)),
                ("processed".to_string(), number_value(80)),
                (
                    "product".to_string(),
                    crate::common::link_cell(first_product.inserted_id),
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
        "80"
    );

    let mut sources = vec![(delivery.inserted_id, delivery.record_revision)];
    assert_effect_history(&pool, profile, &sources, &[(80, None, 80)]).await;

    let updated = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            id: delivery.inserted_id,
            data: value_writes([
                ("quantity".to_string(), number_value(70)),
                ("processed".to_string(), number_value(70)),
            ]),
            expected_revision: delivery.record_revision,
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
        "70"
    );
    sources.extend([(delivery.inserted_id, updated.record_revision); 2]);
    assert_effect_history(&pool, profile, &sources, &[(80, None, 80), (-80, Some(0), 0), (70, Some(0), 70)]).await;
    let updated = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            id: delivery.inserted_id,
            data: value_writes([
                ("quantity".to_string(), number_value(75)),
                ("processed".to_string(), number_value(75)),
            ]),
            expected_revision: updated.record_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    sources.extend([(delivery.inserted_id, updated.record_revision); 2]);
    assert_effect_history(&pool, profile, &sources, &[
        (80, None, 80), (-80, Some(0), 0), (70, Some(0), 70),
        (-70, Some(0), 0), (75, Some(0), 75),
    ]).await;
    assert_eq!(
        get_table_data(&pool, GetTableDataRequest {
            profile_name: profile.to_string(),
            table_name: product_table.to_string(),
            id: first_product.inserted_id,
        }).await.unwrap().data["stock"],
        "75"
    );
    let ledger_count_before_rerun = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*) FROM quantity_ledger
           WHERE schema_id = (SELECT id FROM schemas WHERE name = 'quantity_effect') AND name LIKE 'column:%'"#,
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
            data: value_writes([
                ("quantity".to_string(), number_value(75)),
                ("processed".to_string(), number_value(75)),
            ]),
            expected_revision: updated.record_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap();
    let ledger_count_after_rerun = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*) FROM quantity_ledger
           WHERE schema_id = (SELECT id FROM schemas WHERE name = 'quantity_effect') AND name LIKE 'column:%'"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ledger_count_after_rerun, ledger_count_before_rerun);

    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            record_id: delivery.inserted_id,
            expected_revision: unchanged.record_revision,
        },
        &indexer_tx,
        None,
    )
    .await
    .unwrap();
    sources.push((delivery.inserted_id, unchanged.record_revision + 1));
    assert_effect_history(&pool, profile, &sources, &[
        (80, None, 80), (-80, Some(0), 0), (70, Some(0), 70),
        (-70, Some(0), 0), (75, Some(0), 75), (-75, Some(0), 0),
    ]).await;
    assert_eq!(
        get_table_data(&pool, GetTableDataRequest {
            profile_name: profile.to_string(),
            table_name: product_table.to_string(),
            id: first_product.inserted_id,
        }).await.unwrap().data["stock"],
        "0"
    );
    let delivery = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            data: value_writes([
                ("quantity".to_string(), number_value(70)),
                ("processed".to_string(), number_value(70)),
                ("product".to_string(), crate::common::link_cell(first_product.inserted_id)),
            ]),
        },
        &indexer_tx,
    )
    .await
    .unwrap();

    let moved = crate::common::reviewed_update(
        &pool,
        PutTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            id: delivery.inserted_id,
            data: value_writes([(
                "product".to_string(),
                crate::common::link_cell(second_product.inserted_id),
            )]),
            expected_revision: delivery.record_revision,
        },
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
        "70"
    );

    sources.push((delivery.inserted_id, delivery.record_revision));
    sources.extend([(delivery.inserted_id, moved.record_revision); 2]);
    assert_effect_history(&pool, profile, &sources, &[
        (80, None, 80), (-80, Some(0), 0), (70, Some(0), 70),
        (-70, Some(0), 0), (75, Some(0), 75), (-75, Some(0), 0),
        (70, None, 70), (-70, Some(6), 0), (70, None, 70),
    ]).await;

    delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile.to_string(),
            table_name: delivery_table.to_string(),
            record_id: delivery.inserted_id,
            expected_revision: moved.record_revision,
        },
        &indexer_tx,
        None,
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
    sources.push((delivery.inserted_id, moved.record_revision + 1));
    assert_effect_history(&pool, profile, &sources, &[
        (80, None, 80), (-80, Some(0), 0), (70, Some(0), 70),
        (-70, Some(0), 0), (75, Some(0), 75), (-75, Some(0), 0),
        (70, None, 70), (-70, Some(6), 0), (70, None, 70), (-70, Some(8), 0),
    ]).await;
}

async fn assert_effect_history(
    pool: &DatabaseContext,
    profile: &str,
    sources: &[(i64, i64)],
    expected: &[(i64, Option<usize>, i64)],
) {
    let source_table_id = table_id(pool, profile, "delivery").await;
    let script_id = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_scripts WHERE table_definitions_id = $1",
    )
    .bind(source_table_id)
    .fetch_one(pool)
    .await
    .unwrap();
    let rows = sqlx::query_as::<_, (i64, i64, Option<i64>, i64, Option<i64>, Option<i64>, Option<i64>, Option<i64>, Option<i32>)>(
        "SELECT id, (COALESCE(added_amount, 0) - COALESCE(subtracted_amount, 0))::BIGINT,
                corrects_entry_id, balance::BIGINT, source_table_definition_id, source_row_id,
                source_row_revision, source_script_id, source_effect_index
         FROM quantity_ledger
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND name LIKE 'column:%'
         ORDER BY id",
    )
    .bind(profile)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), expected.len());
    assert_eq!(rows.len(), sources.len());
    for ((row, (amount, original, balance)), (source_row_id, revision)) in rows.iter().zip(expected).zip(sources) {
        assert_eq!(
            (row.4, row.5, row.6, row.7, row.8),
            (Some(source_table_id), Some(*source_row_id), Some(*revision), Some(script_id), Some(0)),
        );
        assert_eq!((row.1, row.2, row.3), (*amount, original.map(|index| rows[index].0), *balance));
    }
    let contributions = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT contribution.entry_id
         FROM quantity_ledger_contributions contribution
         JOIN table_definitions source ON source.id = contribution.source_table_definition_id
         WHERE source.schema_id = (SELECT id FROM schemas WHERE name = $1)",
    )
    .bind(profile)
    .fetch_all(pool)
    .await
    .unwrap();
    let (_, original, balance) = expected.last().unwrap();
    if *balance == 0 {
        assert!(contributions.is_empty());
    } else {
        let original = original.unwrap_or(rows.len() - 1);
        assert_eq!(contributions, vec![Some(rows[original].0)]);
    }
}

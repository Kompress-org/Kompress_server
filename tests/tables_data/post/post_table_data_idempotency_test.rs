use common::proto::komp_ac::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest, TableLink,
};
use common::proto::komp_ac::table_script::PostTableScriptRequest;
use common::proto::komp_ac::tables_data::{GetTableDataRequest, PostTableDataRequest};
use jiff::Timestamp;
use prost_types::Value;
use prost_types::value::Kind;
use serial_test::serial;
use server::indexer::IndexCommand;
use server::table_definition::handlers::post_table_definition::post_table_definition;
use server::table_script::handlers::post_table_script::post_table_script;
use server::tables_data::handlers::{
    get_table_data, post_table_data, post_table_data_idempotent_for_timezone,
};
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Barrier, mpsc};
use tonic::Code;
use uuid::Uuid;

const PROFILE: &str = "post_idempotency";
const PRODUCT_TABLE: &str = "product";
const DELIVERY_TABLE: &str = "delivery";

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

async fn table_id(pool: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar(
        r#"SELECT td.id
           FROM table_definitions td
           JOIN schemas s ON s.id = td.schema_id
           WHERE s.name = $1 AND td.table_name = $2"#,
    )
    .bind(PROFILE)
    .bind(table)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn setup_quantity_tables(
    pool: &PgPool,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> i64 {
    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            accounting_currency: "EUR".into(),
            profile_name: PROFILE.to_string(),
            table_name: PRODUCT_TABLE.to_string(),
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
        pool,
        PostTableDefinitionRequest {
            profile_name: PROFILE.to_string(),
            table_name: DELIVERY_TABLE.to_string(),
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
                linked_table_name: PRODUCT_TABLE.to_string(),
                required: true,
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    post_table_script(
        pool,
        PostTableScriptRequest {
            table_definition_id: table_id(pool, DELIVERY_TABLE).await,
            target_column: "processed".to_string(),
            script:
                r#"(quantity-add "product" "stock" (steel_get_column "delivery" "quantity"))"#
                    .to_string(),
            description: String::new(),
        },
    )
    .await
    .unwrap();

    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: PRODUCT_TABLE.to_string(),
            data: HashMap::from([(
                "name".to_string(),
                Value {
                    kind: Some(Kind::StringValue("Product".to_string())),
                },
            )]),
        },
        indexer_tx,
    )
    .await
    .unwrap()
    .inserted_id
}

fn delivery_request(product_id: i64, quantity: i64, processed: i64) -> PostTableDataRequest {
    PostTableDataRequest {
        profile_name: PROFILE.to_string(),
        table_name: DELIVERY_TABLE.to_string(),
        data: HashMap::from([
            ("quantity".to_string(), number_value(quantity as f64)),
            ("processed".to_string(), number_value(processed as f64)),
            (
                "product_id".to_string(),
                number_value(product_id as f64),
            ),
        ]),
    }
}

async fn assert_single_effect(pool: &PgPool, product_id: i64, expected_stock: i64) {
    let delivery_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*) FROM "post_idempotency"."delivery" WHERE deleted = FALSE"#,
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(delivery_count, 1, "retry must not create a second source row");

    let contributions =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger_script_contributions")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(
        contributions, 1,
        "retry must not create a second quantity contribution"
    );

    let ledger_entries = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*) FROM "post_idempotency"."quantity_ledger"
           WHERE name LIKE 'column:%'"#,
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        ledger_entries, 1,
        "retry must not create a second ledger entry"
    );

    let stock = get_table_data(
        pool,
        GetTableDataRequest {
            profile_name: PROFILE.to_string(),
            table_name: PRODUCT_TABLE.to_string(),
            id: product_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        stock.data["stock"],
        expected_stock.to_string(),
        "retry must change stock only once"
    );
}

#[sqlx::test]
#[serial]
async fn retry_after_lost_response_returns_original_result_without_duplicate_effect(pool: PgPool) {
    let indexer_tx = indexer_channel();
    let product_id = setup_quantity_tables(&pool, &indexer_tx).await;
    let key = Uuid::new_v4();
    let operation_created_at = Timestamp::now();
    let request = delivery_request(product_id, 5, 5);

    let committed_response = post_table_data_idempotent_for_timezone(
        &pool,
        request.clone(),
        Uuid::nil(),
        key,
        operation_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap();

    let retry_response = post_table_data_idempotent_for_timezone(
        &pool,
        request,
        Uuid::nil(),
        key,
        operation_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap();

    assert_eq!(retry_response.inserted_id, committed_response.inserted_id);
    assert_eq!(retry_response.row_revision, committed_response.row_revision);
    assert_single_effect(&pool, product_id, 5).await;
}

#[sqlx::test]
#[serial]
async fn concurrent_retries_with_one_key_commit_exactly_once(pool: PgPool) {
    const RETRIES: usize = 8;

    let indexer_tx = indexer_channel();
    let product_id = setup_quantity_tables(&pool, &indexer_tx).await;
    let key = Uuid::new_v4();
    let operation_created_at = Timestamp::now();
    let barrier = Arc::new(Barrier::new(RETRIES));
    let mut tasks = Vec::with_capacity(RETRIES);

    for _ in 0..RETRIES {
        let pool = pool.clone();
        let indexer_tx = indexer_tx.clone();
        let barrier = barrier.clone();
        let request = delivery_request(product_id, 7, 7);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            post_table_data_idempotent_for_timezone(
                &pool,
                request,
                Uuid::nil(),
                key,
                operation_created_at,
                &indexer_tx,
                "UTC",
                None,
            )
            .await
        }));
    }

    let responses = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        futures::future::join_all(tasks),
    )
    .await
    .expect("concurrent retries must finish")
    .into_iter()
    .map(|result| result.unwrap().unwrap())
    .collect::<Vec<_>>();
    assert!(
        responses
            .iter()
            .all(|response| response.inserted_id == responses[0].inserted_id)
    );
    assert_single_effect(&pool, product_id, 7).await;
}

#[sqlx::test]
#[serial]
async fn reusing_key_for_changed_payload_is_rejected_without_second_effect(pool: PgPool) {
    let indexer_tx = indexer_channel();
    let product_id = setup_quantity_tables(&pool, &indexer_tx).await;
    let key = Uuid::new_v4();
    let operation_created_at = Timestamp::now();

    post_table_data_idempotent_for_timezone(
        &pool,
        delivery_request(product_id, 2, 2),
        Uuid::nil(),
        key,
        operation_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap();
    let error = post_table_data_idempotent_for_timezone(
        &pool,
        delivery_request(product_id, 9, 9),
        Uuid::nil(),
        key,
        operation_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_single_effect(&pool, product_id, 2).await;
}

#[sqlx::test]
#[serial]
async fn retry_must_preserve_original_operation_timestamp(pool: PgPool) {
    let indexer_tx = indexer_channel();
    let product_id = setup_quantity_tables(&pool, &indexer_tx).await;
    let key = Uuid::new_v4();
    let original_created_at = "2026-07-30T12:00:00Z".parse::<Timestamp>().unwrap();
    let changed_created_at = "2026-07-30T12:00:01Z".parse::<Timestamp>().unwrap();
    let request = delivery_request(product_id, 4, 4);

    post_table_data_idempotent_for_timezone(
        &pool,
        request.clone(),
        Uuid::nil(),
        key,
        original_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap();
    let error = post_table_data_idempotent_for_timezone(
        &pool,
        request,
        Uuid::nil(),
        key,
        changed_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_single_effect(&pool, product_id, 4).await;
}

#[sqlx::test]
#[serial]
async fn same_key_is_isolated_between_authenticated_actors(pool: PgPool) {
    let indexer_tx = indexer_channel();
    let product_id = setup_quantity_tables(&pool, &indexer_tx).await;
    let key = Uuid::new_v4();
    let operation_created_at = Timestamp::now();
    let request = delivery_request(product_id, 1, 1);

    let first = post_table_data_idempotent_for_timezone(
        &pool,
        request.clone(),
        Uuid::new_v4(),
        key,
        operation_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap();
    let second = post_table_data_idempotent_for_timezone(
        &pool,
        request,
        Uuid::new_v4(),
        key,
        operation_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap();

    assert_ne!(first.inserted_id, second.inserted_id);
    let delivery_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*) FROM "post_idempotency"."delivery" WHERE deleted = FALSE"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(delivery_count, 2);
}

#[sqlx::test]
#[serial]
async fn rolled_back_attempt_does_not_consume_idempotency_key(pool: PgPool) {
    let indexer_tx = indexer_channel();
    let product_id = setup_quantity_tables(&pool, &indexer_tx).await;
    let key = Uuid::new_v4();
    let operation_created_at = Timestamp::now();

    let error = post_table_data_idempotent_for_timezone(
        &pool,
        delivery_request(product_id, 3, 99),
        Uuid::nil(),
        key,
        operation_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);

    post_table_data_idempotent_for_timezone(
        &pool,
        delivery_request(product_id, 3, 3),
        Uuid::nil(),
        key,
        operation_created_at,
        &indexer_tx,
        "UTC",
        None,
    )
    .await
    .unwrap();
    assert_single_effect(&pool, product_id, 3).await;
}

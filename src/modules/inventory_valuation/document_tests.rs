use std::collections::HashMap;

use common::proto::komp_ac::{
    inventory_valuation as wire, table_definition as td, tables_data as data,
};
use prost_types::{Value, value::Kind};
use sqlx::PgPool;
use tonic::Status;
use uuid::Uuid;

use super::configuration_tests::save;

fn text(value: impl ToString) -> Value {
    Value {
        kind: Some(Kind::StringValue(value.to_string())),
    }
}

fn flag(value: bool) -> Value {
    Value {
        kind: Some(Kind::BoolValue(value)),
    }
}

fn column(name: &str, kind: &str) -> td::ColumnDefinition {
    td::ColumnDefinition {
        name: name.into(),
        field_type: kind.into(),
        ..Default::default()
    }
}

async fn table(pool: &PgPool, name: &str, columns: Vec<td::ColumnDefinition>) -> i64 {
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    crate::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "inventory_first".into(),
            table_name: name.into(),
            columns,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    sqlx::query_scalar("SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = 'inventory_first' AND definition.table_name = $1")
        .bind(name).fetch_one(pool).await.unwrap()
}

async fn mapping(pool: &PgPool, table: i64, name: &str) -> i64 {
    sqlx::query_scalar("SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2")
        .bind(table).bind(name).fetch_one(pool).await.unwrap()
}

async fn setup_binding(pool: &PgPool, actor: Uuid, name: &str, effect: &str) -> i64 {
    let header_name = format!("{name}_headers");
    let header = table(
        pool,
        &header_name,
        vec![
            column("business_date", "DATE"),
            column("posted", "BOOLEAN"),
            column("note", "TEXT"),
        ],
    )
    .await;
    let mut amount = column("accepted_cost", "MONEY");
    amount.currency = "EUR".into();
    let source = table(
        pool,
        name,
        vec![
            column("document", &format!("LINK({header_name})")),
            column("item", "LINK(items)"),
            column("quantity", "NUMERIC"),
            amount,
            column("note", "TEXT"),
        ],
    )
    .await;
    let mut fields = HashMap::from([
        ("name".into(), text(name)),
        ("source_table_id".into(), text(source)),
        ("header_table_id".into(), text(header)),
        ("effect".into(), text(effect)),
        ("posting_trigger".into(), text("boolean_transition")),
        ("amount_semantics".into(), text("line_total")),
        ("ownership".into(), text("profile_owned")),
        ("base_unit".into(), text("kg")),
        ("input_unit".into(), text("kg")),
        ("unit_numerator".into(), text("1")),
        ("unit_denominator".into(), text("1")),
        ("enabled".into(), flag(true)),
    ]);
    for (role, table, column) in [
        ("header_link_column_id", source, "document"),
        ("item_column_id", source, "item"),
        ("quantity_column_id", source, "quantity"),
        ("amount_column_id", source, "accepted_cost"),
        ("date_column_id", header, "business_date"),
        ("posting_column_id", header, "posted"),
    ] {
        fields.insert(role.into(), text(mapping(pool, table, column).await));
    }
    save(
        pool,
        actor,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "inventory_bindings".into(),
            data: fields,
        },
    )
    .await
    .unwrap()
    .inserted_id
}

async fn header(pool: &PgPool, actor: Uuid, name: &str, day: &str) -> i64 {
    save(
        pool,
        actor,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: format!("{name}_headers"),
            data: HashMap::from([
                ("business_date".into(), text(day)),
                ("posted".into(), flag(false)),
                ("note".into(), text("draft")),
            ]),
        },
    )
    .await
    .unwrap()
    .inserted_id
}

async fn line(
    pool: &PgPool,
    actor: Uuid,
    name: &str,
    document: i64,
    item: &str,
    quantity: &str,
    cost: &str,
) -> Result<i64, Status> {
    save(
        pool,
        actor,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: name.into(),
            data: HashMap::from([
                ("document".into(), text(document)),
                ("item".into(), text(item)),
                ("quantity".into(), text(quantity)),
                ("accepted_cost".into(), text(cost)),
                ("note".into(), text("line")),
            ]),
        },
    )
    .await
    .map(|row| row.inserted_id)
}

async fn update(
    pool: &PgPool,
    actor: Uuid,
    table: &str,
    id: i64,
    fields: HashMap<String, Value>,
) -> Result<data::PutTableDataResponse, Status> {
    let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM inventory_first.{} WHERE id = $1",
        crate::catalog::shared::table_source::quote(table)
    )))
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    crate::tables_data::operations::put_table_data::put_table_data_confirmed_for_actor_timezone(
        pool,
        data::PutTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: table.into(),
            id,
            data: fields,
            expected_revision: revision,
        },
        actor,
        &sender,
        "UTC",
        None,
        vec!["inventory_first".into()],
    )
    .await
}

async fn count_events(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM inventory_events")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
async fn ordinary_document_posting_updates_stock_once_and_protects_source_facts(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    let binding = setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    let receipt_line = line(
        &pool,
        actor.actor_id,
        "receipts",
        receipt,
        &item,
        "10",
        "50",
    )
    .await
    .unwrap();
    assert_eq!(count_events(&pool).await, 0);
    update(
        &pool,
        actor.actor_id,
        "receipts_headers",
        receipt,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    update(
        &pool,
        actor.actor_id,
        "receipts_headers",
        receipt,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    assert_eq!(count_events(&pool).await, 1);
    let evidence: serde_json::Value =
        sqlx::query_scalar("SELECT source_snapshot FROM inventory_events")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(evidence["source"]["line"]["source"]["row_id"], receipt_line);
    assert_eq!(evidence["source"]["header"]["source"]["row_id"], receipt);

    let delivery = header(&pool, actor.actor_id, "deliveries", "2026-01-03").await;
    line(
        &pool,
        actor.actor_id,
        "deliveries",
        delivery,
        &item,
        "6",
        "0",
    )
    .await
    .unwrap();
    update(
        &pool,
        actor.actor_id,
        "deliveries_headers",
        delivery,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    let position = super::api::position(
        &pool,
        &actor,
        wire::PositionRequest {
            profile_name: actor.profile_name.into(),
            pool_id: stock.id,
            calculation_id: String::new(),
            cutoff: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(position.remaining.unwrap().carrying, "20");
    assert_eq!(position.physical[0].quantity, "4");

    update(
        &pool,
        actor.actor_id,
        "receipts",
        receipt_line,
        HashMap::from([("note".into(), text("additional reference"))]),
    )
    .await
    .unwrap();
    assert!(
        update(
            &pool,
            actor.actor_id,
            "receipts",
            receipt_line,
            HashMap::from([("quantity".into(), text("11"))])
        )
        .await
        .is_err()
    );
    assert!(
        update(
            &pool,
            actor.actor_id,
            "receipts_headers",
            receipt,
            HashMap::from([("posted".into(), flag(false))])
        )
        .await
        .is_err()
    );
    assert!(
        update(
            &pool,
            actor.actor_id,
            "receipts",
            receipt_line,
            HashMap::from([("deleted".into(), flag(true))])
        )
        .await
        .is_err()
    );
    assert!(
        line(&pool, actor.actor_id, "receipts", receipt, &item, "1", "5")
            .await
            .is_err()
    );
    // Disabling future posting must not release already-posted document facts.
    let (sender, _receiver) = tokio::sync::mpsc::channel(8);
    let revision: i64 =
        sqlx::query_scalar("SELECT row_revision FROM inventory_bindings WHERE id = $1")
            .bind(binding)
            .fetch_one(&pool)
            .await
            .unwrap();
    crate::tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
        &pool,
        data::PutTableDataRequest {
            profile_name: actor.profile_name.into(),
            table_name: "inventory_bindings".into(),
            id: binding,
            data: HashMap::from([("enabled".into(), flag(false))]),
            expected_revision: revision,
        },
        actor.actor_id,
        &sender,
        "UTC",
        None,
    )
    .await
    .unwrap();
    assert!(
        line(&pool, actor.actor_id, "receipts", receipt, &item, "1", "5")
            .await
            .is_err()
    );
    assert_eq!(count_events(&pool).await, 2);
}

#[sqlx::test(migrations = false)]
async fn a_shortage_rolls_back_the_entire_document_and_its_posting_flag(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    line(
        &pool,
        actor.actor_id,
        "receipts",
        receipt,
        &item,
        "10",
        "50",
    )
    .await
    .unwrap();
    update(
        &pool,
        actor.actor_id,
        "receipts_headers",
        receipt,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    let delivery = header(&pool, actor.actor_id, "deliveries", "2026-01-03").await;
    line(
        &pool,
        actor.actor_id,
        "deliveries",
        delivery,
        &item,
        "7",
        "0",
    )
    .await
    .unwrap();
    line(
        &pool,
        actor.actor_id,
        "deliveries",
        delivery,
        &item,
        "5",
        "0",
    )
    .await
    .unwrap();
    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM inventory_operations")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        update(
            &pool,
            actor.actor_id,
            "deliveries_headers",
            delivery,
            HashMap::from([("posted".into(), flag(true))])
        )
        .await
        .is_err()
    );
    assert_eq!(count_events(&pool).await, 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM inventory_operations")
            .fetch_one(&pool)
            .await
            .unwrap(),
        before
    );
    let physical: String = sqlx::query_scalar("SELECT column_meta.physical_name FROM table_definition_columns column_meta JOIN table_definitions definition ON definition.id = column_meta.table_definition_id WHERE definition.table_name = 'deliveries_headers' AND column_meta.display_name = 'posted'").fetch_one(&pool).await.unwrap();
    let posted: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM inventory_first.deliveries_headers WHERE id = $1",
        crate::catalog::shared::table_source::quote(&physical)
    )))
    .bind(delivery)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!posted);
}

#[sqlx::test(migrations = false)]
async fn competing_documents_cannot_both_consume_the_same_available_stock(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let item = setup.item.as_ref().unwrap().row_id.clone();
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    setup_binding(&pool, actor.actor_id, "receipts", "receipt").await;
    setup_binding(&pool, actor.actor_id, "deliveries", "delivery").await;
    let receipt = header(&pool, actor.actor_id, "receipts", "2026-01-02").await;
    line(&pool, actor.actor_id, "receipts", receipt, &item, "8", "40")
        .await
        .unwrap();
    update(
        &pool,
        actor.actor_id,
        "receipts_headers",
        receipt,
        HashMap::from([("posted".into(), flag(true))]),
    )
    .await
    .unwrap();
    let first = header(&pool, actor.actor_id, "deliveries", "2026-01-03").await;
    let second = header(&pool, actor.actor_id, "deliveries", "2026-01-03").await;
    for document in [first, second] {
        line(
            &pool,
            actor.actor_id,
            "deliveries",
            document,
            &item,
            "6",
            "0",
        )
        .await
        .unwrap();
    }
    let (first, second) = tokio::join!(
        update(
            &pool,
            actor.actor_id,
            "deliveries_headers",
            first,
            HashMap::from([("posted".into(), flag(true))])
        ),
        update(
            &pool,
            actor.actor_id,
            "deliveries_headers",
            second,
            HashMap::from([("posted".into(), flag(true))])
        ),
    );
    assert_ne!(first.is_ok(), second.is_ok());
    assert_eq!(count_events(&pool).await, 2);
    let position = super::api::position(
        &pool,
        &actor,
        wire::PositionRequest {
            profile_name: actor.profile_name.into(),
            pool_id: stock.id,
            calculation_id: String::new(),
            cutoff: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(position.physical[0].quantity, "2");
    assert_eq!(position.remaining.unwrap().carrying, "10");
}

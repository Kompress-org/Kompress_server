//! End-to-end exchange against a running shop (protocol 2). Ignored by default:
//!
//! ```sh
//! # in the eshop repository, against its throwaway test database:
//! ./target/debug/kompress-eshop-cli start -e test -p 5199 -b 127.0.0.1
//! # here:
//! ESHOP_E2E_URL=http://127.0.0.1:5199 \
//! ESHOP_E2E_TOKEN=test-only-erp-token-not-a-production-secret \
//! ESHOP_E2E_DB=postgres://user:pass@localhost:5432/kompress_eshop_test \
//! cargo test -p server --features custom_eshop --lib modules::eshop::e2e_tests -- --ignored
//! ```
//!
//! `ESHOP_E2E_DB` is only used to record a website sale the way checkout does,
//! since checkout has no API.

use std::collections::HashMap;

use common::proto::komp_ac::{
    eshop as api,
    table_definition::{
        ColumnDefinition, ModuleScope, PostTableDefinitionRequest, SetModuleConfigurationRequest,
        module_scope,
    },
    table_script::PostTableScriptRequest,
    tables_data::{PostTableDataRequest, PutTableDataRequest},
};
use prost_types::{Value, value::Kind};
use reqwest::Method;
use rust_decimal::Decimal;
use serde_json::json;
use uuid::Uuid;

use super::{
    model::{Manifest, Record},
    storage, sync,
    transport::{Reply, Shop},
};
use crate::db::DatabaseContext;

const PROFILE: &str = "eshop_e2e";

/// The scenarios share one shop and run one at a time. The shop's feed waits
/// for every older write transaction on its Postgres server, and a parallel
/// test's migration is one, which would hold the feed back mid-scenario.
static SHOP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Env {
    url: String,
    token: String,
    shop_db: sqlx::PgPool,
}

fn env() -> Env {
    let var = |name: &str| {
        std::env::var(name).unwrap_or_else(|_| panic!("set {name}; see the module documentation"))
    };
    Env {
        url: var("ESHOP_E2E_URL"),
        token: var("ESHOP_E2E_TOKEN"),
        shop_db: sqlx::PgPool::connect_lazy(&var("ESHOP_E2E_DB")).unwrap(),
    }
}

/// The website side: writes through the shop's API with keys of its own.
struct Website {
    shop: Shop,
}

impl Website {
    async fn create(&self, resource: &str, data: serde_json::Value) -> Record {
        match self
            .shop
            .write::<Record>(
                Method::POST,
                &format!("records/{resource}"),
                Uuid::new_v4(),
                None,
                Some(&json!({ "data": data })),
            )
            .await
            .unwrap()
        {
            Reply::Done(record) => record,
            Reply::Stale(_) => panic!("create cannot be stale"),
        }
    }
    async fn delete(&self, resource: &str, key: &str) {
        let version = self
            .get(resource, key)
            .await
            .version
            .parse::<i64>()
            .unwrap();
        let reply = self
            .shop
            .write::<Record>(
                Method::DELETE,
                &format!("records/{resource}/{key}"),
                Uuid::new_v4(),
                Some(version),
                None,
            )
            .await
            .unwrap();
        assert!(matches!(reply, Reply::Done(_)));
    }
    async fn get(&self, resource: &str, key: &str) -> Record {
        self.shop
            .get(&format!("records/{resource}/{key}"), &[])
            .await
            .unwrap()
    }
    async fn edit(&self, resource: &str, key: &str, data: serde_json::Value) -> Record {
        let version = self
            .get(resource, key)
            .await
            .version
            .parse::<i64>()
            .unwrap();
        match self
            .shop
            .write::<Record>(
                Method::PUT,
                &format!("records/{resource}/{key}"),
                Uuid::new_v4(),
                Some(version),
                Some(&json!({ "data": data })),
            )
            .await
            .unwrap()
        {
            Reply::Done(record) => record,
            Reply::Stale(_) => panic!("website edit raced"),
        }
    }
    /// A checkout sale: a movement, the new balance and their feed events.
    async fn sell(&self, db: &sqlx::PgPool, variant: &str, quantity: i32) {
        let variant: i64 = variant.parse().unwrap();
        let mut tx = db.begin().await.unwrap();
        let movement: i64 = sqlx::query_scalar("INSERT INTO stock_movements (variant_id, delta, source, reference) VALUES ($1, $2, 'order', 'ORD-E2E') RETURNING id")
            .bind(variant).bind(-quantity).fetch_one(&mut *tx).await.unwrap();
        sqlx::query(
            "UPDATE product_variants SET stock = stock - $2, version = version + 1 WHERE id = $1",
        )
        .bind(variant)
        .bind(quantity)
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query("INSERT INTO sync_events (resource, record_key) VALUES ('stock_movements', $1), ('product_variants', $2)")
            .bind(movement.to_string()).bind(variant.to_string()).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
    }
}

async fn receive_all(
    db: &DatabaseContext,
    indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
) -> i32 {
    let connection = storage::connection(db, PROFILE).await.unwrap();
    let mut total = 0;
    loop {
        let (received, more) = sync::receive(db, PROFILE, None, Uuid::nil(), indexer, &connection)
            .await
            .unwrap();
        total += received;
        if !more {
            return total;
        }
    }
}

async fn flush(
    db: &DatabaseContext,
    indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
) -> Result<sync::Sent, tonic::Status> {
    let connection = storage::connection(db, PROFILE).await.unwrap();
    sync::flush(db, PROFILE, indexer, &connection).await
}

async fn row_of(db: &DatabaseContext, resource: &str, key: &str) -> i64 {
    sqlx::query_scalar("SELECT row_id FROM eshop_records WHERE resource = $1 AND shop_key = $2")
        .bind(resource)
        .bind(key)
        .fetch_one(db.pool())
        .await
        .unwrap()
}

async fn row_of_resource_key(db: &DatabaseContext, resource: &str, row: i64) -> String {
    sqlx::query_scalar("SELECT shop_key FROM eshop_records WHERE resource = $1 AND row_id = $2")
        .bind(resource)
        .bind(row)
        .fetch_one(db.pool())
        .await
        .unwrap()
}

async fn erp_row_exists(db: &DatabaseContext, table: &str, id: i64) -> bool {
    crate::tables_data::operations::get_table_data(
        db,
        common::proto::komp_ac::tables_data::GetTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            id,
        },
    )
    .await
    .is_ok()
}

async fn erp_row(db: &DatabaseContext, table: &str, id: i64) -> (HashMap<String, String>, i64) {
    let row = crate::tables_data::operations::get_table_data(
        db,
        common::proto::komp_ac::tables_data::GetTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            id,
        },
    )
    .await
    .unwrap();
    let revision = row.data["row_revision"].parse().unwrap();
    (row.data, revision)
}

async fn erp_edit(
    db: &DatabaseContext,
    indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    table: &str,
    id: i64,
    column: &str,
    value: &str,
) {
    erp_set(
        db,
        indexer,
        table,
        id,
        column,
        Kind::StringValue(value.into()),
    )
    .await;
}

async fn erp_set(
    db: &DatabaseContext,
    indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    table: &str,
    id: i64,
    column: &str,
    value: Kind,
) {
    let (_, revision) = erp_row(db, table, id).await;
    super::mapping::put_confirming(
        db,
        PutTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            id,
            expected_revision: revision,
            data: HashMap::from([(column.to_string(), Value { kind: Some(value) })]),
        },
        Uuid::new_v4(),
        indexer,
    )
    .await
    .unwrap();
}

async fn outbox_state(db: &DatabaseContext, table: &str, id: i64) -> Option<String> {
    sqlx::query_scalar("SELECT o.state FROM eshop_outbox o JOIN table_definitions t ON t.id = o.table_id WHERE t.table_name = $1 AND o.row_id = $2")
        .bind(table).bind(id).fetch_optional(db.pool()).await.unwrap()
}

async fn column_id(db: &DatabaseContext, table: i64, name: &str) -> String {
    crate::catalog::shared::column_mapping::load_table_column_mappings(db.pool(), table, &[])
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.display_name == name)
        .unwrap()
        .id
        .to_string()
}

#[sqlx::test(migrations = false)]
#[ignore = "needs a running shop; see the module documentation"]
async fn exchange_with_a_running_shop(pool: sqlx::PgPool) {
    let _shop = SHOP.lock().await;
    // The scenario is one long future; keep it off the test thread's stack.
    Box::pin(exchange(pool)).await;
}

struct Setup {
    env: Env,
    db: DatabaseContext,
    schema: i64,
    indexer: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    website: Website,
}

/// A profile with the eshop module, connected to the running shop at its
/// current head (the shop's test database keeps older records).
async fn connect(pool: &sqlx::PgPool) -> Setup {
    let env = env();
    crate::db::migrate(pool).await.unwrap();
    sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
        .bind(PROFILE)
        .execute(pool)
        .await
        .unwrap();
    let db = DatabaseContext::uncached(pool.clone());
    crate::capabilities::runtime::configuration::set_configuration(
        &db,
        SetModuleConfigurationRequest {
            data_access_updates: Vec::new(),
            accounting_currency: String::new(),
            enabled_modules: vec![super::ID.into()],
            scope: Some(ModuleScope {
                target: Some(module_scope::Target::ProfileName(PROFILE.into())),
            }),
        },
    )
    .await
    .unwrap();
    let (indexer, indexed) = tokio::sync::mpsc::channel(1024);
    // Search indexing is not under test; keep the queue drained.
    tokio::spawn(async move {
        let mut indexed = indexed;
        while indexed.recv().await.is_some() {}
    });
    let schema: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(PROFILE)
        .fetch_one(pool)
        .await
        .unwrap();

    // Connect: the manifest names the shop database.
    let shop = Shop::new(&env.url, env.token.clone()).unwrap();
    let manifest: Manifest = shop.get("manifest", &[]).await.unwrap();
    assert_eq!(manifest.protocol, 2);
    sqlx::query("INSERT INTO eshop_connections (schema_id, endpoint, token, instance_id, manifest) VALUES ($1, $2, $3, $4, $5)")
        .bind(schema).bind(&env.url).bind(&env.token).bind(&manifest.instance_id).bind(serde_json::to_value(&manifest).unwrap())
        .execute(pool).await.unwrap();
    // Start from the shop's current head: the test database has old records.
    let mut cursor = "0.0".to_string();
    loop {
        let page: super::model::Page = Shop::new(&env.url, env.token.clone())
            .unwrap()
            .for_instance(&manifest.instance_id)
            .get("changes", &[("after", cursor.as_str()), ("limit", "500")])
            .await
            .unwrap();
        cursor = page.cursor;
        if !page.has_more {
            break;
        }
    }
    sqlx::query("UPDATE eshop_connections SET cursor = $2 WHERE schema_id = $1")
        .bind(schema)
        .bind(&cursor)
        .execute(pool)
        .await
        .unwrap();
    let website = Website {
        shop: Shop::new(&env.url, env.token.clone())
            .unwrap()
            .for_instance(&manifest.instance_id),
    };

    Setup {
        env,
        db,
        schema,
        indexer,
        website,
    }
}

async fn exchange(pool: sqlx::PgPool) {
    let Setup {
        env,
        db,
        schema,
        indexer,
        website,
    } = connect(&pool).await;

    // ERP tables: products, and variants with stock as a quantity ledger.
    let text = |name: &str| ColumnDefinition {
        name: name.into(),
        field_type: "text".into(),
        ..Default::default()
    };
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: "products".into(),
            columns: vec![
                text("Name"),
                text("Slug"),
                ColumnDefinition {
                    name: "Published".into(),
                    field_type: "boolean".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let products: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = 'products'",
    )
    .bind(schema)
    .fetch_one(&pool)
    .await
    .unwrap();
    let products_relation = crate::catalog::shared::table_source::load(&db, products)
        .await
        .unwrap()
        .relation;
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: "variants".into(),
            columns: vec![
                ColumnDefinition {
                    name: "Product".into(),
                    field_type: format!("link({products_relation})"),
                    ..Default::default()
                },
                text("Label"),
                ColumnDefinition {
                    name: "Price".into(),
                    field_type: "money".into(),
                    currency: "EUR".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "Shop stock".into(),
                    field_type: "bigint".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "Stock".into(),
                    field_type: "int".into(),
                    quantity_ledger: true,
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let variants: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = 'variants'",
    )
    .bind(schema)
    .fetch_one(&pool)
    .await
    .unwrap();
    let variants_relation = crate::catalog::shared::table_source::load(&db, variants)
        .await
        .unwrap()
        .relation;
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: PROFILE.into(),
            table_name: "movements".into(),
            columns: vec![
                ColumnDefinition {
                    name: "Variant".into(),
                    field_type: format!("link({variants_relation})"),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "Quantity".into(),
                    field_type: "int".into(),
                    ..Default::default()
                },
                text("Reason"),
                text("Reference"),
                ColumnDefinition {
                    name: "Posted".into(),
                    field_type: "int".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let movements: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = 'movements'",
    )
    .bind(schema)
    .fetch_one(&pool)
    .await
    .unwrap();
    // The ERP's stock is a ledger fed by movement rows, as the starter tables set up.
    let quantity = r#"(steel_get_column "movements" "Quantity")"#;
    crate::table_script::post_table_script(&pool, PostTableScriptRequest {
        table_definition_id: movements, target_column: "Posted".into(), description: String::new(),
        script: format!(r#"(if (>= {quantity} 0) (quantity-add "Variant" "Stock" {quantity}) (quantity-subtract "Variant" "Stock" (abs {quantity})))"#),
    }).await.unwrap();
    let field = |field: &str, column: String, conversion: api::Conversion| api::FieldBinding {
        field: field.into(),
        column_id: column,
        conversion: conversion as i32,
    };
    storage::save_binding(
        &pool,
        schema,
        &api::Binding {
            resource: "products".into(),
            table_id: products.to_string(),
            revision: "0".into(),
            fields: vec![
                field(
                    "name",
                    column_id(&db, products, "Name").await,
                    api::Conversion::Direct,
                ),
                field(
                    "slug",
                    column_id(&db, products, "Slug").await,
                    api::Conversion::Direct,
                ),
                field(
                    "published",
                    column_id(&db, products, "Published").await,
                    api::Conversion::Direct,
                ),
            ],
        },
    )
    .await
    .unwrap();
    storage::save_binding(
        &pool,
        schema,
        &api::Binding {
            resource: "product_variants".into(),
            table_id: variants.to_string(),
            revision: "0".into(),
            fields: vec![
                field(
                    "product_id",
                    column_id(&db, variants, "Product").await,
                    api::Conversion::RecordLink,
                ),
                field(
                    "label",
                    column_id(&db, variants, "Label").await,
                    api::Conversion::Direct,
                ),
                field(
                    "price_cents",
                    column_id(&db, variants, "Price").await,
                    api::Conversion::EurCents,
                ),
                field(
                    "stock",
                    column_id(&db, variants, "Shop stock").await,
                    api::Conversion::Direct,
                ),
            ],
        },
    )
    .await
    .unwrap();
    storage::save_binding(
        &pool,
        schema,
        &api::Binding {
            resource: "stock_movements".into(),
            table_id: movements.to_string(),
            revision: "0".into(),
            fields: vec![
                field(
                    "variant_id",
                    column_id(&db, movements, "Variant").await,
                    api::Conversion::RecordLink,
                ),
                field(
                    "delta",
                    column_id(&db, movements, "Quantity").await,
                    api::Conversion::Direct,
                ),
                field(
                    "source",
                    column_id(&db, movements, "Reason").await,
                    api::Conversion::Direct,
                ),
                field(
                    "reference",
                    column_id(&db, movements, "Reference").await,
                    api::Conversion::Direct,
                ),
            ],
        },
    )
    .await
    .unwrap();

    // 1. A product made on the website reaches the ERP, with its stock history.
    let slug = format!("e2e-{}", Uuid::new_v4().simple());
    let product = website
        .create(
            "products",
            json!({ "name": "Website product", "slug": slug, "published": "true" }),
        )
        .await;
    let variant = website
        .create(
            "product_variants",
            json!({ "product_id": product.key, "label": "Box", "price_cents": "1250" }),
        )
        .await;
    website
        .create(
            "stock_movements",
            json!({ "variant_id": variant.key, "delta": "7", "note": "opening" }),
        )
        .await;
    website.sell(&env.shop_db, &variant.key, 2).await;
    let received = receive_all(&db, &indexer).await;
    let waiting: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT resource, state, explanation FROM eshop_inbox WHERE state <> 'applied'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(
        received >= 4 && waiting.is_empty(),
        "received {received}; waiting {waiting:?}"
    );
    let product_row = row_of(&db, "products", &product.key).await;
    let variant_row = row_of(&db, "product_variants", &variant.key).await;
    let (data, _) = erp_row(&db, "products", product_row).await;
    assert_eq!(data["Name"], "Website product");
    let (data, _) = erp_row(&db, "variants", variant_row).await;
    assert_eq!(
        data["Price"].parse::<Decimal>().unwrap(),
        Decimal::new(1250, 2)
    );
    // Both shop movements became ERP movement rows; their script built the ledger.
    assert_eq!(data["Stock"], "5");
    assert_eq!(data["Shop stock"], "5");
    // Receiving does not echo anything back.
    assert!(
        outbox_state(&db, "products", product_row).await.is_none()
            || flush(&db, &indexer).await.unwrap().sent == 0
    );

    // 2. An ERP edit is marked on save and reaches the shop.
    erp_edit(&db, &indexer, "products", product_row, "Name", "ERP name").await;
    assert_eq!(
        outbox_state(&db, "products", product_row).await.as_deref(),
        Some("pending")
    );
    assert!(flush(&db, &indexer).await.unwrap().sent >= 1);
    assert_eq!(
        website.get("products", &product.key).await.data["name"].as_deref(),
        Some("ERP name")
    );
    assert!(outbox_state(&db, "products", product_row).await.is_none());

    // 3. Edits of different fields on both sides merge after the shop answers 409.
    website
        .edit("products", &product.key, json!({ "published": "false" }))
        .await;
    erp_edit(
        &db,
        &indexer,
        "products",
        product_row,
        "Name",
        "Merged name",
    )
    .await;
    flush(&db, &indexer).await.unwrap();
    let shop_product = website.get("products", &product.key).await;
    assert_eq!(shop_product.data["name"].as_deref(), Some("Merged name"));
    assert_eq!(shop_product.data["published"].as_deref(), Some("false"));
    let (data, _) = erp_row(&db, "products", product_row).await;
    assert_eq!(data["Published"], "false");

    // 4. The same field changed on both sides waits for review; nothing is
    //    overwritten. The shop's other change applies at once.
    website
        .edit(
            "products",
            &product.key,
            json!({ "name": "Website wins?", "published": "true" }),
        )
        .await;
    erp_edit(&db, &indexer, "products", product_row, "Name", "ERP wins?").await;
    let report = flush(&db, &indexer).await.unwrap();
    assert_eq!(report.attention, 1);
    assert_eq!(
        outbox_state(&db, "products", product_row).await.as_deref(),
        Some("conflict")
    );
    assert_eq!(
        website.get("products", &product.key).await.data["name"].as_deref(),
        Some("Website wins?")
    );
    let (data, _) = erp_row(&db, "products", product_row).await;
    assert_eq!(data["Published"], "true");
    assert_eq!(data["Name"], "ERP wins?");
    let (conflict, fields): (i64, serde_json::Value) = sqlx::query_as(
        "SELECT id, conflict_fields FROM eshop_inbox WHERE schema_id = $1 AND state = 'conflict'",
    )
    .bind(schema)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        fields,
        json!([{ "name": "name", "erp": "ERP wins?", "shop": "Website wins?" }])
    );
    // Deciding the field for the ERP sends the ERP's name over the shop's.
    let payload: serde_json::Value =
        sqlx::query_scalar("SELECT payload FROM eshop_inbox WHERE id = $1")
            .bind(conflict)
            .fetch_one(&pool)
            .await
            .unwrap();
    let change: super::model::Change = serde_json::from_value(payload).unwrap();
    let connection = storage::connection(&db, PROFILE).await.unwrap();
    sync::resolve_fields(
        &db,
        PROFILE,
        None,
        Uuid::nil(),
        &indexer,
        &connection,
        conflict,
        &change,
        &[],
    )
    .await
    .unwrap();
    sqlx::query("UPDATE eshop_outbox SET state = 'pending' WHERE state = 'conflict'")
        .execute(&pool)
        .await
        .unwrap();
    flush(&db, &indexer).await.unwrap();
    let shop_product = website.get("products", &product.key).await;
    assert_eq!(shop_product.data["name"].as_deref(), Some("ERP wins?"));
    assert_eq!(shop_product.data["published"].as_deref(), Some("true"));

    // 5. A goods receipt recorded in the ERP is sent to the shop as a movement, once.
    let receipt = crate::tables_data::operations::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "movements".into(),
            data: HashMap::from([
                (
                    "Variant".to_string(),
                    Value {
                        kind: Some(Kind::StringValue(variant_row.to_string())),
                    },
                ),
                (
                    "Quantity".to_string(),
                    Value {
                        kind: Some(Kind::NumberValue(10.0)),
                    },
                ),
                // The desktop app computes the script column; the server checks it.
                (
                    "Posted".to_string(),
                    Value {
                        kind: Some(Kind::NumberValue(10.0)),
                    },
                ),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap()
    .inserted_id;
    assert_eq!(
        outbox_state(&db, "movements", receipt).await.as_deref(),
        Some("pending")
    );
    flush(&db, &indexer).await.unwrap();
    assert_eq!(
        website.get("product_variants", &variant.key).await.data["stock"].as_deref(),
        Some("15")
    );
    let sent = row_of_resource_key(&db, "stock_movements", receipt).await;
    assert_eq!(
        website.get("stock_movements", &sent).await.data["source"].as_deref(),
        Some("erp")
    );
    // Its return through the feed is recognised, not posted twice.
    receive_all(&db, &indexer).await;
    let (data, _) = erp_row(&db, "variants", variant_row).await;
    assert_eq!(data["Stock"], "15");
    assert_eq!(data["Shop stock"], "15");
    // A sent movement cannot change in the shop; the edit is listed as refused.
    erp_set(
        &db,
        &indexer,
        "movements",
        receipt,
        "Quantity",
        Kind::NumberValue(12.0),
    )
    .await;
    assert_eq!(flush(&db, &indexer).await.unwrap().attention, 1);
    assert_eq!(
        outbox_state(&db, "movements", receipt).await.as_deref(),
        Some("rejected")
    );
    assert_eq!(
        website.get("product_variants", &variant.key).await.data["stock"].as_deref(),
        Some("15")
    );

    // 6. An unreachable shop leaves the change marked for the next attempt.
    sqlx::query(
        "UPDATE eshop_connections SET endpoint = 'http://127.0.0.1:9' WHERE schema_id = $1",
    )
    .bind(schema)
    .execute(&pool)
    .await
    .unwrap();
    let new_slug = format!("{slug}-offline");
    erp_edit(&db, &indexer, "products", product_row, "Slug", &new_slug).await;
    let offline = flush(&db, &indexer).await;
    assert_eq!(
        offline.err().map(|e| e.code()),
        Some(tonic::Code::Unavailable)
    );
    assert!(matches!(
        outbox_state(&db, "products", product_row).await.as_deref(),
        Some("pending" | "conflict")
    ));

    // 7. The background sender: a save notifies on commit, the sender wakes,
    //    sends, and reports through the status stream.
    sqlx::query("UPDATE eshop_connections SET endpoint = $2 WHERE schema_id = $1")
        .bind(schema)
        .bind(&env.url)
        .execute(&pool)
        .await
        .unwrap();
    let worker = super::worker::SyncWorker::start(db.clone(), indexer.clone());
    let mut events = worker.subscribe();
    erp_edit(&db, &indexer, "variants", variant_row, "Label", "Carton").await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    while website.get("product_variants", &variant.key).await.data["label"].as_deref()
        != Some("Carton")
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the background sender did not deliver the save"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let sent = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let status = events.recv().await.unwrap();
            if status.profile_name == PROFILE && status.sent > 0 {
                return status;
            }
        }
    })
    .await
    .expect("no status reported the send");
    assert!(
        sent.state == api::SyncState::Sent as i32 || sent.state == api::SyncState::Attention as i32
    );

    // 8. With the shop down, the save still succeeds and a retry is announced.
    sqlx::query(
        "UPDATE eshop_connections SET endpoint = 'http://127.0.0.1:9' WHERE schema_id = $1",
    )
    .bind(schema)
    .execute(&pool)
    .await
    .unwrap();
    erp_edit(&db, &indexer, "variants", variant_row, "Label", "Crate").await;
    let retrying = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let status = events.recv().await.unwrap();
            if status.profile_name == PROFILE && status.state == api::SyncState::Retrying as i32 {
                return status;
            }
        }
    })
    .await
    .expect("no retry was announced");
    assert!(!retrying.next_retry_at.is_empty());
    assert!(retrying.pending >= 1);
    assert!(worker.next_retry(schema).is_some());
    assert_eq!(
        outbox_state(&db, "variants", variant_row).await.as_deref(),
        Some("pending")
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "needs a running shop; see the module documentation"]
async fn starter_tables_take_stock_from_movements(pool: sqlx::PgPool) {
    let _shop = SHOP.lock().await;
    Box::pin(starter(pool)).await;
}

/// The starter tables bind every resource; the generated movements script
/// keeps the ERP's stock ledger in step with the shop's movements.
async fn starter(pool: sqlx::PgPool) {
    let Setup {
        env,
        db,
        indexer,
        website,
        ..
    } = connect(&pool).await;
    let connection = storage::connection(&db, PROFILE).await.unwrap();
    super::grpc::starter_tables(&db, PROFILE, &connection)
        .await
        .unwrap();

    let slug = format!("starter-{}", Uuid::new_v4().simple());
    let product = website
        .create(
            "products",
            json!({ "name": "Starter product", "slug": slug, "published": "true" }),
        )
        .await;
    let variant = website
        .create(
            "product_variants",
            json!({ "product_id": product.key, "label": "Each", "price_cents": "990" }),
        )
        .await;
    website
        .create(
            "stock_movements",
            json!({ "variant_id": variant.key, "delta": "6" }),
        )
        .await;
    website.sell(&env.shop_db, &variant.key, 1).await;
    receive_all(&db, &indexer).await;
    let waiting: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT resource, explanation FROM eshop_inbox WHERE state <> 'applied'")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert!(waiting.is_empty(), "{waiting:?}");
    let variant_row = row_of(&db, "product_variants", &variant.key).await;
    let (data, _) = erp_row(&db, "shop_product_variants", variant_row).await;
    assert_eq!(data["stock"], "5");
    assert_eq!(data["shop_stock"], "5");

    // A relationship deleted in the shop is removed in the ERP without review.
    let tag = website
        .create(
            "product_tags",
            json!({ "name": "Tagged", "slug": format!("tag-{}", Uuid::new_v4().simple()) }),
        )
        .await;
    let link = website
        .create(
            "product_product_tags",
            json!({ "product_id": product.key, "product_tag_id": tag.key }),
        )
        .await;
    receive_all(&db, &indexer).await;
    let link_row = row_of(&db, "product_product_tags", &link.key).await;
    assert!(erp_row_exists(&db, "shop_product_product_tags", link_row).await);
    website.delete("product_product_tags", &link.key).await;
    receive_all(&db, &indexer).await;
    assert!(!erp_row_exists(&db, "shop_product_product_tags", link_row).await);
    let waiting: i64 =
        sqlx::query_scalar("SELECT count(*) FROM eshop_inbox WHERE state <> 'applied'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(waiting, 0);

    // A goods receipt in the starter movements table reaches the shop.
    let receipt = crate::tables_data::operations::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "shop_stock_movements".into(),
            data: HashMap::from([
                (
                    "shop_variant_id".to_string(),
                    Value {
                        kind: Some(Kind::StringValue(variant_row.to_string())),
                    },
                ),
                (
                    "shop_delta".to_string(),
                    Value {
                        kind: Some(Kind::NumberValue(4.0)),
                    },
                ),
                (
                    "posted".to_string(),
                    Value {
                        kind: Some(Kind::NumberValue(4.0)),
                    },
                ),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap()
    .inserted_id;
    assert!(receipt > 0);
    flush(&db, &indexer).await.unwrap();
    assert_eq!(
        website.get("product_variants", &variant.key).await.data["stock"].as_deref(),
        Some("9")
    );
    receive_all(&db, &indexer).await;
    let (data, _) = erp_row(&db, "shop_product_variants", variant_row).await;
    assert_eq!(data["stock"], "9");
    assert_eq!(data["shop_stock"], "9");
}

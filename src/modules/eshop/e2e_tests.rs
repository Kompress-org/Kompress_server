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

use common::proto::kompress::{
    eshop as api,
    table_definition::{
        ColumnDefinition, ModuleScope, PostTableDefinitionRequest, SetModuleConfigurationRequest,
        module_scope,
    },
    table_script::PostTableScriptRequest,
    tables_data::{PostTableDataRequest, PutTableDataRequest},
};
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use reqwest::Method;
use rust_decimal::Decimal;
use serde_json::json;
use uuid::Uuid;

use super::{
    model::{Conversion, FieldBinding, Manifest, Record},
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
    sqlx::query_scalar("SELECT row_id FROM shop_syncs WHERE resource = $1 AND shop_key = $2")
        .bind(resource)
        .bind(key)
        .fetch_one(db.pool())
        .await
        .unwrap()
}

async fn row_of_resource_key(db: &DatabaseContext, resource: &str, row: i64) -> String {
    sqlx::query_scalar("SELECT shop_key FROM shop_syncs WHERE resource = $1 AND row_id = $2")
        .bind(resource)
        .bind(row)
        .fetch_one(db.pool())
        .await
        .unwrap()
}

async fn erp_row_exists(db: &DatabaseContext, table: &str, id: i64) -> bool {
    crate::tables_data::operations::get_table_data(
        db,
        common::proto::kompress::tables_data::GetTableDataRequest {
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
        common::proto::kompress::tables_data::GetTableDataRequest {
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

async fn exchanged(
    db: &DatabaseContext,
    table: &str,
    row: i64,
    field: &str,
) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT COALESCE(e.payload -> 'body' -> 'data', e.payload -> 'data') ->> $4::text
         FROM eshop_exchanges e
         JOIN active_table_definitions t ON t.id = e.table_id AND t.schema_id = e.schema_id
         JOIN schemas s ON s.id = t.schema_id
         WHERE s.name = $1 AND t.table_name = $2 AND e.row_id = $3
           AND COALESCE(e.payload -> 'body' -> 'data', e.payload -> 'data') ->> $4::text IS NOT NULL
         ORDER BY e.id",
    )
    .bind(PROFILE).bind(table).bind(row).bind(field)
    .fetch_all(db).await.unwrap()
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
        Kind::Text(value.into()),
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
    super::mapping::put_exchange(
        db,
        PutTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            id,
            expected_revision: revision,
            data: common::cell_input::value_writes([(column.to_string(), Value { kind: Some(value) })]),
        },
        Uuid::new_v4(),
        indexer,
        None,
    )
    .await
    .unwrap();
}

async fn outbox_state(db: &DatabaseContext, table: &str, id: i64) -> Option<String> {
    sqlx::query_scalar("SELECT o.state FROM eshop_outbox o JOIN active_table_definitions t ON t.id = o.table_id WHERE t.table_name = $1 AND o.row_id = $2")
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

async fn profile(
    pool: &sqlx::PgPool,
) -> (DatabaseContext, i64, tokio::sync::mpsc::Sender<crate::search::IndexCommand>) {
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

    (db, schema, indexer)
}

/// A profile with the eshop module, connected to the running shop at its
/// current head (the shop's test database keeps older records).
async fn connect(pool: &sqlx::PgPool) -> Setup {
    let env = env();
    let (db, schema, indexer) = profile(pool).await;

    // Connect: the manifest names the shop database.
    let shop = Shop::new(&env.url, env.token.clone()).unwrap();
    let manifest: Manifest = shop.get("manifest", &[]).await.unwrap();
    assert_eq!(manifest.protocol, 2);
    sqlx::query("INSERT INTO shops (schema_id, endpoint, token, instance_id, manifest, currency) VALUES ($1, $2, $3, $4, $5, 'EUR')")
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
    sqlx::query("UPDATE shops SET cursor = $2 WHERE schema_id = $1")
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
        "SELECT id FROM active_table_definitions WHERE schema_id = $1 AND table_name = 'products'",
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
        "SELECT id FROM active_table_definitions WHERE schema_id = $1 AND table_name = 'variants'",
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
        "SELECT id FROM active_table_definitions WHERE schema_id = $1 AND table_name = 'movements'",
    )
    .bind(schema)
    .fetch_one(&pool)
    .await
    .unwrap();
    // The ERP's stock is a ledger fed by movement rows, as the starter tables set up.
    let quantity = r#"(steel_get_column "Quantity")"#;
    crate::table_script::post_table_script(&pool, PostTableScriptRequest {
        table_definition_id: movements, target_column: "Posted".into(), description: String::new(),
        script: format!(r#"(if (>= {quantity} 0) (quantity-add "Variant" "Stock" {quantity}) (quantity-subtract "Variant" "Stock" (abs {quantity})))"#),
        enforcement: Default::default(),
        display_equation: String::new(),
    }).await.unwrap();
    let field = |field: &str, column: String, conversion: Conversion| FieldBinding {
        field: field.into(),
        column_id: column.parse().unwrap(),
        conversion,
    };
    let mut connection = pool.acquire().await.unwrap();
    storage::insert_binding(
        &mut connection,
        schema,
        "products",
        products,
        &[
            field(
                "name",
                column_id(&db, products, "Name").await,
                Conversion::Direct,
            ),
            field(
                "slug",
                column_id(&db, products, "Slug").await,
                Conversion::Direct,
            ),
            field(
                "published",
                column_id(&db, products, "Published").await,
                Conversion::Direct,
            ),
        ],
    )
    .await
    .unwrap();
    storage::insert_binding(
        &mut connection,
        schema,
        "product_variants",
        variants,
        &[
            field(
                "product_id",
                column_id(&db, variants, "Product").await,
                Conversion::RecordLink,
            ),
            field(
                "label",
                column_id(&db, variants, "Label").await,
                Conversion::Direct,
            ),
            field(
                "price_cents",
                column_id(&db, variants, "Price").await,
                Conversion::Cents,
            ),
            field(
                "stock",
                column_id(&db, variants, "Shop stock").await,
                Conversion::Direct,
            ),
        ],
    )
    .await
    .unwrap();
    storage::insert_binding(
        &mut connection,
        schema,
        "stock_movements",
        movements,
        &[
            field(
                "variant_id",
                column_id(&db, movements, "Variant").await,
                Conversion::RecordLink,
            ),
            field(
                "delta",
                column_id(&db, movements, "Quantity").await,
                Conversion::Direct,
            ),
            field(
                "source",
                column_id(&db, movements, "Reason").await,
                Conversion::Direct,
            ),
            field(
                "reference",
                column_id(&db, movements, "Reference").await,
                Conversion::Direct,
            ),
        ],
    )
    .await
    .unwrap();
    drop(connection);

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

    // The shop receives 150 and 250. The local edit to 200 never leaves the ERP.
    let set_price = |amount: &str| {
        let money = common::iso_money::money_from_strings("EUR", amount).unwrap();
        let value = Kind::Money(common::iso_money::money_to_proto(&money));
        erp_set(&db, &indexer, "variants", variant_row, "Price", value)
    };
    set_price("150.00").await;
    flush(&db, &indexer).await.unwrap();
    let published = website.get("product_variants", &variant.key).await;
    assert_eq!(published.data["price_cents"].as_deref(), Some("15000"));
    let before = exchanged(&db, "variants", variant_row, "price_cents").await;
    set_price("200.00").await;
    set_price("250.00").await;
    flush(&db, &indexer).await.unwrap();
    let published = website.get("product_variants", &variant.key).await;
    assert_eq!(published.data["price_cents"].as_deref(), Some("25000"));
    set_price("300.00").await;
    let published = exchanged(&db, "variants", variant_row, "price_cents").await;
    assert_eq!(before.last().unwrap(), "15000");
    assert_eq!(&published[before.len()..], ["25000"]);
    assert_eq!(erp_row(&db, "variants", variant_row).await.0["Price"], "300.00");
    flush(&db, &indexer).await.unwrap();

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
            data: common::cell_input::value_writes([
                (
                    "Variant".to_string(),
                    Value {
                        kind: Some(Kind::Link(common::proto::kompress::common::LinkValue { id: variant_row, version: None })),
                    },
                ),
                (
                    "Quantity".to_string(),
                    Value {
                        kind: Some(Kind::Integer(10)),
                    },
                ),
                // The desktop app computes the script column; the server checks it.
                (
                    "Posted".to_string(),
                    Value {
                        kind: Some(Kind::Integer(10)),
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
        Kind::Integer(12),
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
        "UPDATE shops SET endpoint = 'http://127.0.0.1:9' WHERE schema_id = $1",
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
    sqlx::query("UPDATE shops SET endpoint = $2 WHERE schema_id = $1")
        .bind(schema)
        .bind(&env.url)
        .execute(&pool)
        .await
        .unwrap();
    let worker = super::worker::SyncWorker::start(db.clone(), indexer.clone(), &tokio_util::sync::CancellationToken::new());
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
        "UPDATE shops SET endpoint = 'http://127.0.0.1:9' WHERE schema_id = $1",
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
    super::grpc::starter_tables(&db, PROFILE, &connection, uuid::Uuid::nil())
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
            data: common::cell_input::value_writes([
                (
                    "shop_variant_id".to_string(),
                    Value {
                        kind: Some(Kind::Link(common::proto::kompress::common::LinkValue { id: variant_row, version: None })),
                    },
                ),
                (
                    "shop_delta".to_string(),
                    Value {
                        kind: Some(Kind::Integer(4)),
                    },
                ),
                (
                    "posted".to_string(),
                    Value {
                        kind: Some(Kind::Integer(4)),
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
    let (before_sale, _) = erp_row(&db, "shop_product_variants", variant_row).await;
    assert_eq!(before_sale["stock"], "9");
    assert_eq!(before_sale["shop_stock"], "9");

    website.sell(&env.shop_db, &variant.key, 1).await;
    receive_all(&db, &indexer).await;
    let (current, _) = erp_row(&db, "shop_product_variants", variant_row).await;
    assert_eq!(current["stock"], "8");
    assert_eq!(current["shop_stock"], "8");
    let balances = exchanged(&db, "shop_product_variants", variant_row, "stock").await;
    assert!(balances.iter().any(|balance| balance == "9"));
    assert_eq!(balances.last().unwrap(), "8");
}

// Exercise the real bindings, inbox, saved requests and ledger script without
// a running website. Stop at the transport boundary to control reply timing.
struct Exchange {
    db: DatabaseContext,
    indexer: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    connection: storage::Connection,
}

impl Exchange {
    async fn new(pool: &sqlx::PgPool) -> Self {
        let (db, schema, indexer) = profile(pool).await;
        let field = |name: &str, kind: &str, writable: bool, reference: Option<&str>| {
            json!({ "name": name, "kind": kind, "nullable": false, "required_on_create": false,
                    "writable": writable, "reference": reference })
        };
        let resource = |name: &str, fields: Vec<serde_json::Value>| {
            json!({ "name": name, "keys": ["id"], "fields": fields, "create": true, "delete": true })
        };
        let manifest = json!({
            "protocol": 2, "instance_id": "local", "resources": [
                resource("products", vec![field("name", "text", true, None)]),
                resource("product_variants", vec![
                    field("label", "text", true, None),
                    field("stock", "integer", false, None),
                ]),
                resource("stock_movements", vec![
                    field("variant_id", "integer", true, Some("product_variants")),
                    field("delta", "integer", true, None),
                ]),
            ]
        });
        sqlx::query("INSERT INTO shops (schema_id, endpoint, token, instance_id, manifest, currency)
                     VALUES ($1, 'http://127.0.0.1:1', $2, 'local', $3, 'EUR')")
            .bind(schema).bind("x".repeat(32)).bind(manifest).execute(pool).await.unwrap();
        let connection = storage::connection(&db, PROFILE).await.unwrap();
        super::grpc::starter_tables(&db, PROFILE, &connection, uuid::Uuid::nil()).await.unwrap();
        Self { db, indexer, connection }
    }

    async fn incoming(&self, resource: &str, key: &str, version: i64, data: serde_json::Value) -> bool {
        let change = super::model::Change {
            resource: resource.into(),
            key: key.into(),
            version: Some(version.to_string()),
            data: Some(serde_json::from_value(data).unwrap()),
        };
        let event = sqlx::query_scalar(
            "INSERT INTO eshop_inbox (schema_id, resource, shop_key, shop_revision, payload, request_id)
             VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (schema_id, resource, shop_key) DO UPDATE
             SET shop_revision = EXCLUDED.shop_revision, payload = EXCLUDED.payload, request_id = EXCLUDED.request_id,
                 state = 'pending', planned_data = NULL, expected_revision = NULL RETURNING id",
        )
        .bind(self.connection.schema).bind(resource).bind(key).bind(version)
        .bind(serde_json::to_value(&change).unwrap()).bind(Uuid::new_v4())
        .fetch_one(&self.db).await.unwrap();
        Box::pin(sync::apply_event(
            &self.db, PROFILE, None, Uuid::nil(), &self.indexer, &self.connection, event, &change, false,
        )).await.unwrap()
    }

    async fn assert_no_versions(&self) {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM record_versions WHERE schema_id = $1")
            .bind(self.connection.schema).fetch_one(&self.db).await.unwrap();
        assert_eq!(count, 0);
    }
}

#[sqlx::test(migrations = false)]
async fn exchange_retains_the_submitted_request_across_a_delayed_reply(pool: sqlx::PgPool) {
    let shop = Box::pin(Exchange::new(&pool)).await;
    let db = &shop.db;
    let indexer = &shop.indexer;
    let table = "shop_products";
    let name = "shop_name";
    let map = super::mapping::Mapping::load(
        db, shop.connection.schema, shop.connection.currency, &shop.connection.manifest.resources[0],
        storage::binding(db, shop.connection.schema, "products").await.unwrap(),
    ).await.unwrap();
    let insert = || crate::tables_data::operations::post_table_data(
        db,
        PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            data: common::cell_input::value_writes([(name.into(), Value { kind: Some(Kind::Text("Draft".into())) })]),
        },
        indexer,
    );
    let row = Box::pin(insert()).await.unwrap().inserted_id;
    let other = Box::pin(insert()).await.unwrap().inserted_id;
    erp_edit(db, indexer, table, row, name, "Published").await;
    let outbox: i64 = sqlx::query_scalar("SELECT id FROM eshop_outbox WHERE table_id = $1 AND row_id = $2")
        .bind(map.binding.table_id).bind(row).fetch_one(db).await.unwrap();
    let prepare = || sync::prepare(db, PROFILE, &shop.connection, &map, outbox, row, None);
    let (key, body) = prepare().await.unwrap().unwrap();
    assert_eq!(body["body"]["data"]["name"], "Published");
    erp_edit(db, indexer, table, other, name, "Another draft").await;
    assert!(exchanged(db, table, other, "name").await.is_empty());
    erp_edit(db, indexer, table, row, name, "Published").await;
    assert_eq!(exchanged(db, table, row, "name").await, ["Published"]);
    erp_edit(db, indexer, table, row, name, "New draft").await;
    assert_eq!(exchanged(db, table, row, "name").await, ["Published"]);

    let mut record = Record {
        resource: "products".into(),
        key: "42".into(),
        version: "1".into(),
        data: serde_json::from_value(body["body"]["data"].clone()).unwrap(),
    };
    sync::store_record(db, &shop.connection, &map, row, &record, key, None).await.unwrap();
    erp_edit(db, indexer, table, row, name, "Final").await;
    assert_eq!(exchanged(db, table, row, "name").await, ["Published"]);
    let (key, body) = prepare().await.unwrap().unwrap();
    record.version = "2".into();
    record.data = serde_json::from_value(body["body"]["data"].clone()).unwrap();
    sync::store_record(db, &shop.connection, &map, row, &record, key, None).await.unwrap();
    assert!(prepare().await.unwrap().is_none());
    erp_edit(db, indexer, table, row, name, "Final").await;
    erp_edit(db, indexer, table, row, name, "Local").await;
    assert_eq!(exchanged(db, table, row, "name").await, ["Published", "Final"]);
    let retained: serde_json::Value = sqlx::query_scalar(
        "SELECT payload FROM eshop_exchanges WHERE schema_id = $1 AND request_id = $2",
    ).bind(shop.connection.schema).bind(key).fetch_one(&pool).await.unwrap();
    assert_eq!(retained, body);
    shop.assert_no_versions().await;
}

#[sqlx::test(migrations = false)]
async fn exchange_ignores_local_columns_after_a_publish_with_nothing_to_send(pool: sqlx::PgPool) {
    let shop = Box::pin(Exchange::new(&pool)).await;
    let schema = shop.connection.schema;
    // Keep the label private to the ERP. Only the shop's stock is mapped.
    sqlx::query("UPDATE shop_fields SET deleted = TRUE WHERE schema_id = $1 AND field = 'label'")
        .bind(schema)
        .execute(&pool)
        .await
        .unwrap();
    let resource = "product_variants";
    let table = "shop_product_variants";
    let data = json!({ "stock": "6" });
    assert!(shop.incoming(resource, "10", 1, data.clone()).await);
    let row = row_of(&shop.db, resource, "10").await;
    erp_edit(&shop.db, &shop.indexer, table, row, "shop_label", "Local").await;
    let (_, revision) = erp_row(&shop.db, table, row).await;
    let map = super::mapping::Mapping::load(
        &shop.db,
        schema,
        shop.connection.currency,
        &shop.connection.manifest.resources[1],
        storage::binding(&shop.db, schema, resource).await.unwrap(),
    ).await.unwrap();
    let outbox = sqlx::query_scalar("SELECT id FROM eshop_outbox WHERE schema_id = $1 AND table_id = $2 AND row_id = $3")
        .bind(schema).bind(map.binding.table_id).bind(row).fetch_one(&pool).await.unwrap();
    assert!(sync::prepare(&shop.db, PROFILE, &shop.connection, &map, outbox, row, None).await.unwrap().is_none());
    assert!(outbox_state(&shop.db, table, row).await.is_none());
    let checked: i64 = sqlx::query_scalar(
        "SELECT erp_revision FROM shop_syncs WHERE schema_id = $1 AND table_id = $2 AND row_id = $3",
    )
    .bind(schema).bind(map.binding.table_id).bind(row).fetch_one(&pool).await.unwrap();
    assert_eq!(checked, revision);
    assert_eq!(exchanged(&shop.db, table, row, "stock").await, ["6"]);
    assert!(shop.incoming(resource, "10", 2, data).await);
    erp_edit(&shop.db, &shop.indexer, table, row, "shop_label", "Another edit").await;
    assert!(exchanged(&shop.db, table, row, "label").await.is_empty());
    shop.assert_no_versions().await;
}

#[sqlx::test(migrations = false)]
async fn exchange_retains_incoming_balances_and_the_actual_movement_target(pool: sqlx::PgPool) {
    let shop = Box::pin(Exchange::new(&pool)).await;
    let variants = "product_variants";
    let table = "shop_product_variants";
    let first = json!({ "label": "Each", "stock": "6" });
    assert!(shop.incoming(variants, "10", 1, first.clone()).await);
    assert!(!shop.incoming(variants, "10", 1, first.clone()).await);
    assert!(shop.incoming(variants, "11", 1, first).await);
    let row = row_of(&shop.db, variants, "10").await;
    let other = row_of(&shop.db, variants, "11").await;
    let movement = |delta: &str| json!({ "variant_id": "10", "delta": delta });
    assert!(shop.incoming("stock_movements", "1", 1, movement("6")).await);
    assert!(shop.incoming("stock_movements", "2", 1, movement("-2")).await);
    assert!(!shop.incoming("stock_movements", "2", 1, movement("-2")).await);
    assert_eq!(exchanged(&shop.db, table, row, "stock").await, ["6"]);
    let positions: Vec<(i64, String, i64)> = sqlx::query_as(
        "SELECT p.table_id, col.physical_name, (p.ledger_entry_ids ->> col.physical_name)::BIGINT
         FROM eshop_ledger_positions p
         JOIN active_table_definitions t ON t.id = p.table_id AND t.schema_id = p.schema_id
         JOIN table_definition_columns col ON col.table_definition_id = t.id
         WHERE p.schema_id = $1 AND t.table_name = $2 AND p.row_id = $3 AND p.resource = 'stock_movements'
           AND col.display_name = 'stock' ORDER BY p.shop_key",
    )
    .bind(shop.connection.schema).bind(table).bind(row).fetch_all(&pool).await.unwrap();
    assert_eq!(positions.len(), 2);
    assert_ne!(positions[0].2, positions[1].2);
    let mut conn = pool.acquire().await.unwrap();
    for ((table_id, name, id), expected) in positions.into_iter().zip([6, 4]) {
        let entry = crate::ledgers::numeric::get_column_ledger_entry(
            &mut conn, shop.connection.schema, table_id, row, &name, id,
        ).await.unwrap();
        let crate::ledgers::numeric::ColumnLedgerEntry::Quantity(entry) = entry else { panic!() };
        assert_eq!(entry.balance, Decimal::from(expected));
    }
    drop(conn);
    let next = json!({ "label": "Each", "stock": "4" });
    assert!(shop.incoming(variants, "10", 2, next.clone()).await);
    assert!(shop.incoming(variants, "10", 3, next).await);
    assert_eq!(exchanged(&shop.db, table, other, "stock").await, ["6"]);
    assert_eq!(exchanged(&shop.db, table, row, "stock").await, ["6", "4", "4"]);
    erp_edit(&shop.db, &shop.indexer, table, row, "shop_label", "Box").await;
    shop.assert_no_versions().await;
    assert_eq!(erp_row(&shop.db, table, row).await.0["stock"], "4");
}

#[sqlx::test(migrations = false)]
async fn only_a_received_shop_update_can_reassign_a_posting_without_a_reference_dialog(pool: sqlx::PgPool) {
    let shop = Box::pin(Exchange::new(&pool)).await;
    let variants = "product_variants";
    for key in ["10", "11"] {
        assert!(shop.incoming(variants, key, 1, json!({"label": key, "stock": "0"})).await);
    }
    let from = row_of(&shop.db, variants, "10").await;
    let to = row_of(&shop.db, variants, "11").await;
    let movement = |key| json!({"variant_id": key, "delta": "4"});
    assert!(shop.incoming("stock_movements", "1", 1, movement("10")).await);
    let id = row_of(&shop.db, "stock_movements", "1").await;
    let table = "shop_stock_movements";
    let (_, expected_revision) = erp_row(&shop.db, table, id).await;
    let request = PutTableDataRequest {
        profile_name: PROFILE.into(), table_name: table.into(), id, expected_revision,
        data: common::cell_input::value_writes([("shop_variant_id".into(), Value {
            kind: Some(Kind::Link(common::proto::kompress::common::LinkValue { id: to, version: None })),
        })]),
    };
    // Running server calculations alone is not evidence of an inbound message.
    let refused = super::mapping::put_exchange(
        &shop.db, request, Uuid::nil(), &shop.indexer, None,
    ).await.unwrap_err();
    assert_eq!(refused.metadata().get("kompress-message-key").unwrap(), "server-review-required");
    assert_eq!(erp_row(&shop.db, "shop_product_variants", from).await.0["stock"], "4");
    assert!(shop.incoming("stock_movements", "1", 2, movement("11")).await);
    assert_eq!(erp_row(&shop.db, "shop_product_variants", from).await.0["stock"], "0");
    assert_eq!(erp_row(&shop.db, "shop_product_variants", to).await.0["stock"], "4");
}

#[sqlx::test(migrations = false)]
async fn delayed_variant_reply_keeps_the_sent_ledger_position(pool: sqlx::PgPool) {
    let shop = Box::pin(Exchange::new(&pool)).await;
    let resource = "product_variants";
    let table = "shop_product_variants";
    let schema = shop.connection.schema;
    assert!(shop.incoming(resource, "10", 1, json!({"label": "Each", "stock": "0"})).await);
    let row = row_of(&shop.db, resource, "10").await;
    erp_edit(&shop.db, &shop.indexer, table, row, "shop_label", "Box").await;
    let map = super::mapping::Mapping::load(
        &shop.db, schema, shop.connection.currency, &shop.connection.manifest.resources[1],
        storage::binding(&shop.db, schema, resource).await.unwrap(),
    ).await.unwrap();
    let outbox = sqlx::query_scalar("SELECT id FROM eshop_outbox WHERE schema_id = $1 AND table_id = $2 AND row_id = $3")
        .bind(schema).bind(map.binding.table_id).bind(row).fetch_one(&pool).await.unwrap();
    let (key, body) = sync::prepare(&shop.db, PROFILE, &shop.connection, &map, outbox, row, None).await.unwrap().unwrap();
    let submitted = body.clone();
    assert!(shop.incoming("stock_movements", "1", 1, json!({"variant_id": "10", "delta": "4"})).await);
    assert_eq!(erp_row(&shop.db, table, row).await.0["stock"], "4");
    let reply = Record {
        resource: resource.into(), key: "10".into(), version: "2".into(),
        data: serde_json::from_value(body["body"]["data"].clone()).unwrap(),
    };
    sync::store_record(&shop.db, &shop.connection, &map, row, &reply, key, None).await.unwrap();
    let pinned: serde_json::Value = sqlx::query_scalar(
        "SELECT ledger_entry_ids FROM eshop_ledger_positions WHERE schema_id = $1 AND table_id = $2
         AND row_id = $3 AND resource = $4 AND shop_revision = 2",
    ).bind(schema).bind(map.binding.table_id).bind(row).bind(resource).fetch_one(&pool).await.unwrap();
    let ids = pinned.as_object().unwrap();
    assert_eq!(ids.len(), 1);
    assert!(ids.values().all(serde_json::Value::is_null));
    erp_edit(&shop.db, &shop.indexer, table, row, "shop_label", "Next").await;
    assert_eq!(exchanged(&shop.db, table, row, "label").await, ["Each", "Box"]);
    let retained: serde_json::Value = sqlx::query_scalar(
        "SELECT payload FROM eshop_exchanges WHERE schema_id = $1 AND request_id = $2",
    ).bind(schema).bind(key).fetch_one(&pool).await.unwrap();
    assert_eq!(retained, submitted);
    shop.assert_no_versions().await;
}

#[sqlx::test(migrations = false)]
async fn exchange_ignores_disabled_bindings_and_unsubmitted_local_edits(pool: sqlx::PgPool) {
    let shop = Box::pin(Exchange::new(&pool)).await;
    assert!(shop.incoming("products", "7", 1, json!({ "name": "Shared" })).await);
    let id = row_of(&shop.db, "products", "7").await;
    let variant = Box::pin(crate::tables_data::operations::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "shop_product_variants".into(),
            data: common::cell_input::value_writes([("shop_label".into(), Value { kind: Some(Kind::Text("Draft".into())) })]),
        },
        &shop.indexer,
    )).await.unwrap();
    assert_eq!(variant.inserted_id, id);
    sqlx::query("UPDATE eshop_outbox SET state = 'rejected' WHERE resource = 'product_variants'")
        .execute(&pool).await.unwrap();
    erp_edit(&shop.db, &shop.indexer, "shop_product_variants", id, "shop_label", "Revised").await;
    assert!(exchanged(&shop.db, "shop_product_variants", id, "label").await.is_empty());

    sqlx::query("UPDATE shop_links SET enabled = FALSE WHERE schema_id = $1 AND resource = 'products'")
        .bind(shop.connection.schema).execute(&pool).await.unwrap();
    erp_edit(&shop.db, &shop.indexer, "shop_products", id, "shop_name", "Local").await;
    assert_eq!(exchanged(&shop.db, "shop_products", id, "name").await, ["Shared"]);
    shop.assert_no_versions().await;
}

#[sqlx::test(migrations = false)]
async fn exchange_retains_incoming_bodies_after_deletion(pool: sqlx::PgPool) {
    let shop = Box::pin(Exchange::new(&pool)).await;
    assert!(shop.incoming("products", "7", 1, json!({ "name": "First" })).await);
    assert!(shop.incoming("products", "7", 2, json!({ "name": "Second" })).await);
    let id = row_of(&shop.db, "products", "7").await;
    let table = "shop_products";
    assert_eq!(exchanged(&shop.db, table, id, "name").await, ["First", "Second"]);
    let (_, revision) = erp_row(&shop.db, table, id).await;
    Box::pin(crate::tables_data::operations::delete_table_data(
        &pool,
        common::proto::kompress::tables_data::DeleteTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            record_id: id,
            expected_revision: revision,
        },
        &shop.indexer,
        Some(Uuid::new_v4()),
    )).await.unwrap();
    assert_eq!(exchanged(&shop.db, table, id, "name").await, ["First", "Second"]);
    shop.assert_no_versions().await;
}

/// A shop that takes every write to a product and answers with version 1 of it.
/// Returns its address and the whole requests it got.
async fn accepting_shop() -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = requests.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut received = Vec::new();
            let (request, sent) = loop {
                assert_ne!(socket.read_buf(&mut received).await.unwrap(), 0);
                let request = String::from_utf8_lossy(&received).into_owned();
                let Some((head, body)) = request.split_once("\r\n\r\n") else { continue };
                let length = head.to_ascii_lowercase().lines()
                    .find_map(|line| line.strip_prefix("content-length:")?.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if body.len() >= length {
                    let sent: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
                    break (request, sent);
                }
            };
            seen.lock().unwrap().push(request);
            let data = sent.get("data").cloned().unwrap_or_else(|| json!({}));
            let record = json!({ "resource": "products", "key": "42", "version": "1", "data": data }).to_string();
            let response = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{record}", record.len());
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    (address, requests)
}

#[sqlx::test(migrations = false)]
async fn a_reply_lost_to_a_conflict_is_recorded_once_and_its_request_sent_again(pool: sqlx::PgPool) {
    let mut shop = Box::pin(Exchange::new(&pool)).await;
    let (address, requests) = accepting_shop().await;
    shop.connection.shop = Shop::new(&address, "x".repeat(32)).unwrap().for_instance("local");
    crate::diagnostics::init_internal_error_recorder(pool.clone());
    let (db, indexer, table) = (&shop.db, &shop.indexer, "shop_products");
    let row = Box::pin(crate::tables_data::operations::post_table_data(
        db,
        PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            data: common::cell_input::value_writes([("shop_name".into(), Value { kind: Some(Kind::Text("Draft".into())) })]),
        },
        indexer,
    )).await.unwrap().inserted_id;
    erp_edit(db, indexer, table, row, "shop_name", "Published").await;

    // The first one stores the record of the shop, the second one forgets it.
    for method in ["POST", "DELETE"] {
        if method == "DELETE" {
            let (_, revision) = erp_row(db, table, row).await;
            Box::pin(crate::tables_data::operations::delete_table_data(
                &pool,
                common::proto::kompress::tables_data::DeleteTableDataRequest {
                    profile_name: PROFILE.into(),
                    table_name: table.into(),
                    record_id: row,
                    expected_revision: revision,
                },
                indexer,
                None,
            )).await.unwrap();
        }
        sqlx::raw_sql(
            "CREATE OR REPLACE FUNCTION refuse_reply() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'súbežná zmena' USING ERRCODE = '40001'; END; $$;
             CREATE TRIGGER refuse_reply BEFORE INSERT OR DELETE ON shop_syncs
                 FOR EACH ROW EXECUTE FUNCTION refuse_reply();",
        ).execute(&pool).await.unwrap();

        let log = crate::diagnostics::test_log::Log::capture();
        let save = format!("reply to {method}");
        let sending = Box::pin(sync::flush(db, PROFILE, indexer, &shop.connection));
        let status = crate::diagnostics::in_request(Uuid::nil(), save.clone(), sending).await.err().unwrap();
        assert_eq!(status.code(), tonic::Code::Unavailable);
        let detail = "error returned from database: SQLSTATE 40001";
        let (shown, reference) = status.message().split_once(" (reference: ").unwrap();
        assert_eq!(shown, format!("Server temporarily unavailable: {detail}"));
        let reference = Uuid::parse_str(reference.trim_end_matches(')')).unwrap();
        let arguments = status.metadata().get_bin("kompress-message-args-bin").unwrap().to_bytes().unwrap();
        let arguments: HashMap<String, String> = serde_json::from_slice(&arguments).unwrap();
        assert_eq!(arguments, HashMap::from([
            ("reference".to_string(), reference.to_string()),
            ("detail".to_string(), detail.to_string()),
        ]));

        // Every stored diagnostic has exactly one such line, and only the line has the words.
        let failed = log.lines("request failed internally");
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert!(failed[0].contains(&reference.to_string()) && failed[0].contains("súbežná zmena"), "{failed:?}");
        drop(log);
        let stored = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let stored: Vec<(Uuid, String)> =
                    sqlx::query_as("SELECT reference_id, detail FROM internal_errors WHERE grpc_method = $1")
                        .bind(&save).fetch_all(&pool).await.unwrap();
                if !stored.is_empty() {
                    break stored;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }).await.expect("the conflict is stored");
        assert_eq!(stored, [(reference, detail.to_string())]);

        // The row still waits with the request that the shop already knows.
        let (state, request): (String, Option<Uuid>) =
            sqlx::query_as("SELECT state, request_id FROM eshop_outbox WHERE row_id = $1")
                .bind(row).fetch_one(&pool).await.unwrap();
        assert_eq!(state, "pending");
        let request = request.unwrap().to_string();
        sqlx::query("DROP TRIGGER refuse_reply ON shop_syncs").execute(&pool).await.unwrap();
        let report = Box::pin(sync::flush(db, PROFILE, indexer, &shop.connection)).await.unwrap();
        assert_eq!((report.sent, report.attention), (1, 0));
        assert_eq!(outbox_state(db, table, row).await, None);
        let sent = std::mem::take(&mut *requests.lock().unwrap());
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert_eq!(sent[0], sent[1]);
        assert!(sent[0].starts_with(method) && sent[0].contains(&request), "{}", sent[0]);
    }
}

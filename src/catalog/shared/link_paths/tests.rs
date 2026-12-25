use super::*;
use common::cell_input::value_writes;
use common::proto::kompress::common::{
    CellValue, CellWrite, CurrencyFill, Empty, LinkValue, Money, cell_value::Kind,
};
use common::proto::kompress::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, GeneratedColumnAlias, LinkMode,
    LinkedValueDefinition, PostTableDefinitionRequest, RowCurrencyDefinition,
};
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
    SaveRowVersionRequest,
};
use sqlx::{Executor, Row, postgres::PgPoolOptions};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::mpsc;

use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::table_definition::{add_table_columns, post_table_definition};
use crate::tables_data::{
    delete_table_data, get_table_data, post_table_data, put_table_data, save_row_version,
};

struct TestEnv {
    pool: DatabaseContext,
    profile: String,
    schema_id: i64,
    indexer: mpsc::Sender<IndexCommand>,
    _receiver: mpsc::Receiver<IndexCommand>,
}

impl TestEnv {
    async fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let url = std::env::var("TEST_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .expect("TEST_DATABASE_URL or DATABASE_URL must be set");
        let pg_pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .unwrap();
        static MIGRATED: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
        MIGRATED
            .get_or_init(|| async {
                crate::db::migrate_modules(
                    &pg_pool,
                    &["accounting".into(), "exchange_rates".into()],
                )
                .await
                .unwrap();
            })
            .await;
        let pool = DatabaseContext::uncached(pg_pool);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let profile = format!(
            "lp_test_{}_{}_{}",
            std::process::id(),
            jiff::Timestamp::now().as_nanosecond(),
            seq,
        );
        let mut tx = pool.begin().await.unwrap();
        let schema_id: i64 = sqlx::query_scalar(
            "INSERT INTO schemas (name, description, accounting_currency) \
             VALUES ($1, '', 'EUR') RETURNING id",
        )
        .bind(&profile)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        tx.execute(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{profile}\"")))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let (indexer, receiver) = mpsc::channel::<IndexCommand>(64);
        Self {
            pool,
            profile,
            schema_id,
            indexer,
            _receiver: receiver,
        }
    }

    async fn table_id(&self, table: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
        )
        .bind(self.schema_id)
        .bind(table)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn physical_column(&self, table: &str, display_name: &str) -> String {
        let table_id = self.table_id(table).await;
        sqlx::query_scalar(
            "SELECT physical_name FROM table_definition_columns \
             WHERE table_definition_id = $1 AND display_name = $2",
        )
        .bind(table_id)
        .bind(display_name)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn link_version_column(&self, table: &str, display_name: &str) -> String {
        let table_id = self.table_id(table).await;
        sqlx::query_scalar(
            "SELECT link.version_column_name \
             FROM table_definition_links link \
             JOIN table_definition_columns col ON col.id = link.column_id \
             WHERE col.table_definition_id = $1 AND col.display_name = $2",
        )
        .bind(table_id)
        .bind(display_name)
        .fetch_one(&*self.pool)
        .await
        .unwrap()
    }

    async fn create_table(
        &self,
        name: &str,
        columns: Vec<ColumnDefinition>,
        row_display_columns: Vec<&str>,
    ) {
        self.create_table_with_aliases(name, columns, row_display_columns, Vec::new())
            .await;
    }

    async fn create_table_with_aliases(
        &self,
        name: &str,
        columns: Vec<ColumnDefinition>,
        row_display_columns: Vec<&str>,
        generated_aliases: Vec<GeneratedColumnAlias>,
    ) {
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: name.into(),
                columns,
                row_display_columns: row_display_columns.into_iter().map(str::to_owned).collect(),
                generated_aliases,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    async fn cleanup(self) {
        let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
            self.profile
        )))
        .execute(&*self.pool)
        .await;
        let _ = sqlx::query("DELETE FROM schemas WHERE id = $1")
            .bind(self.schema_id)
            .execute(&*self.pool)
            .await;
        self.pool.close().await;
    }
}

fn col(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        ..Default::default()
    }
}

fn link_col(name: &str, target: &str, mode: LinkMode) -> ColumnDefinition {
    ColumnDefinition {
        link_mode: mode as i32,
        ..col(name, &format!("link({target})"))
    }
}

fn linked(name: &str, link: &str, source: &str, mode: LinkMode, overridable: bool) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.into(),
            source_column: source.into(),
            mode: mode as i32,
            overridable,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn text_val(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.into())),
    }
}

fn decimal_val(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Decimal(value.into())),
    }
}

fn money_val(amount: &str, currency: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Money(Money {
            amount: amount.into(),
            currency: currency.into(),
        })),
    }
}

fn link_val(id: i64) -> CellValue {
    CellValue {
        kind: Some(Kind::Link(LinkValue { id, version: None })),
    }
}

fn empty_val() -> CellValue {
    CellValue {
        kind: Some(Kind::Empty(Empty {})),
    }
}

#[tokio::test]
async fn lookup_through_lookup() {
    let env = TestEnv::new().await;
    env.create_table(
        "c",
        vec![col("name", "text"), col("extra", "text")],
        vec!["name"],
    )
    .await;
    env.create_table(
        "b",
        vec![
            col("plain", "text"),
            link_col("c_link", "c", LinkMode::Lookup),
            linked("b_name", "c_link", "name", LinkMode::Lookup, false),
            linked("b_unused", "c_link", "extra", LinkMode::Lookup, false),
        ],
        vec!["plain"],
    )
    .await;
    env.create_table(
        "a",
        vec![
            link_col("b_link", "b", LinkMode::Lookup),
            linked("a_name", "b_link", "b_name", LinkMode::Lookup, false),
            linked("a_plain", "b_link", "plain", LinkMode::Lookup, false),
        ],
        vec!["a_name"],
    )
    .await;

    let a_id = env.table_id("a").await;
    let b_unused_phys = env.physical_column("b", "b_unused").await;
    let c_extra_phys = env.physical_column("c", "extra").await;
    let a_source = load(&*env.pool, a_id, false, None).await.unwrap();
    let sql = a_source.read_sql();
    assert!(
        !sql.contains(&format!("AS {}", quote(&b_unused_phys))),
        "Narrowed read_sql must omit unneeded projection on b: {sql}"
    );
    assert!(
        !sql.contains(&format!("current_row.{}", quote(&c_extra_phys))),
        "Narrowed read_sql must omit unneeded column on c: {sql}"
    );
    // Plain stored column on b must read the raw physical table b directly.
    let raw_b = format!("FROM \"{}\".\"b\" current_row", env.profile);
    assert!(
        sql.contains(&raw_b),
        "Plain column on b must read raw physical table: {sql}"
    );

    let c_row = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "c".into(),
            data: value_writes([
                ("name".into(), text_val("First")),
                ("extra".into(), text_val("Unused")),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let b_row = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "b".into(),
            data: value_writes([
                ("plain".into(), text_val("PlainB")),
                ("c_link".into(), link_val(c_row.inserted_id)),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let a_row = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "a".into(),
            data: value_writes([("b_link".into(), link_val(b_row.inserted_id))]),
        },
        &env.indexer,
    )
    .await
    .unwrap();

    let read = get_table_data(
        &env.pool,
        GetTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "a".into(),
            id: a_row.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.data["a_name"], "First");
    assert_eq!(read.data["a_plain"], "PlainB");

    // Updating c propagates through b to a.
    put_table_data(
        &env.pool,
        PutTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "c".into(),
            id: c_row.inserted_id,
            expected_revision: c_row.row_revision,
            data: value_writes([("name".into(), text_val("Second"))]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let read = get_table_data(
        &env.pool,
        GetTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "a".into(),
            id: a_row.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.data["a_name"], "Second");

    // Soft-deleting c directly causes the LOOKUP through b to read as empty.
    let mut tx = env.pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{}\".c SET deleted = TRUE WHERE id = $1",
        env.profile
    )))
    .bind(c_row.inserted_id)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("DELETE FROM pg_temp.live_changes")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let read = get_table_data(
        &env.pool,
        GetTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "a".into(),
            id: a_row.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.data["a_name"], "");
    assert_eq!(read.data["a_plain"], "PlainB");

    env.cleanup().await;
}

#[tokio::test]
async fn copied_pinned_to_older_version_after_source_changed() {
    let env = TestEnv::new().await;
    env.create_table(
        "cards",
        vec![col("name", "text"), col("price", "numeric")],
        vec!["name"],
    )
    .await;
    env.create_table(
        "lines",
        vec![
            link_col("card", "cards", LinkMode::Copied),
            linked("card_name", "card", "name", LinkMode::Copied, false),
            linked("card_price", "card", "price", LinkMode::Copied, false),
        ],
        vec!["card_name"],
    )
    .await;

    let card = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "cards".into(),
            data: value_writes([
                ("name".into(), text_val("Old")),
                ("price".into(), decimal_val("10")),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let line = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "lines".into(),
            data: value_writes([("card".into(), link_val(card.inserted_id))]),
        },
        &env.indexer,
    )
    .await
    .unwrap();

    let saved = save_row_version(
        &env.pool,
        SaveRowVersionRequest {
            profile_name: env.profile.clone(),
            table_name: "cards".into(),
            id: card.inserted_id,
            expected_revision: card.row_revision,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    let updated = put_table_data(
        &env.pool,
        PutTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "cards".into(),
            id: card.inserted_id,
            expected_revision: saved.row_revision,
            data: value_writes([
                ("name".into(), text_val("New")),
                ("price".into(), decimal_val("25")),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();

    let read = get_table_data(
        &env.pool,
        GetTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "lines".into(),
            id: line.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.data["card_name"], "Old");
    assert_eq!(read.data["card_price"], "10");

    // Soft-deleting the source keeps the pinned version readable.
    delete_table_data(
        &env.pool,
        DeleteTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "cards".into(),
            record_id: card.inserted_id,
            expected_revision: updated.row_revision,
        },
        &env.indexer,
        None,
    )
    .await
    .unwrap();
    let read = get_table_data(
        &env.pool,
        GetTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "lines".into(),
            id: line.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.data["card_name"], "Old");
    assert_eq!(read.data["card_price"], "10");

    env.cleanup().await;
}

#[tokio::test]
async fn manual_null_on_overridable_column() {
    let env = TestEnv::new().await;
    env.create_table(
        "cards",
        vec![col("name", "text"), col("price", "numeric")],
        vec!["name"],
    )
    .await;
    env.create_table(
        "lines",
        vec![
            link_col("card", "cards", LinkMode::Copied),
            linked("price", "card", "price", LinkMode::Copied, true),
            linked("card_name", "card", "name", LinkMode::Copied, false),
        ],
        vec!["card_name"],
    )
    .await;

    let lines_id = env.table_id("lines").await;
    let lines_source = load(&*env.pool, lines_id, false, None).await.unwrap();
    let live_sql = lines_source.read_sql();
    assert!(
        !live_sql.contains("to_jsonb(link_overrides)"),
        "Live read_sql must not use to_jsonb/jsonb_populate_record for overridable columns: {live_sql}"
    );
    let overrides_sql = lines_source
        .overrides_sql()
        .expect("Table with overridable column must expose overrides_sql");

    let card = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "cards".into(),
            data: value_writes([
                ("name".into(), text_val("Alpha")),
                ("price".into(), decimal_val("99.50")),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let line = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "lines".into(),
            data: HashMap::from([("card".into(), link_val(card.inserted_id).into())]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let read = get_table_data(
        &env.pool,
        GetTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "lines".into(),
            id: line.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.data["price"], "99.50");
    assert_eq!(read.data["card_name"], "Alpha");

    // Set a manual NULL override: it must hide the nonempty copied source.
    let cleared = put_table_data(
        &env.pool,
        PutTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "lines".into(),
            id: line.inserted_id,
            expected_revision: line.row_revision,
            data: HashMap::from([("price".into(), CellWrite::manual(empty_val()))]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let read = get_table_data(
        &env.pool,
        GetTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "lines".into(),
            id: line.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.data["price"], "");
    assert_eq!(read.data["card_name"], "Alpha");

    // overrides_sql exposes raw manual cell, :manual, :copied, and link version column.
    let price_phys = env.physical_column("lines", "price").await;
    let card_ver = env.link_version_column("lines", "card").await;
    let ov_row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT o.{price}::TEXT AS raw_price, o.{manual} AS is_manual, o.{copied}::TEXT AS copied_price, o.{ver} AS card_ver \
         FROM {overrides_sql} o WHERE o.id = $1",
        price = quote(&price_phys),
        manual = quote(&manual_column(&price_phys)),
        copied = quote(&copied_column(&price_phys)),
        ver = quote(&card_ver),
    )))
    .bind(line.inserted_id)
    .fetch_one(&*env.pool)
    .await
    .unwrap();
    assert_eq!(ov_row.get::<Option<String>, _>("raw_price"), None);
    assert!(ov_row.get::<bool, _>("is_manual"));
    assert_eq!(
        ov_row.get::<Option<String>, _>("copied_price").as_deref(),
        Some("99.50")
    );
    assert_eq!(ov_row.get::<Option<i64>, _>("card_ver"), Some(1));

    // Historical snapshot also preserves the manual NULL.
    let saved = save_row_version(
        &env.pool,
        SaveRowVersionRequest {
            profile_name: env.profile.clone(),
            table_name: "lines".into(),
            id: line.inserted_id,
            expected_revision: cleared.row_revision,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    let snap_price: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT s.{price}::TEXT FROM table_row_versions v \
         CROSS JOIN LATERAL {snap} s \
         WHERE v.table_definition_id = $1 AND v.source_row_id = $2 AND v.version_number = $3",
        price = quote(&price_phys),
        snap = lines_source.snapshot_sql("v.snapshot"),
    )))
    .bind(lines_id)
    .bind(line.inserted_id)
    .bind(saved.saved_version)
    .fetch_one(&*env.pool)
    .await
    .unwrap();
    assert_eq!(snap_price, None);

    env.cleanup().await;
}

#[tokio::test]
async fn suspended_lookup() {
    let env = TestEnv::new().await;
    env.create_table(
        "customers",
        vec![col("name", "text"), col("city", "text")],
        vec!["name"],
    )
    .await;
    env.create_table(
        "orders",
        vec![
            link_col("customer", "customers", LinkMode::Lookup),
            linked("customer_name", "customer", "name", LinkMode::Lookup, false),
            linked("customer_city", "customer", "city", LinkMode::Lookup, false),
        ],
        vec!["customer_name"],
    )
    .await;

    let customer = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "customers".into(),
            data: value_writes([
                ("name".into(), text_val("Initial")),
                ("city".into(), text_val("Kosice")),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let order = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "orders".into(),
            data: value_writes([("customer".into(), link_val(customer.inserted_id))]),
        },
        &env.indexer,
    )
    .await
    .unwrap();

    let orders_id = env.table_id("orders").await;
    let name_phys = env.physical_column("orders", "customer_name").await;
    let city_phys = env.physical_column("orders", "customer_city").await;
    sqlx::query(
        "INSERT INTO table_row_lookup_suspensions (schema_id, table_definition_id, row_id, lookup_values) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(env.schema_id)
    .bind(orders_id)
    .bind(order.inserted_id)
    .bind(serde_json::json!({
        name_phys: "Frozen",
        city_phys: serde_json::Value::Null,
    }))
    .execute(&*env.pool)
    .await
    .unwrap();

    put_table_data(
        &env.pool,
        PutTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "customers".into(),
            id: customer.inserted_id,
            expected_revision: customer.row_revision,
            data: value_writes([
                ("name".into(), text_val("Changed")),
                ("city".into(), text_val("Bratislava")),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();

    let read = get_table_data(
        &env.pool,
        GetTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "orders".into(),
            id: order.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.data["customer_name"], "Frozen");
    assert_eq!(read.data["customer_city"], "");

    env.cleanup().await;
}

#[tokio::test]
async fn money_with_linked_currency() {
    let env = TestEnv::new().await;
    env.create_table("aux", vec![col("label", "text")], vec!["label"])
        .await;
    let mut acct_amount = col("amount", "money");
    acct_amount.row_currency = Some(RowCurrencyDefinition {
        fill: CurrencyFill::Manual as i32,
        ..Default::default()
    });
    env.create_table(
        "accounts",
        vec![
            acct_amount,
            link_col("aux_link", "aux", LinkMode::Lookup),
            linked("aux_label", "aux_link", "label", LinkMode::Lookup, false),
        ],
        vec!["currency"],
    )
    .await;
    let mut price = col("price", "money");
    price.row_currency = Some(RowCurrencyDefinition {
        column: "denomination".into(),
        fill: CurrencyFill::LockedToSource as i32,
        source_link_column: "account".into(),
        source_column: "currency".into(),
    });
    env.create_table(
        "products",
        vec![
            link_col("account", "accounts", LinkMode::Lookup),
            link_col("extra_account", "accounts", LinkMode::Lookup),
            price,
            linked(
                "unused_acct",
                "extra_account",
                "aux_label",
                LinkMode::Lookup,
                false,
            ),
        ],
        vec!["price"],
    )
    .await;
    env.create_table_with_aliases(
        "prices",
        vec![
            link_col("live_product", "products", LinkMode::Lookup),
            linked("live_amount", "live_product", "price", LinkMode::Lookup, false),
            link_col("copied_product", "products", LinkMode::Copied),
            linked("copied_amount", "copied_product", "price", LinkMode::Copied, false),
        ],
        vec!["live_amount", "copied_amount"],
        vec![
            GeneratedColumnAlias {
                generated_name: "live_amount_currency".into(),
                alias: "live_currency".into(),
            },
            GeneratedColumnAlias {
                generated_name: "copied_amount_currency".into(),
                alias: "copied_currency".into(),
            },
        ],
    )
    .await;

    let prices_id = env.table_id("prices").await;
    let prices_sql = load(&*env.pool, prices_id, false, None)
        .await
        .unwrap()
        .read_sql();
    assert!(
        !prices_sql.contains("\"aux\""),
        "Narrowed currency target must omit unneeded projections on accounts: {prices_sql}"
    );
    assert!(
        prices_sql.contains(&format!("FROM \"{}\".\"accounts\" currency_source", env.profile)),
        "Plain currency column on accounts must read raw physical table: {prices_sql}"
    );
    assert!(
        prices_sql.contains(&format!("FROM \"{}\".\"products\" current_row", env.profile)),
        "Plain money and link columns on products must read raw physical table: {prices_sql}"
    );

    let usd = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "accounts".into(),
            data: value_writes([("currency".into(), text_val("USD"))]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let eur = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "accounts".into(),
            data: value_writes([("currency".into(), text_val("EUR"))]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let product = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "products".into(),
            data: value_writes([
                ("account".into(), link_val(usd.inserted_id)),
                ("price".into(), money_val("10.5", "USD")),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();
    let row = post_table_data(
        &env.pool,
        PostTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "prices".into(),
            data: value_writes([
                ("live_product".into(), link_val(product.inserted_id)),
                ("copied_product".into(), link_val(product.inserted_id)),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();

    let saved = save_row_version(
        &env.pool,
        SaveRowVersionRequest {
            profile_name: env.profile.clone(),
            table_name: "products".into(),
            id: product.inserted_id,
            expected_revision: product.row_revision,
        },
        uuid::Uuid::nil(),
    )
    .await
    .unwrap();
    put_table_data(
        &env.pool,
        PutTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "products".into(),
            id: product.inserted_id,
            expected_revision: saved.row_revision,
            data: value_writes([
                ("account".into(), link_val(eur.inserted_id)),
                ("price".into(), money_val("20.5", "EUR")),
            ]),
        },
        &env.indexer,
    )
    .await
    .unwrap();

    let read = get_table_data(
        &env.pool,
        GetTableDataRequest {
            profile_name: env.profile.clone(),
            table_name: "prices".into(),
            id: row.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(read.data["live_amount"], "20.50");
    assert_eq!(read.data["live_currency"], "EUR");
    assert_eq!(read.data["copied_amount"], "10.50");
    assert_eq!(read.data["copied_currency"], "USD");

    env.cleanup().await;
}

#[tokio::test]
async fn refused_circle_across_unneeded_column() {
    let env = TestEnv::new().await;
    env.create_table("b", vec![col("plain", "text")], vec!["plain"])
        .await;
    env.create_table(
        "a",
        vec![
            col("val", "text"),
            link_col("b_link", "b", LinkMode::Lookup),
            linked("b_plain", "b_link", "plain", LinkMode::Lookup, false),
        ],
        vec!["val"],
    )
    .await;

    // Even though a only reads plain stored column b.plain, adding a projection on b
    // back to a creates a table cycle that must be refused.
    let err = add_table_columns(
        &env.pool,
        AddTableColumnsRequest {
            profile_name: env.profile.clone(),
            table_name: "b".into(),
            columns: vec![
                link_col("a_link", "a", LinkMode::Lookup),
                linked("a_val", "a_link", "val", LinkMode::Lookup, false),
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // Also verify compile() itself refuses a cycle b -> c -> b when compiling a,
    // even though a only reads b.plain and never selects b's cyclic column.
    let make_source = |name: &str| TableSource {
        schema_id: 1,
        schema: "s".into(),
        relation: name.into(),
        storage: None,
        link_paths: None,
    };
    let proj = |output: &str, link: &str, source: &str, target_id: i64| CatalogProjection {
        output: output.into(),
        output_version: None,
        link: link.into(),
        version_column_name: format!("{link}_version"),
        source: source.into(),
        target_id,
        field_type: common::field_type::FieldType::Text,
        mode: LinkMode::Lookup,
        row_currency: common::row_currency::RowCurrency::None,
        currency_target_id: None,
        currency_version: None,
        source_version: None,
        overridable: false,
    };
    let catalog = HashMap::from([
        (
            1,
            CatalogTable {
                source: make_source("a"),
                columns: vec!["id".into(), "b_link".into()],
                projections: vec![proj("b_plain", "b_link", "plain", 2)],
                invoice_status: None,
            },
        ),
        (
            2,
            CatalogTable {
                source: make_source("b"),
                columns: vec!["id".into(), "plain".into(), "c_link".into()],
                projections: vec![proj("c_val", "c_link", "plain", 3)],
                invoice_status: None,
            },
        ),
        (
            3,
            CatalogTable {
                source: make_source("c"),
                columns: vec!["id".into(), "plain".into(), "b_link".into()],
                projections: vec![proj("b_back", "b_link", "plain", 2)],
                invoice_status: None,
            },
        ),
    ]);
    let err = compile(1, &catalog).unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    env.cleanup().await;
}

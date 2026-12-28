//! Bug hunt: copied links, saved row versions and ledgers kept in table columns.
//! Every test states the correct behaviour, so a failing test shows the bug.

#[path = "common/mod.rs"]
#[allow(dead_code)]
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ::common::proto::kompress::common::{CellValue, CellWrite, LinkValue, cell_value::Kind};
use ::common::proto::kompress::table_definition::{
    BooleanLedgerOperator, ColumnDefinition, LedgerPostingDefinition, LedgerPostingDirection,
    LinkMode, LinkedValueDefinition, PostTableDefinitionRequest,
};
use ::common::proto::kompress::table_script::PostTableScriptRequest;
use ::common::proto::kompress::tables_data::{
    DeleteTableDataRequest, GetTableDataRequest, GetTableDataResponse, GetTableDataVersionRequest,
    PostTableDataRequest, PutTableDataRequest, SaveRowVersionRequest,
};
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::table_script::post_table_script;
use server::tables_data::{
    delete_table_data, get_table_data, get_table_data_version_for_timezone, post_table_data,
    put_table_data, save_row_version,
};
use sqlx::postgres::PgPoolOptions;
use tokio::sync::{Notify, mpsc};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::common::{manual_cell, setup_isolated_db, test_profile_name};

fn value(kind: Kind) -> CellValue {
    CellValue { kind: Some(kind) }
}

fn text(content: &str) -> CellWrite {
    value(Kind::Text(content.to_string())).into()
}

fn int(number: i64) -> CellWrite {
    value(Kind::Integer(number)).into()
}

fn boolean(flag: bool) -> CellWrite {
    value(Kind::Boolean(flag)).into()
}

fn day(date: &str) -> CellWrite {
    value(Kind::Temporal(date.to_string())).into()
}

fn link(id: i64) -> CellWrite {
    value(Kind::Link(LinkValue { id, version: None })).into()
}

/// A link that names the version of the linked row the user wants.
fn link_at(id: i64, version: i64) -> CellWrite {
    value(Kind::Link(LinkValue {
        id,
        version: Some(version),
    }))
    .into()
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        field_type: field_type.to_string(),
        ..Default::default()
    }
}

fn copied_link(name: &str, target: &str) -> ColumnDefinition {
    ColumnDefinition {
        link_mode: LinkMode::Copied.into(),
        ..column(name, &format!("link({target})"))
    }
}

fn copied_value(name: &str, link: &str, source: &str, overridable: bool) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.to_string(),
            source_column: source.to_string(),
            mode: LinkMode::Copied.into(),
            overridable,
        }),
        ..Default::default()
    }
}

/// A column of a movement that posts its value to the linked goods.
fn posting(name: &str, field_type: &str, target: &str, date: &str) -> ColumnDefinition {
    ColumnDefinition {
        ledger_postings: vec![LedgerPostingDefinition {
            link_column: "goods".to_string(),
            target_column: target.to_string(),
            date_column: date.to_string(),
            direction: LedgerPostingDirection::Add.into(),
        }],
        ..column(name, field_type)
    }
}

struct Bench {
    pool: DatabaseContext,
    profile: String,
    indexer: mpsc::Sender<IndexCommand>,
}

impl Bench {
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let profile = test_profile_name(&pool).await;
        let (indexer, mut commands) = mpsc::channel(100);
        tokio::spawn(async move { while commands.recv().await.is_some() {} });
        Self {
            pool,
            profile,
            indexer,
        }
    }

    async fn define(&self, table: &str, columns: Vec<ColumnDefinition>) {
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                columns,
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("setup: define table {table}: {error}"));
    }

    async fn formula(&self, table: &str, target: &str, script: &str) {
        let table_id: i64 = sqlx::query_scalar(
            "SELECT definition.id FROM table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = $2",
        )
        .bind(&self.profile)
        .bind(table)
        .fetch_one(&self.pool)
        .await
        .unwrap_or_else(|error| panic!("setup: find table {table}: {error}"));
        post_table_script(
            &self.pool,
            PostTableScriptRequest {
                table_definition_id: table_id,
                target_column: target.to_string(),
                script: script.to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("setup: formula of {table}.{target}: {error}"));
    }

    async fn try_insert(&self, table: &str, data: Vec<(&str, CellWrite)>) -> Result<i64, Status> {
        post_table_data(
            &self.pool,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                data: data
                    .into_iter()
                    .map(|(name, cell)| (name.to_string(), cell))
                    .collect(),
            },
            &self.indexer,
        )
        .await
        .map(|response| response.inserted_id)
    }

    async fn insert(&self, table: &str, data: Vec<(&str, CellWrite)>) -> i64 {
        self.try_insert(table, data)
            .await
            .unwrap_or_else(|error| panic!("setup: insert into {table}: {error}"))
    }

    async fn read(&self, table: &str, id: i64) -> GetTableDataResponse {
        read_row(&self.pool, &self.profile, table, id, None)
            .await
            .unwrap_or_else(|error| panic!("setup: read {table} {id}: {error}"))
    }

    async fn cell(&self, table: &str, id: i64, name: &str) -> String {
        self.read(table, id)
            .await
            .data
            .remove(name)
            .unwrap_or_else(|| panic!("setup: {table} has no column {name}"))
    }

    async fn revision(&self, table: &str, id: i64) -> i64 {
        self.cell(table, id, "row_revision")
            .await
            .parse::<i64>()
            .unwrap_or_else(|error| panic!("setup: revision of {table} {id}: {error}"))
    }

    async fn try_update(
        &self,
        table: &str,
        id: i64,
        data: Vec<(&str, CellWrite)>,
    ) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        put_table_data(
            &self.pool,
            PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
                data: data
                    .into_iter()
                    .map(|(name, cell)| (name.to_string(), cell))
                    .collect(),
                expected_revision,
            },
            &self.indexer,
        )
        .await
        .map(|_| ())
    }

    async fn update(&self, table: &str, id: i64, data: Vec<(&str, CellWrite)>) {
        self.try_update(table, id, data)
            .await
            .unwrap_or_else(|error| panic!("setup: update {table} {id}: {error}"));
    }

    async fn try_delete(&self, table: &str, id: i64) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        delete_table_data(
            &self.pool,
            DeleteTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                record_id: id,
                expected_revision,
            },
            &self.indexer,
            None,
        )
        .await
        .map(|_| ())
    }

    async fn delete(&self, table: &str, id: i64) {
        self.try_delete(table, id)
            .await
            .unwrap_or_else(|error| panic!("setup: delete {table} {id}: {error}"));
    }

    /// Keeps the current version of the row and returns its number.
    async fn save_version(&self, table: &str, id: i64) -> i64 {
        let expected_revision = self.revision(table, id).await;
        save_row_version(
            &self.pool,
            SaveRowVersionRequest {
                profile_name: self.profile.clone(),
                table_name: table.to_string(),
                id,
                expected_revision,
            },
            Uuid::nil(),
        )
        .await
        .unwrap_or_else(|error| panic!("setup: save a version of {table} {id}: {error}"))
        .saved_version
    }
}

/// Reads the row as it is now, or at one version.
async fn read_row(
    pool: &DatabaseContext,
    profile: &str,
    table: &str,
    id: i64,
    version: Option<i64>,
) -> Result<GetTableDataResponse, Status> {
    let (profile_name, table_name) = (profile.to_string(), table.to_string());
    match version {
        Some(version) => {
            get_table_data_version_for_timezone(
                pool,
                GetTableDataVersionRequest {
                    profile_name,
                    table_name,
                    id,
                    version,
                },
                "UTC",
            )
            .await
        }
        None => {
            get_table_data(
                pool,
                GetTableDataRequest {
                    profile_name,
                    table_name,
                    id,
                },
            )
            .await
        }
    }
}

/// Finding: scripts_ignore_saved_link_version. Already fixed, so this should pass.
#[tokio::test]
async fn a_formula_keeps_the_copied_price_after_the_product_changes_and_is_deleted() {
    let bench = Bench::new().await;
    bench
        .define(
            "products",
            vec![column("name", "text"), column("price", "int")],
        )
        .await;
    bench
        .define(
            "orders",
            vec![
                copied_link("product", "products"),
                column("quantity", "int"),
                column("total", "int"),
            ],
        )
        .await;
    bench
        .formula(
            "orders",
            "total",
            r#"(decimal-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#,
        )
        .await;
    let product = bench
        .insert(
            "products",
            vec![("name", text("Paint")), ("price", int(10))],
        )
        .await;
    let order = bench
        .insert(
            "orders",
            vec![("product", link(product)), ("quantity", int(2))],
        )
        .await;
    assert_eq!(
        bench.cell("orders", order, "total").await,
        "20",
        "setup: the new order must cost 2 times 10"
    );

    bench
        .update("products", product, vec![("price", int(20))])
        .await;
    assert_eq!(
        bench.read("products", product).await.row_version,
        2,
        "setup: changing the price must keep the version the order copied"
    );
    bench
        .try_update("orders", order, vec![("quantity", int(3))])
        .await
        .unwrap_or_else(|error| {
            panic!("the order must stay editable after its product changed: {error}")
        });
    assert_eq!(
        bench.cell("orders", order, "total").await,
        "30",
        "the order copied the price 10, so 3 pieces cost 30 (60 means today's price was used)"
    );

    bench.delete("products", product).await;
    bench
        .try_update("orders", order, vec![("quantity", int(4))])
        .await
        .unwrap_or_else(|error| {
            panic!("the order must stay editable after its product was deleted: {error}")
        });
    assert_eq!(
        bench.cell("orders", order, "total").await,
        "40",
        "the order still holds the copied price 10 after its product was deleted"
    );
}

/// Stops a reader between two of its database calls. The reader has a single
/// connection, so it cannot start another call while a returned one is held.
struct Pause {
    after_call: usize,
    calls: AtomicUsize,
    reached: Notify,
    resume: Notify,
}

impl Pause {
    fn after(call: usize) -> Arc<Self> {
        Arc::new(Self {
            after_call: call,
            calls: AtomicUsize::new(0),
            reached: Notify::new(),
            resume: Notify::new(),
        })
    }

    async fn connection_returned(&self) {
        if self.calls.fetch_add(1, Ordering::SeqCst) + 1 == self.after_call {
            self.reached.notify_one();
            self.resume.notified().await;
        }
    }

    fn reader(self: &Arc<Self>, pool: &DatabaseContext) -> DatabaseContext {
        let pause = self.clone();
        DatabaseContext::uncached(
            PgPoolOptions::new()
                .max_connections(1)
                .after_release(move |_connection, _metadata| {
                    let pause = pause.clone();
                    Box::pin(async move {
                        pause.connection_returned().await;
                        Ok(true)
                    })
                })
                .connect_lazy_with((*pool.connect_options()).clone()),
        )
    }
}

#[derive(Clone, Copy)]
enum Change {
    Edit,
    EditAndDelete,
}

/// Version 1 of every row holds amount 10. The change keeps version 1 and
/// stores amount 20 as version 2.
async fn change_row(bench: &Bench, id: i64, change: Change) {
    let saved = bench.save_version("records", id).await;
    assert_eq!(saved, 1, "setup: the saved version must be version 1");
    bench.update("records", id, vec![("amount", int(20))]).await;
    if let Change::EditAndDelete = change {
        bench.delete("records", id).await;
    }
}

type Seen = Result<(i64, String), (Code, String)>;

async fn read_amount(pool: &DatabaseContext, profile: &str, id: i64, version: Option<i64>) -> Seen {
    match read_row(pool, profile, "records", id, version).await {
        Ok(row) => Ok((
            row.row_version,
            row.data.get("amount").cloned().unwrap_or_default(),
        )),
        Err(error) => Err((error.code(), error.message().to_string())),
    }
}

/// Reads a fresh row again and again. Each time the row changes at the next
/// point between two database calls of the reader, until no point is left.
async fn reads_with_a_change_at_every_point(
    bench: &Bench,
    version: Option<i64>,
    change: Change,
) -> Vec<(usize, Seen)> {
    const MOST_CALLS: usize = 150;
    let mut seen = Vec::new();
    for call in 1..=MOST_CALLS {
        let id = bench.insert("records", vec![("amount", int(10))]).await;
        let pause = Pause::after(call);
        let reader = pause.reader(&bench.pool);
        let mut read = std::pin::pin!(read_amount(&reader, &bench.profile, id, version));
        let undisturbed = tokio::select! {
            biased;
            result = &mut read => Some(result),
            () = pause.reached.notified() => None,
        };
        if let Some(result) = undisturbed {
            // Let a connection returned after the last call go.
            pause.resume.notify_one();
            assert_eq!(
                result,
                Ok((1, "10".to_string())),
                "setup: a read without any change must show version 1 with amount 10"
            );
            assert!(
                seen.len() > 1,
                "setup: the reader must be stopped between its database calls"
            );
            return seen;
        }
        change_row(bench, id, change).await;
        pause.resume.notify_one();
        let result = tokio::time::timeout(Duration::from_secs(40), read)
            .await
            .unwrap_or_else(|_| panic!("setup: the read stopped after call {call} must finish"));
        seen.push((call, result));
    }
    panic!("setup: the read needed more than {MOST_CALLS} database calls");
}

fn describe(reads: Vec<(usize, Seen)>) -> String {
    reads
        .into_iter()
        .map(|(call, seen)| match seen {
            Ok((version, amount)) => {
                format!("changed after database call {call}: version {version}, amount {amount}")
            }
            Err((code, message)) => {
                format!("changed after database call {call}: refused with {code:?} {message}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Finding: version_read_can_return_newer_data. Fails while the bug exists.
#[tokio::test]
async fn a_requested_version_never_shows_values_saved_after_it() {
    let bench = Bench::new().await;
    bench.define("records", vec![column("amount", "int")]).await;
    let control = bench.insert("records", vec![("amount", int(10))]).await;
    change_row(&bench, control, Change::Edit).await;
    assert_eq!(
        read_amount(&bench.pool, &bench.profile, control, None).await,
        Ok((2, "20".to_string())),
        "setup: the changed row must be version 2 with amount 20"
    );
    assert_eq!(
        read_amount(&bench.pool, &bench.profile, control, Some(1)).await,
        Ok((1, "10".to_string())),
        "setup: version 1 must keep amount 10 when nothing happens during the read"
    );

    let mut wrong = reads_with_a_change_at_every_point(&bench, Some(1), Change::Edit).await;
    wrong.retain(|(_, seen)| *seen != Ok((1, "10".to_string())));
    assert!(
        wrong.is_empty(),
        "version 1 holds amount 10 whenever it is read, but reading version 1 gave:\n{}",
        describe(wrong)
    );
}

/// Finding: version_read_can_return_newer_data, the row is deleted as well.
/// Fails while the bug exists.
#[tokio::test]
async fn a_saved_version_is_found_when_its_row_is_deleted_during_the_read() {
    let bench = Bench::new().await;
    bench.define("records", vec![column("amount", "int")]).await;
    let control = bench.insert("records", vec![("amount", int(10))]).await;
    change_row(&bench, control, Change::EditAndDelete).await;
    assert_eq!(
        read_amount(&bench.pool, &bench.profile, control, Some(1)).await,
        Ok((1, "10".to_string())),
        "setup: version 1 of a deleted row must stay readable when nothing happens during the read"
    );

    let mut wrong =
        reads_with_a_change_at_every_point(&bench, Some(1), Change::EditAndDelete).await;
    wrong.retain(|(_, seen)| *seen != Ok((1, "10".to_string())));
    assert!(
        wrong.is_empty(),
        "version 1 exists before, during and after the deletion, but reading version 1 gave:\n{}",
        describe(wrong)
    );
}

/// Finding: version_read_can_return_newer_data, an ordinary read.
/// Fails while the bug exists.
#[tokio::test]
async fn an_ordinary_read_never_labels_new_values_with_the_old_version() {
    let bench = Bench::new().await;
    bench.define("records", vec![column("amount", "int")]).await;

    let mut wrong = reads_with_a_change_at_every_point(&bench, None, Change::Edit).await;
    wrong.retain(|(_, seen)| {
        *seen != Ok((1, "10".to_string())) && *seen != Ok((2, "20".to_string()))
    });
    assert!(
        wrong.is_empty(),
        "the row is either version 1 with amount 10 or version 2 with amount 20, but a read gave:\n{}",
        describe(wrong)
    );
}

/// Finding: ledger_projection_skips_computed_columns, number ledger moved by a
/// formula. Already fixed, so this should pass.
#[tokio::test]
async fn a_formula_follows_stock_moved_by_another_table() {
    let bench = Bench::new().await;
    bench
        .define(
            "goods",
            vec![
                column("price", "int"),
                ColumnDefinition {
                    quantity_ledger: true,
                    ..column("stock", "int")
                },
                column("worth", "int"),
            ],
        )
        .await;
    bench
        .formula(
            "goods",
            "worth",
            r#"(decimal-mul (steel_get_column "price") (steel_get_column "stock"))"#,
        )
        .await;
    bench
        .define(
            "receipts",
            vec![
                column("goods", "link(goods)"),
                column("quantity", "int"),
                column("booked", "int"),
            ],
        )
        .await;
    bench
        .formula(
            "receipts",
            "booked",
            r#"(quantity-add "goods" "stock" (steel_get_column "quantity"))"#,
        )
        .await;
    let goods = bench.insert("goods", vec![("price", int(3))]).await;
    let receipt = bench
        .insert(
            "receipts",
            vec![
                ("goods", link(goods)),
                ("quantity", int(5)),
                ("booked", int(5)),
            ],
        )
        .await;
    let seen = async || {
        let row = bench.read("goods", goods).await.data;
        (row["stock"].clone(), row["worth"].clone())
    };
    let expected = |stock: &str, worth: &str| (stock.to_string(), worth.to_string());

    assert_eq!(
        seen().await,
        expected("5", "15"),
        "stock and price times stock after receiving 5 pieces at 3"
    );
    bench
        .update(
            "receipts",
            receipt,
            vec![("quantity", int(2)), ("booked", int(2))],
        )
        .await;
    assert_eq!(
        seen().await,
        expected("2", "6"),
        "stock and price times stock after correcting the receipt to 2 pieces"
    );
    bench.delete("receipts", receipt).await;
    assert_eq!(
        seen().await,
        expected("0", "0"),
        "stock and price times stock after deleting the receipt"
    );
}

/// Finding: ledger_projection_skips_computed_columns, yes/no ledger.
/// Already fixed, so this should pass.
#[tokio::test]
async fn a_formula_follows_a_yes_no_ledger_moved_by_another_table() {
    let bench = Bench::new().await;
    bench
        .define(
            "goods",
            vec![
                column("name", "text"),
                ColumnDefinition {
                    boolean_ledger: BooleanLedgerOperator::Any.into(),
                    ..column("damaged", "boolean")
                },
                column("label", "text"),
            ],
        )
        .await;
    bench
        .formula(
            "goods",
            "label",
            r#"(if (steel_get_column "damaged") "yes" "no")"#,
        )
        .await;
    bench
        .define(
            "checks",
            vec![
                column("goods", "link(goods)"),
                posting("damage", "boolean", "damaged", ""),
            ],
        )
        .await;
    let goods = bench.insert("goods", vec![("name", text("Chair"))]).await;
    let seen = async || {
        let row = bench.read("goods", goods).await.data;
        (row["damaged"].clone(), row["label"].clone())
    };
    let expected = |damaged: &str, label: &str| (damaged.to_string(), label.to_string());

    let first = bench
        .insert(
            "checks",
            vec![("goods", link(goods)), ("damage", boolean(true))],
        )
        .await;
    assert_eq!(
        seen().await,
        expected("true", "yes"),
        "the flag and its label after a check found damage"
    );
    bench
        .update("checks", first, vec![("damage", boolean(false))])
        .await;
    assert_eq!(
        seen().await,
        expected("false", "no"),
        "the flag and its label after the check was corrected"
    );
    let second = bench
        .insert(
            "checks",
            vec![("goods", link(goods)), ("damage", boolean(true))],
        )
        .await;
    assert_eq!(
        seen().await,
        expected("true", "yes"),
        "the flag and its label after a second check found damage"
    );
    bench.delete("checks", second).await;
    assert_eq!(
        seen().await,
        expected("false", "no"),
        "the flag and its label after the second check was deleted"
    );
}

/// Finding: ledger_projection_skips_computed_columns, state ledger.
/// Already fixed, so this should pass.
#[tokio::test]
async fn a_formula_follows_a_state_ledger_moved_by_another_table() {
    let bench = Bench::new().await;
    bench
        .define(
            "goods",
            vec![
                column("name", "text"),
                column("state", "enum_ledger(expected, received, shipped)"),
                column("label", "text"),
            ],
        )
        .await;
    bench
        .formula("goods", "label", r#"(steel_get_column "state")"#)
        .await;
    bench
        .define(
            "moves",
            vec![
                column("goods", "link(goods)"),
                ColumnDefinition {
                    required: true,
                    ..column("moved_on", "date")
                },
                posting("stage", "text", "state", "moved_on"),
            ],
        )
        .await;
    let goods = bench.insert("goods", vec![("name", text("Chair"))]).await;
    let seen = async || {
        let row = bench.read("goods", goods).await.data;
        (row["state"].clone(), row["label"].clone())
    };
    let expected = |state: &str| (state.to_string(), state.to_string());

    bench
        .insert(
            "moves",
            vec![
                ("goods", link(goods)),
                ("moved_on", day("2026-11-05")),
                ("stage", text("received")),
            ],
        )
        .await;
    assert_eq!(
        seen().await,
        expected("received"),
        "the state and its label after the goods arrived"
    );
    let shipped = bench
        .insert(
            "moves",
            vec![
                ("goods", link(goods)),
                ("moved_on", day("2026-11-06")),
                ("stage", text("shipped")),
            ],
        )
        .await;
    assert_eq!(
        seen().await,
        expected("shipped"),
        "the state and its label after the goods left"
    );
    bench.delete("moves", shipped).await;
    assert_eq!(
        seen().await,
        expected("received"),
        "the state and its label after the last move was deleted"
    );
}

/// Finding: model_snapshot_freezes_live_ledger_target. Already fixed, so this
/// should pass.
#[tokio::test]
async fn receipts_that_copy_the_product_text_can_still_move_its_stock() {
    let bench = Bench::new().await;
    bench
        .define(
            "products",
            vec![
                column("description", "text"),
                ColumnDefinition {
                    quantity_ledger: true,
                    ..column("stock", "int")
                },
            ],
        )
        .await;
    bench
        .define(
            "receipts",
            vec![
                copied_link("product", "products"),
                copied_value("copied_text", "product", "description", false),
                column("quantity", "int"),
                column("booked", "int"),
            ],
        )
        .await;
    bench
        .formula(
            "receipts",
            "booked",
            r#"(quantity-add "product" "stock" (steel_get_column "quantity"))"#,
        )
        .await;
    let product = bench
        .insert("products", vec![("description", text("Old paint"))])
        .await;
    let receive = async |quantity: i64, step: &str| {
        bench
            .try_insert(
                "receipts",
                vec![
                    ("product", link(product)),
                    ("quantity", int(quantity)),
                    ("booked", int(quantity)),
                ],
            )
            .await
            .unwrap_or_else(|error| panic!("{step} must be saved: {error}"))
    };
    let stock = async || bench.cell("products", product, "stock").await;

    let first = receive(5, "a receipt of 5 pieces").await;
    assert_eq!(stock().await, "5", "stock after the first receipt");
    let second = receive(3, "a second receipt of the same product").await;
    assert_eq!(stock().await, "8", "stock after the second receipt");

    bench
        .update(
            "products",
            product,
            vec![("description", text("New paint"))],
        )
        .await;
    let third = receive(2, "a receipt after the description changed").await;
    assert_eq!(stock().await, "10", "stock after the third receipt");
    assert_eq!(
        [
            bench.cell("receipts", first, "copied_text").await,
            bench.cell("receipts", second, "copied_text").await,
            bench.cell("receipts", third, "copied_text").await,
        ],
        ["Old paint", "Old paint", "New paint"],
        "every receipt keeps the description it was saved with"
    );

    bench
        .try_update(
            "receipts",
            first,
            vec![("quantity", int(4)), ("booked", int(4))],
        )
        .await
        .unwrap_or_else(|error| panic!("an old receipt must stay correctable: {error}"));
    assert_eq!(stock().await, "9", "stock after correcting 5 pieces to 4");
    bench
        .try_delete("receipts", second)
        .await
        .unwrap_or_else(|error| panic!("an old receipt must stay deletable: {error}"));
    assert_eq!(stock().await, "6", "stock after deleting the receipt of 3");
    assert_eq!(
        bench.cell("receipts", first, "copied_text").await,
        "Old paint",
        "correcting the quantity must not replace the copied description"
    );
}

/// Finding: candidate_late_entry_requires_current_link. The rule is written
/// down in the contract, so this should pass.
#[tokio::test]
async fn a_new_link_takes_the_current_version_and_an_old_address_is_entered_by_hand() {
    let bench = Bench::new().await;
    bench
        .define(
            "suppliers",
            vec![column("name", "text"), column("address", "text")],
        )
        .await;
    bench
        .define(
            "purchases",
            vec![
                copied_link("supplier", "suppliers"),
                copied_value("supplier_address", "supplier", "address", true),
                column("note", "text"),
            ],
        )
        .await;
    let supplier = bench
        .insert(
            "suppliers",
            vec![
                ("name", text("Supplier")),
                ("address", text("Old Street 1")),
            ],
        )
        .await;
    let early = bench
        .insert("purchases", vec![("supplier", link(supplier))])
        .await;
    bench
        .update(
            "suppliers",
            supplier,
            vec![("address", text("New Street 2"))],
        )
        .await;
    assert_eq!(
        bench.read("suppliers", supplier).await.row_version,
        2,
        "setup: changing the address must keep the version the first purchase copied"
    );

    let refused = bench
        .try_insert("purchases", vec![("supplier", link_at(supplier, 1))])
        .await;
    assert_eq!(
        refused.as_ref().map_err(Status::code),
        Err(Code::FailedPrecondition),
        "a new purchase may only accept the supplier's current version, got {refused:?}"
    );

    let late = bench
        .try_insert(
            "purchases",
            vec![
                ("supplier", link_at(supplier, 2)),
                (
                    "supplier_address",
                    manual_cell(value(Kind::Text("Old Street 1".to_string()))),
                ),
            ],
        )
        .await
        .unwrap_or_else(|error| {
            panic!("a late purchase must accept the old address typed by hand: {error}")
        });
    let row = bench.read("purchases", late).await;
    assert_eq!(
        row.data["supplier_address"], "Old Street 1",
        "the address typed by hand must win over the copied one"
    );
    assert_eq!(
        row.resolved_links["supplier"]
            .saved
            .as_ref()
            .map(|saved| saved.version),
        Some(2),
        "the link itself holds the current version"
    );
    let refused = bench
        .try_update("purchases", late, vec![("supplier", link_at(supplier, 1))])
        .await;
    assert_eq!(
        refused.as_ref().map_err(Status::code),
        Err(Code::FailedPrecondition),
        "an edit may only accept the supplier's current version, got {refused:?}"
    );

    bench
        .update("purchases", early, vec![("note", text("Checked"))])
        .await;
    assert_eq!(
        bench.cell("purchases", early, "supplier_address").await,
        "Old Street 1",
        "a purchase entered in time keeps the address it copied"
    );
}

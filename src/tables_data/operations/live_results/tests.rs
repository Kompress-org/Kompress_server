//! Every test changes one row and reads the results stored elsewhere, without
//! saving the rows that hold them.

use common::proto::kompress::common::cell_write::Operation;
use common::proto::kompress::common::{CellValue, CellWrite, LinkValue, Money, cell_value::Kind};
use common::proto::kompress::table_definition::{
    ColumnDefinition, LedgerPostingDefinition, LedgerPostingDirection, LinkMode,
    LinkedValueDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::kompress::table_script::{PostTableScriptRequest, ScriptEnforcement};
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, GetTableDataRequest, LookupRestoreRequest, PutTableDataRequest,
    TableDataImportRow,
};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::capabilities::{ModuleRowOptions, RowOptions};
use crate::catalog::shared::table_source;
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::table_definition::post_table_definition;
use crate::table_script::post_table_script;
use crate::tables_data::operations::lookup_restore::{preview_lookup_restore, restore_lookups};
use crate::tables_data::operations::post_table_data::{IncomingRow, TransactionalInsert};
use crate::tables_data::operations::row_batch::RowBatch;
use crate::tables_data::row_locks::{self, RowLockLevel, RowLockSpec};
use crate::tables_data::{delete_table_data, get_table_data, import};

const PROFILE: &str = "live_results";

fn cell(kind: Kind) -> CellWrite {
    CellWrite { operation: Some(Operation::Value(CellValue { kind: Some(kind) })) }
}

fn link(id: i64) -> CellWrite {
    cell(Kind::Link(LinkValue { id, version: None }))
}

fn int(value: i64) -> CellWrite {
    cell(Kind::Integer(value))
}

fn text(value: &str) -> CellWrite {
    cell(Kind::Text(value.into()))
}

fn eur(amount: &str) -> CellWrite {
    cell(Kind::Money(Money { amount: amount.into(), currency: "EUR".into() }))
}

fn import_row<const N: usize>(data: [(&str, CellWrite); N]) -> TableDataImportRow {
    TableDataImportRow {
        data: data.into_iter().map(|(name, value)| (name.to_owned(), value)).collect(),
        ..Default::default()
    }
}

fn column(name: &str, field_type: &str) -> ColumnDefinition {
    ColumnDefinition { name: name.into(), field_type: field_type.into(), ..Default::default() }
}

/// Rounded to cents by the column, never by the formula.
fn money(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        currency: "EUR".into(),
        rounding: MoneyRounding::HalfUp.into(),
        ..column(name, "money")
    }
}

fn copied(name: &str, target: &str) -> ColumnDefinition {
    ColumnDefinition { link_mode: LinkMode::Copied.into(), ..column(name, target) }
}

fn linked_value(name: &str, link: &str, source: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        linked_value: Some(LinkedValueDefinition {
            link_column: link.into(),
            source_column: source.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

struct Fixture {
    pool: DatabaseContext,
    indexer: mpsc::Sender<IndexCommand>,
}

impl Fixture {
    async fn new(pool: sqlx::PgPool) -> Self {
        crate::db::migrate(&pool).await.unwrap();
        let (indexer, mut commands) = mpsc::channel(100);
        tokio::spawn(async move { while commands.recv().await.is_some() {} });
        Self { pool: DatabaseContext::uncached(pool), indexer }
    }

    async fn define(&self, table: &str, columns: Vec<ColumnDefinition>) {
        post_table_definition(
            &self.pool,
            PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                columns,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    async fn ids(&self, table: &str) -> (i64, i64) {
        sqlx::query_as(
            "SELECT profile.id, definition.id FROM active_table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = $2",
        )
        .bind(PROFILE)
        .bind(table)
        .fetch_one(self.pool.pool())
        .await
        .unwrap()
    }

    async fn formula(&self, table: &str, target: &str, script: &str) {
        self.formula_with(table, target, script, ScriptEnforcement::Strict).await;
    }

    async fn formula_with(
        &self,
        table: &str,
        target: &str,
        script: &str,
        enforcement: ScriptEnforcement,
    ) {
        post_table_script(
            &self.pool,
            PostTableScriptRequest {
                table_definition_id: self.ids(table).await.1,
                target_column: target.into(),
                script: script.into(),
                enforcement: enforcement.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    async fn batch(&self) -> RowBatch<'_> {
        let options = RowOptions::new(ModuleRowOptions::default(), Vec::new());
        RowBatch::begin(&self.pool, &self.indexer, options).await.unwrap()
    }

    /// Leaves the calculated columns to the server.
    async fn insert(&self, table: &str, data: Vec<(&str, CellWrite)>) -> i64 {
        self.insert_in(PROFILE, table, data).await
    }

    async fn insert_in(&self, profile: &str, table: &str, data: Vec<(&str, CellWrite)>) -> i64 {
        let mut batch = self.batch().await;
        let id = batch
            .insert(TransactionalInsert {
                profile_name: profile.into(),
                table_name: table.into(),
                row: IncomingRow::Public(
                    data.into_iter().map(|(name, value)| (name.to_owned(), value)).collect(),
                ),
                actor: Uuid::nil(),
                user_timezone: "UTC".into(),
                phone_country: None,
            })
            .await
            .unwrap();
        batch.commit().await.unwrap();
        id
    }

    async fn import(&self, batches: Vec<(&str, Vec<TableDataImportRow>)>) -> Result<i64, Status> {
        let pool = self.pool.pool();
        let actor = Uuid::nil();
        let id = import::begin(pool, actor, PROFILE).await?;
        let mut tables = Vec::new();
        for (table, rows) in batches {
            let revision = sqlx::query_scalar("SELECT import_revision FROM table_definitions WHERE id = $1")
                .bind(self.ids(table).await.1)
                .fetch_one(pool)
                .await
                .unwrap();
            import::stage(pool, id, actor, table, revision, rows).await?;
            tables.push(table.to_owned());
        }
        let result = import::commit(pool, id, actor, &tables, &Default::default(), &self.indexer, "UTC", None).await?;
        Ok(result.inserted_rows)
    }

    async fn try_update(
        &self,
        table: &str,
        id: i64,
        data: Vec<(&str, CellWrite)>,
    ) -> Result<(), Status> {
        let expected_revision = self.revision(table, id).await;
        let mut batch = self.batch().await;
        batch
            .update(
                PutTableDataRequest {
                    profile_name: PROFILE.into(),
                    table_name: table.into(),
                    id,
                    data: data.into_iter().map(|(name, value)| (name.to_owned(), value)).collect(),
                    expected_revision,
                },
                Uuid::nil(),
                "UTC",
                None,
                false,
                &[],
            )
            .await?;
        batch.commit().await
    }

    async fn update(&self, table: &str, id: i64, data: Vec<(&str, CellWrite)>) {
        self.try_update(table, id, data).await.unwrap();
    }

    async fn delete(&self, table: &str, id: i64) {
        delete_table_data(
            &self.pool,
            DeleteTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                record_id: id,
                expected_revision: self.revision(table, id).await,
            },
            &self.indexer,
            None,
        )
        .await
        .unwrap();
    }

    async fn revision(&self, table: &str, id: i64) -> i64 {
        let source = table_source::load(self.pool.pool(), self.ids(table).await.1).await.unwrap();
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {} WHERE id = $1",
            source.physical_relation(),
        )))
        .bind(id)
        .fetch_one(self.pool.pool())
        .await
        .unwrap()
    }

    async fn read(&self, table: &str, id: i64, name: &str) -> String {
        get_table_data(
            &self.pool,
            GetTableDataRequest { profile_name: PROFILE.into(), table_name: table.into(), id },
        )
        .await
        .unwrap()
        .data[name]
            .clone()
    }

    async fn lock(&self, table: &str, id: i64, level: RowLockLevel, columns: Vec<String>) {
        let (schema, definition) = self.ids(table).await;
        let source = table_source::load(self.pool.pool(), definition).await.unwrap();
        let spec = RowLockSpec {
            owner_module: "test".into(),
            owner_ref: "lock".into(),
            lock_level: level,
            locked_columns: columns,
            locked_by: None,
            reason: String::new(),
        };
        let mut tx = self.pool.begin().await.unwrap();
        row_locks::acquire_row_lock(&mut tx, &source, schema, definition, id, spec).await.unwrap();
        tx.commit().await.unwrap();
    }

    async fn unlock(&self, table: &str, id: i64) {
        let (schema, definition) = self.ids(table).await;
        let source = table_source::load(self.pool.pool(), definition).await.unwrap();
        let mut tx = self.pool.begin().await.unwrap();
        row_locks::release_row_lock(&mut tx, &source, schema, definition, id, "test", "lock")
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    async fn physical(&self, table: &str, name: &str) -> String {
        sqlx::query_scalar(
            "SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2",
        )
        .bind(self.ids(table).await.1)
        .bind(name)
        .fetch_one(self.pool.pool())
        .await
        .unwrap()
    }

    async fn priced_lines(&self) {
        self.define("invoice", vec![column("number", "text"), money("total")]).await;
        self.define("line", vec![column("invoice", "link(invoice)"), money("amount")]).await;
        self.formula("invoice", "total", r#"(steel_related_aggregate "sum" "line" "amount" "line")"#).await;
    }

    /// Invoice, its VAT rows and their lines, each summing the level below.
    async fn invoices(&self) {
        self.define("product", vec![money("price"), column("name", "text")]).await;
        self.define(
            "invoice",
            vec![column("number", "text"), money("base"), money("vat"), money("total")],
        )
        .await;
        self.define(
            "vat_row",
            vec![
                column("invoice", "link(invoice)"),
                column("rate", "int"),
                money("base"),
                money("vat"),
            ],
        )
        .await;
        self.define(
            "line",
            vec![
                column("vat_row", "link(vat_row)"),
                column("product", "link(product)"),
                column("quantity", "int"),
                money("amount"),
            ],
        )
        .await;
        for (table, target, script) in [
            (
                "line",
                "amount",
                r#"(money-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#,
            ),
            ("vat_row", "base", r#"(steel_related_aggregate "sum" "line" "amount" "line")"#),
            (
                "vat_row",
                "vat",
                r#"(money-mul (steel_get_column "base") (decimal-div (steel_get_column "rate") 100))"#,
            ),
            ("invoice", "base", r#"(steel_related_aggregate "sum" "vat_row" "base" "vat_row")"#),
            ("invoice", "vat", r#"(steel_related_aggregate "sum" "vat_row" "vat" "vat_row")"#),
            (
                "invoice",
                "total",
                r#"(money-add (steel_get_column "base") (steel_get_column "vat"))"#,
            ),
        ] {
            self.formula(table, target, script).await;
        }
    }

    async fn invoice(&self, number: &str) -> i64 {
        self.insert("invoice", vec![("number", text(number))]).await
    }

    async fn vat_row(&self, invoice: i64, rate: i64) -> i64 {
        self.insert("vat_row", vec![("invoice", link(invoice)), ("rate", int(rate))]).await
    }

    async fn line(&self, vat_row: i64, product: i64, quantity: i64) -> i64 {
        self.insert(
            "line",
            vec![
                ("vat_row", link(vat_row)),
                ("product", link(product)),
                ("quantity", int(quantity)),
            ],
        )
        .await
    }

    async fn totals(&self, invoice: i64) -> [String; 3] {
        [
            self.read("invoice", invoice, "base").await,
            self.read("invoice", invoice, "vat").await,
            self.read("invoice", invoice, "total").await,
        ]
    }
}

#[sqlx::test(migrations = false)]
async fn import_recalculates_an_invoice_once_for_all_its_lines(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.priced_lines().await;
    let lines = ["2.50", "7", "1.25"]
        .map(|price| import_row([("invoice", link(1)), ("amount", eur(price))]));
    let inserted = f.import(vec![
        ("invoice", vec![import_row([("number", text("A"))])]),
        ("line", lines.into()),
    ]).await.unwrap();

    assert_eq!(inserted, 4);
    assert_eq!(f.read("invoice", 1, "total").await, "10.75");
    assert_eq!(f.revision("invoice", 1).await, 2);
}

#[sqlx::test(migrations = false)]
async fn imported_rows_read_and_copy_totals_of_lines_imported_before_them(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.priced_lines().await;
    f.define("summary", vec![column("invoice", "link(invoice)"), money("amount")]).await;
    f.formula("summary", "amount", r#"(money-mul (steel_get_column "invoice" "total") 2)"#).await;
    let mut due = linked_value("due", "invoice", "total");
    due.linked_value.as_mut().unwrap().mode = LinkMode::Copied.into();
    f.define("receipt", vec![copied("invoice", "link(invoice)"), due]).await;
    let invoice = f.invoice("A").await;
    f.import(vec![
        ("line", vec![import_row([("invoice", link(invoice)), ("amount", eur("6.25"))])]),
        ("summary", vec![import_row([("invoice", link(invoice))])]),
        ("receipt", vec![import_row([("invoice", link(invoice))])]),
    ]).await.unwrap();

    assert_eq!(f.read("invoice", invoice, "total").await, "6.25");
    assert_eq!(f.read("summary", 1, "amount").await, "12.50");
    assert_eq!(f.read("receipt", 1, "due").await, "6.25");
}

#[sqlx::test(migrations = false)]
async fn import_rolls_back_a_failed_sum_without_blaming_the_last_row(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("basket", vec![row_money("total")]).await;
    f.define("item", vec![column("basket", "link(basket)"), row_money("price")]).await;
    f.formula("basket", "total", r#"(steel_related_aggregate "sum" "item" "price" "item")"#).await;
    let basket = f.insert("basket", vec![("denomination", text("EUR"))]).await;
    let rows = vec![
        import_row([("basket", link(basket)), ("denomination", text("EUR")), ("price", eur("2"))]),
        import_row([("basket", link(basket)), ("denomination", text("JPY")), ("price", yen("1"))]),
    ];
    let error = f.import(vec![("item", rows)]).await.unwrap_err();

    assert!(error.message().contains("item") && error.message().contains("price"), "{error}");
    assert!(error.metadata().get(common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY).is_none());
    assert_eq!(f.read("basket", basket, "total").await, "0.00");
}

#[sqlx::test(migrations = false)]
async fn invoice_totals_follow_their_lines_and_product_prices(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.invoices().await;
    let bolt = f.insert("product", vec![("price", eur("0.77"))]).await;
    let chair = f.insert("product", vec![("price", eur("100"))]).await;
    let first = f.invoice("1").await;
    let second = f.invoice("2").await;
    let standard = f.vat_row(first, 23).await;
    let reduced = f.vat_row(first, 19).await;
    let other = f.vat_row(second, 23).await;
    assert_eq!(f.totals(first).await, ["0.00", "0.00", "0.00"]);

    // 0.77 at 23 % is 0.1771, and the column rounds it.
    let bolts = f.line(standard, bolt, 1).await;
    let chairs = f.line(reduced, chair, 2).await;
    assert_eq!(f.read("vat_row", standard, "vat").await, "0.18");
    assert_eq!(f.totals(first).await, ["200.77", "38.18", "238.95"]);

    f.update("line", bolts, vec![("quantity", int(3))]).await;
    assert_eq!(f.totals(first).await, ["202.31", "38.53", "240.84"]);

    // The price reaches the invoice through the line and its VAT row.
    f.update("product", chair, vec![("price", eur("50"))]).await;
    assert_eq!(f.read("line", chairs, "amount").await, "100.00");
    assert_eq!(f.totals(first).await, ["102.31", "19.53", "121.84"]);

    // A line that moves leaves one invoice and joins the other.
    f.update("line", chairs, vec![("vat_row", link(other))]).await;
    assert_eq!(f.totals(first).await, ["2.31", "0.53", "2.84"]);
    assert_eq!(f.totals(second).await, ["100.00", "23.00", "123.00"]);

    f.update("vat_row", other, vec![("rate", int(5))]).await;
    assert_eq!(f.totals(second).await, ["100.00", "5.00", "105.00"]);

    f.delete("line", chairs).await;
    assert_eq!(f.totals(second).await, ["0.00", "0.00", "0.00"]);
}

#[sqlx::test(migrations = false)]
async fn incomplete_money_sum_clears_the_total_and_expressions_using_it(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("invoice", vec![money("budget"), money("total"), money("remaining")]).await;
    f.define("line", vec![column("invoice", "link(invoice)"), money("amount")]).await;
    let sum = r#"(steel_related_aggregate "sum" "line" "amount" "line")"#;
    f.formula("invoice", "total", sum).await;
    f.formula("invoice", "remaining", &format!(r#"(money-sub (steel_get_column "budget") {sum})"#)).await;

    let invoice = f.insert("invoice", vec![("budget", eur("20"))]).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "0.00");
    assert_eq!(f.read("invoice", invoice, "remaining").await, "20.00");
    f.insert("line", vec![("invoice", link(invoice)), ("amount", eur("7"))]).await;
    let missing = f.insert("line", vec![("invoice", link(invoice))]).await;
    f.insert("line", vec![("invoice", link(invoice)), ("amount", eur("2.50"))]).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "");
    assert_eq!(f.read("invoice", invoice, "remaining").await, "");

    f.update("line", missing, vec![("amount", eur("3"))]).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "12.50");
    assert_eq!(f.read("invoice", invoice, "remaining").await, "7.50");

    let missing = f.insert("line", vec![("invoice", link(invoice))]).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "");
    f.delete("line", missing).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "12.50");
    assert_eq!(f.read("invoice", invoice, "remaining").await, "7.50");
}

#[sqlx::test(migrations = false)]
async fn a_change_nothing_reads_leaves_other_rows_alone(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.invoices().await;
    let chair = f.insert("product", vec![("price", eur("100")), ("name", text("Chair"))]).await;
    let invoice = f.invoice("1").await;
    let vat_row = f.vat_row(invoice, 23).await;
    let line = f.line(vat_row, chair, 1).await;
    let before = [f.revision("line", line).await, f.revision("invoice", invoice).await];

    f.update("product", chair, vec![("name", text("Stool"))]).await;
    assert_eq!([f.revision("line", line).await, f.revision("invoice", invoice).await], before);
}

#[sqlx::test(migrations = false)]
async fn a_sum_over_linked_values_follows_their_source(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("product", vec![column("price", "int")]).await;
    f.define(
        "basket",
        vec![column("name", "text"), column("total", "int"), column("doubled", "int")],
    )
    .await;
    f.define(
        "item",
        vec![
            column("basket", "link(basket)"),
            column("product", "link(product)"),
            linked_value("price", "product", "price"),
        ],
    )
    .await;
    // The item has no script of its own. Its price is only looked up.
    f.formula("basket", "total", r#"(steel_related_aggregate "sum" "item" "price" "item")"#).await;
    f.formula("basket", "doubled", r#"(decimal-mul (steel_get_column "total") 2)"#).await;
    let pen = f.insert("product", vec![("price", int(3))]).await;
    let basket = f.insert("basket", vec![("name", text("School"))]).await;
    let item = f.insert("item", vec![("basket", link(basket)), ("product", link(pen))]).await;
    f.insert("item", vec![("basket", link(basket)), ("product", link(pen))]).await;
    assert_eq!(f.read("basket", basket, "total").await, "6");

    f.update("product", pen, vec![("price", int(4))]).await;
    assert_eq!(f.read("basket", basket, "total").await, "8");
    assert_eq!(f.read("basket", basket, "doubled").await, "16");

    f.delete("item", item).await;
    assert_eq!(f.read("basket", basket, "total").await, "4");
}

#[sqlx::test(migrations = false)]
async fn a_sum_over_a_looked_up_link_drops_the_row_that_moved(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("customer", vec![column("name", "text"), column("bought", "int")]).await;
    f.define("sale", vec![column("customer", "link(customer)")]).await;
    f.define(
        "sale_line",
        vec![
            column("sale", "link(sale)"),
            linked_value("buyer", "sale", "customer"),
            column("amount", "int"),
        ],
    )
    .await;
    f.formula(
        "customer",
        "bought",
        r#"(steel_related_aggregate "sum" "sale_line" "amount" "sale_line")"#,
    )
    .await;
    let anna = f.insert("customer", vec![("name", text("Anna"))]).await;
    let boris = f.insert("customer", vec![("name", text("Boris"))]).await;
    let sale = f.insert("sale", vec![("customer", link(anna))]).await;
    f.insert("sale_line", vec![("sale", link(sale)), ("amount", int(7))]).await;
    assert_eq!(f.read("customer", anna, "bought").await, "7");

    f.update("sale", sale, vec![("customer", link(boris))]).await;
    assert_eq!(f.read("customer", anna, "bought").await, "");
    assert_eq!(f.read("customer", boris, "bought").await, "7");
}

fn row_money(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        row_currency: Some(common::proto::kompress::table_definition::RowCurrencyDefinition {
            column: "denomination".into(),
            fill: common::proto::kompress::common::CurrencyFill::Manual.into(),
            ..Default::default()
        }),
        rounding: MoneyRounding::HalfUp.into(),
        ..column(name, "money")
    }
}

fn yen(amount: &str) -> CellWrite {
    cell(Kind::Money(Money { amount: amount.into(), currency: "JPY".into() }))
}

#[sqlx::test(migrations = false)]
async fn incomplete_money_sum_includes_rows_in_another_currency(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("basket", vec![row_money("total"), row_money("low")]).await;
    f.define("item", vec![column("basket", "link(basket)"), row_money("price")]).await;
    f.formula("basket", "total", r#"(steel_related_aggregate "sum" "item" "price" "item")"#).await;
    f.formula("basket", "low", r#"(steel_related_aggregate "min" "item" "price" "item")"#).await;
    let basket = f.insert("basket", vec![("denomination", text("JPY"))]).await;
    f.insert("item", vec![("basket", link(basket)), ("denomination", text("JPY")), ("price", yen("7"))]).await;
    let missing = f.insert("item", vec![("basket", link(basket)), ("denomination", text("EUR"))]).await;
    assert_eq!(f.read("basket", basket, "total").await, "");
    assert_eq!(f.read("basket", basket, "low").await, "7");
    f.delete("item", missing).await;
    assert_eq!(f.read("basket", basket, "total").await, "7");
}

#[sqlx::test(migrations = false)]
async fn row_currency_aggregates_follow_edits_and_reject_mixed_rows(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("basket", vec![column("name", "text"), row_money("total"), row_money("low"), row_money("high")]).await;
    f.define("item", vec![column("basket", "link(basket)"), row_money("price")]).await;
    for (name, operation) in [("total", "sum"), ("low", "min"), ("high", "max")] {
        f.formula("basket", name, &format!(r#"(steel_related_aggregate "{operation}" "item" "price" "item")"#)).await;
    }
    let basket = f.insert("basket", vec![("name", text("School"))]).await;
    assert_eq!(f.read("basket", basket, "total").await, "");
    f.update("basket", basket, vec![("denomination", text("JPY"))]).await;
    assert_eq!(f.read("basket", basket, "total").await, "0");
    f.update("basket", basket, vec![("denomination", text("EUR"))]).await;
    assert_eq!(f.read("basket", basket, "total").await, "0.00");
    f.update("basket", basket, vec![("denomination", text("JPY"))]).await;
    let first = f.insert("item", vec![("basket", link(basket)), ("denomination", text("JPY")), ("price", yen("7"))]).await;
    let second = f.insert("item", vec![("basket", link(basket)), ("denomination", text("JPY")), ("price", yen("3"))]).await;
    assert_eq!(f.read("basket", basket, "total").await, "10");
    assert_eq!(f.read("basket", basket, "low").await, "3");
    assert_eq!(f.read("basket", basket, "high").await, "7");
    let error = f.try_update("item", second, vec![("denomination", text("EUR")), ("price", eur("4"))]).await.unwrap_err();
    assert!(error.message().contains("item") && error.message().contains("price"), "{error}");
    f.update("item", second, vec![("price", yen("9"))]).await;
    assert_eq!(f.read("basket", basket, "total").await, "16");
    f.delete("item", first).await;
    f.delete("item", second).await;
    assert_eq!(f.read("basket", basket, "total").await, "0");
}

#[sqlx::test(migrations = false)]
async fn row_currency_of_a_copied_price_is_pinned(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("product", vec![row_money("price")]).await;
    f.define("order_line", vec![copied("product", "link(product)"), column("quantity", "int"), row_money("amount")]).await;
    f.formula("order_line", "amount", r#"(money-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#).await;
    let product = f.insert("product", vec![("denomination", text("JPY")), ("price", yen("3"))]).await;
    let line = f.insert("order_line", vec![("product", link(product)), ("denomination", text("JPY")), ("quantity", int(2))]).await;
    f.update("product", product, vec![("denomination", text("EUR")), ("price", eur("9"))]).await;
    f.update("order_line", line, vec![("quantity", int(3))]).await;
    assert_eq!(f.read("order_line", line, "amount").await, "9");

    let inputs = crate::table_script::hydrate_script_dependencies(
        f.pool.pool(),
        common::proto::kompress::table_script::HydrateScriptDependenciesRequest {
            profile_name: PROFILE.into(),
            table_name: "order_line".into(),
            row_id: line,
            row_data: std::collections::HashMap::from([("product".into(), CellValue {
                kind: Some(Kind::Link(LinkValue { id: product, version: None })),
            })]),
        },
    ).await.unwrap();
    let Some(Kind::Money(price)) = inputs.columns[0].value.as_ref().unwrap().kind.as_ref() else {
        panic!("missing pinned price");
    };
    assert_eq!(price.currency, "JPY");
    assert_eq!(price.amount, "3");
}

#[sqlx::test(migrations = false)]
async fn row_currency_and_fixed_amounts_must_agree_at_runtime(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("sale", vec![money("fee"), row_money("amount"), row_money("total")]).await;
    f.formula("sale", "total", r#"(money-add (steel_get_column "amount") (steel_get_column "fee"))"#).await;
    let sale = f.insert("sale", vec![("denomination", text("EUR")), ("amount", eur("7")), ("fee", eur("1"))]).await;
    assert_eq!(f.read("sale", sale, "total").await, "8.00");
    let error = f.try_update("sale", sale, vec![("denomination", text("JPY")), ("amount", yen("7"))]).await.unwrap_err();
    assert!(error.message().contains("Currency mismatch"), "{error}");
}

#[sqlx::test(migrations = false)]
async fn a_copied_value_stays_and_so_do_the_results_from_it(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("product", vec![column("price", "int")]).await;
    f.define(
        "order_line",
        vec![
            copied("product", "link(product)"),
            column("quantity", "int"),
            column("amount", "int"),
        ],
    )
    .await;
    f.formula(
        "order_line",
        "amount",
        r#"(decimal-mul (steel_get_column "product" "price") (steel_get_column "quantity"))"#,
    )
    .await;
    let pen = f.insert("product", vec![("price", int(3))]).await;
    let line = f.insert("order_line", vec![("product", link(pen)), ("quantity", int(2))]).await;
    let revision = f.revision("order_line", line).await;

    f.update("product", pen, vec![("price", int(9))]).await;
    assert_eq!(f.read("order_line", line, "amount").await, "6");
    assert_eq!(f.revision("order_line", line).await, revision);
}

#[sqlx::test(migrations = false)]
async fn locked_results_stay_until_the_lookups_are_restored(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.invoices().await;
    let chair = f.insert("product", vec![("price", eur("10"))]).await;
    let invoice = f.invoice("1").await;
    let vat_row = f.vat_row(invoice, 23).await;
    let frozen = f.line(vat_row, chair, 1).await;
    let columns = f.line(vat_row, chair, 1).await;
    f.lock("line", frozen, RowLockLevel::Frozen, Vec::new()).await;
    let amount = f.physical("line", "amount").await;
    f.lock("line", columns, RowLockLevel::Columns, vec![amount]).await;

    f.update("product", chair, vec![("price", eur("20"))]).await;
    assert_eq!(f.read("line", frozen, "amount").await, "10.00");
    assert_eq!(f.read("line", columns, "amount").await, "10.00");
    assert_eq!(f.read("vat_row", vat_row, "base").await, "20.00");

    f.unlock("line", frozen).await;
    f.update("product", chair, vec![("price", eur("30"))]).await;
    assert_eq!(f.read("line", frozen, "amount").await, "10.00");

    let mut request = LookupRestoreRequest {
        profile_name: PROFILE.into(),
        table_name: "line".into(),
        ids: vec![frozen],
        preview_token: String::new(),
    };
    let preview =
        preview_lookup_restore(&f.pool, request.clone(), Uuid::nil(), None).await.unwrap();
    request.preview_token = preview.preview_token;
    restore_lookups(&f.pool, request, Uuid::nil(), None, &f.indexer).await.unwrap();
    assert_eq!(f.read("line", frozen, "amount").await, "30.00");
    assert_eq!(f.totals(invoice).await, ["40.00", "9.20", "49.20"]);
}

#[sqlx::test(migrations = false)]
async fn a_manual_value_stays_and_an_automatic_one_follows(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("product", vec![column("price", "int")]).await;
    f.define(
        "offer",
        vec![column("product", "link(product)"), column("price", "int"), column("note", "text")],
    )
    .await;
    f.formula_with(
        "offer",
        "price",
        r#"(steel_get_column "product" "price")"#,
        ScriptEnforcement::Overridable,
    )
    .await;
    let pen = f.insert("product", vec![("price", int(3))]).await;
    let automatic = f.insert("offer", vec![("product", link(pen))]).await;
    let own = CellWrite {
        operation: Some(Operation::Manual(CellValue { kind: Some(Kind::Integer(1)) })),
    };
    let manual = f.insert("offer", vec![("product", link(pen)), ("price", own)]).await;

    // A missed refresh leaves a different stored price. An unrelated edit keeps it.
    let price = f.physical("offer", "price").await;
    f.lock("offer", automatic, RowLockLevel::Columns, vec![price]).await;
    f.update("product", pen, vec![("price", int(4))]).await;
    f.unlock("offer", automatic).await;
    f.update("offer", automatic, vec![("note", text("draft"))]).await;
    assert_eq!(f.read("offer", automatic, "price").await, "3");

    f.update("product", pen, vec![("price", int(5))]).await;
    assert_eq!(f.read("offer", automatic, "price").await, "5");
    assert_eq!(f.read("offer", manual, "price").await, "1");
}

#[sqlx::test(migrations = false)]
async fn stock_moved_by_a_posting_reaches_the_results_that_read_it(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define(
        "product",
        vec![
            column("price", "int"),
            ColumnDefinition { quantity_ledger: true, ..column("stock", "int") },
            column("worth", "int"),
        ],
    )
    .await;
    f.define(
        "movement",
        vec![
            column("product", "link(product)"),
            ColumnDefinition {
                ledger_postings: vec![LedgerPostingDefinition {
                    link_column: "product".into(),
                    target_column: "stock".into(),
                    direction: LedgerPostingDirection::Add.into(),
                    ..Default::default()
                }],
                ..column("quantity", "int")
            },
        ],
    )
    .await;
    f.define("shelf", vec![column("product", "link(product)"), column("worth", "int")]).await;
    f.formula(
        "product",
        "worth",
        r#"(decimal-mul (steel_get_column "price") (steel_get_column "stock"))"#,
    )
    .await;
    f.formula("shelf", "worth", r#"(steel_get_column "product" "worth")"#).await;
    let pen = f.insert("product", vec![("price", int(3))]).await;
    let shelf = f.insert("shelf", vec![("product", link(pen))]).await;

    let movement =
        f.insert("movement", vec![("product", link(pen)), ("quantity", int(5))]).await;
    assert_eq!(f.read("shelf", shelf, "worth").await, "15");
    f.delete("movement", movement).await;
    assert_eq!(f.read("shelf", shelf, "worth").await, "0");
}

/// Tables may read each other as long as their rows settle.
#[sqlx::test(migrations = false)]
async fn a_line_can_read_the_total_it_belongs_to(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("offer", vec![column("name", "text"), column("total", "int")]).await;
    f.define(
        "part",
        vec![column("offer", "link(offer)"), column("amount", "int"), column("others", "int")],
    )
    .await;
    f.formula("offer", "total", r#"(steel_related_aggregate "sum" "part" "amount" "part")"#).await;
    f.formula(
        "part",
        "others",
        r#"(decimal-sub (steel_get_column "offer" "total") (steel_get_column "amount"))"#,
    )
    .await;
    let offer = f.insert("offer", vec![("name", text("Roof"))]).await;
    let first = f.insert("part", vec![("offer", link(offer)), ("amount", int(3))]).await;
    let second = f.insert("part", vec![("offer", link(offer)), ("amount", int(4))]).await;
    assert_eq!(f.read("part", first, "others").await, "4");
    assert_eq!(f.read("part", second, "others").await, "3");
}

#[sqlx::test(migrations = false)]
async fn formulas_that_never_settle_are_refused(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("wheel", vec![column("name", "text"), money("turns")]).await;
    f.define(
        "spoke",
        vec![column("wheel", "link(wheel)"), money("start"), money("turns")],
    )
    .await;
    f.formula("wheel", "turns", r#"(steel_related_aggregate "sum" "spoke" "turns" "spoke")"#).await;
    f.formula(
        "spoke",
        "turns",
        r#"(money-add (steel_get_column "wheel" "turns") (steel_get_column "start"))"#,
    )
    .await;
    let wheel = f.insert("wheel", vec![("name", text("Front"))]).await;
    let spoke = f.insert("spoke", vec![("wheel", link(wheel)), ("start", eur("0"))]).await;

    // Every round would add the start once more.
    let error = f.try_update("spoke", spoke, vec![("start", eur("1"))]).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(f.read("spoke", spoke, "start").await, "0.00");
}

#[sqlx::test(migrations = false)]
async fn formula_boundary_keeps_old_lines_out_of_calculations(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("product", vec![money("price")]).await;
    f.define("invoice", vec![column("number", "text"), money("total")]).await;
    f.define("line", vec![
        column("invoice", "link(invoice)"), column("product", "link(product)"),
        column("note", "text"), money("amount"),
    ]).await;
    f.formula("invoice", "total", r#"(steel_related_aggregate "sum" "line" "amount" "line")"#).await;
    let invoice = f.insert("invoice", vec![("number", text("A"))]).await;
    let product = f.insert("product", vec![("price", eur("7"))]).await;
    let inputs = || vec![("invoice", link(invoice)), ("product", link(product))];
    let old = f.insert("line", inputs()).await;
    let deleted = f.insert("line", inputs()).await;
    f.delete("line", deleted).await;
    f.formula("line", "amount", r#"(steel_get_column "product" "price")"#).await;

    f.update("line", old, vec![("note", text("done"))]).await;
    assert_eq!(f.read("line", old, "amount").await, "");
    let err = f.try_update("line", old, vec![("amount", eur("7"))]).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("records created after"), "{err}");
    f.update("line", old, vec![("amount", cell(Kind::Empty(Default::default()))), ("note", text("sent"))]).await;
    for row_id in [old, deleted] {
        let hydrated = crate::table_script::hydrate_script_dependencies(
            f.pool.pool(),
            common::proto::kompress::table_script::HydrateScriptDependenciesRequest {
                profile_name: PROFILE.into(), table_name: "line".into(), row_id,
                row_data: std::collections::HashMap::from([("product".into(), CellValue {
                    kind: Some(Kind::Link(LinkValue { id: product, version: None })),
                })]),
            },
        ).await.unwrap();
        assert!(hydrated.columns.is_empty());
    }

    let new = f.insert("line", inputs()).await;
    assert_eq!(f.read("line", new, "amount").await, "7.00");
    assert_eq!(f.read("invoice", invoice, "total").await, "7.00");
    f.update("product", product, vec![("price", eur("8"))]).await;
    assert_eq!(f.read("line", old, "amount").await, "");
    assert_eq!(f.read("line", new, "amount").await, "8.00");
    assert_eq!(f.read("invoice", invoice, "total").await, "8.00");
    let replacement = f.insert("product", vec![("price", eur("9"))]).await;
    f.update("line", old, vec![("product", link(replacement))]).await;
    assert_eq!(f.read("line", old, "amount").await, "");
    let missing = f.insert("line", vec![("invoice", link(invoice))]).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "");
    f.delete("line", missing).await;
    f.delete("line", new).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "0.00");
}

#[sqlx::test(migrations = false)]
async fn formula_boundary_survives_edits_and_starts_fresh_in_a_copy(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("item", vec![column("quantity", "int"), column("note", "text"), column("total", "int")]).await;
    let old = f.insert("item", vec![("note", text("old"))]).await;
    f.formula("item", "total", r#"(steel_get_column "quantity")"#).await;
    let new = f.insert("item", vec![("note", text("new"))]).await;
    f.formula_with("item", "total", r#"(decimal-mul (steel_get_column "quantity") 2)"#, ScriptEnforcement::Overridable).await;
    let manual = CellWrite::manual(CellValue { kind: Some(Kind::Integer(1)) });
    let err = f.try_update("item", old, vec![("total", manual)]).await.unwrap_err();
    assert!(err.message().contains("records created after"), "{err}");
    f.update("item", new, vec![("quantity", int(3))]).await;
    assert_eq!(f.read("item", new, "total").await, "6");

    let physical = f.physical("item", "total").await;
    let mut rule = crate::table_validation::config::empty_field_validation(physical.clone());
    rule.required = true;
    let mut tx = f.pool.begin().await.unwrap();
    crate::table_validation::repo::store_field_validation(
        &mut tx, f.ids("item").await.1, &physical, rule,
        crate::table_validation::repo::RequiredSettingSource::User, None,
    ).await.unwrap();
    tx.commit().await.unwrap();
    f.update("item", old, vec![("note", text("still old"))]).await;
    assert_eq!(f.read("item", old, "total").await, "");
    assert!(f.try_update("item", new, vec![("quantity", cell(Kind::Empty(Default::default())))]).await.is_err());

    crate::table_definition::copy_profile(
        &f.pool,
        common::proto::kompress::table_definition::CopyProfileRequest {
            source_profile_name: PROFILE.into(), target_profile_name: "copied".into(), table_names: vec![],
        },
    ).await.unwrap();
    use common::proto::kompress::table_definition::{
        ExportProfileBlueprintRequest, ImportProfileBlueprintRequest, PlanProfileBlueprintImportRequest,
    };
    let export = crate::table_definition::export_profile_blueprint(&f.pool, ExportProfileBlueprintRequest {
        profile_name: PROFILE.into(), table_names: vec!["item".into()],
    }).await.unwrap();
    let plan = crate::table_definition::plan_profile_blueprint_import(&f.pool, PlanProfileBlueprintImportRequest {
        target_profile_name: "imported".into(), blueprint_json: export.blueprint_json.clone(), ..Default::default()
    }).await.unwrap();
    crate::table_definition::import_profile_blueprint(&f.pool, ImportProfileBlueprintRequest {
        target_profile_name: "imported".into(), blueprint_json: export.blueprint_json,
        expected_plan_sha256: plan.plan_sha256, ..Default::default()
    }, Uuid::nil()).await.unwrap();
    for profile in ["copied", "imported"] {
        let id = f.insert_in(profile, "item", vec![("quantity", int(4))]).await;
        let row = get_table_data(&f.pool, GetTableDataRequest {
            profile_name: profile.into(), table_name: "item".into(), id,
        }).await.unwrap();
        assert_eq!(row.data["total"], "8");
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn formula_boundary_prevents_old_postings_and_ledger_refreshes(pool: sqlx::PgPool) {
    use crate::auth::rbac;

    let f = Fixture::new(pool).await;
    f.define("product", vec![
        column("price", "int"), ColumnDefinition { quantity_ledger: true, ..column("stock", "int") },
        column("worth", "int"),
    ]).await;
    f.define("movement", vec![
        column("product", "link(product)"), column("quantity", "int"), column("processed", "int"),
    ]).await;
    let product = f.insert("product", vec![("price", int(3))]).await;
    let old = f.insert("movement", vec![("product", link(product)), ("quantity", int(2))]).await;
    let saved = crate::tables_data::operations::row_versioning::save_row_version(
        f.pool.pool(), common::proto::kompress::tables_data::SaveRowVersionRequest {
            profile_name: PROFILE.into(), table_name: "movement".into(), id: old,
            expected_revision: f.revision("movement", old).await,
        }, Uuid::nil(),
    ).await.unwrap();
    f.formula("product", "worth", r#"(decimal-mul (steel_get_column "price") (steel_get_column "stock"))"#).await;
    f.formula("movement", "processed", r#"(quantity-add "product" "stock" (steel_get_column "quantity"))"#).await;
    f.update("movement", old, vec![("quantity", int(4))]).await;
    let table = f.ids("movement").await.1;
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, $2)")
        .bind(rbac::table_object(PROFILE, "movement")).bind(rbac::action::UPDATE)
        .execute(f.pool.pool()).await.unwrap();
    let _ = rbac::init_rbac(f.pool.pool()).await;
    rbac::reload(f.pool.pool()).await.unwrap();
    let restore = |preview_token, apply| crate::tables_data::operations::row_restore::run(
        f.pool.pool(), common::proto::kompress::tables_data::RowRestoreRequest {
            profile_name: PROFILE.into(), table_name: "movement".into(), id: old,
            version: saved.saved_version, preview_token, ..Default::default()
        }, table, Uuid::nil(), "accountant", "SK", &f.indexer, apply,
    );
    let preview = restore(String::new(), false).await.unwrap();
    assert_eq!(preview.changes.len(), 1);
    restore(preview.preview_token, true).await.unwrap();
    assert_eq!(f.read("movement", old, "quantity").await, "2");
    assert_eq!(f.read("movement", old, "processed").await, "");
    f.insert("movement", vec![("product", link(product)), ("quantity", int(5))]).await;
    assert_eq!(f.read("product", product, "stock").await, "5");
    assert_eq!(f.read("product", product, "worth").await, "");
}

#[sqlx::test(migrations = false)]
async fn formula_boundary_preserves_stored_amounts_and_their_currency(pool: sqlx::PgPool) {
    use crate::table_script::operations::post::{ScriptDefinition, ScriptWritePolicy, store_table_script};

    let f = Fixture::new(pool).await;
    f.define("basket", vec![row_money("total")]).await;
    f.define("item", vec![column("basket", "link(basket)"), row_money("price"), row_money("amount")]).await;
    f.formula("basket", "total", r#"(steel_related_aggregate "sum" "item" "amount" "item")"#).await;
    let basket = f.insert("basket", vec![("denomination", text("EUR"))]).await;
    let old = f.insert("item", vec![("basket", link(basket)), ("denomination", text("EUR")), ("amount", eur("7"))]).await;
    f.insert("item", vec![("basket", link(basket)), ("denomination", text("JPY"))]).await;

    // A blueprint can supply a missing formula on an existing table.
    let mut tx = f.pool.begin().await.unwrap();
    store_table_script(&mut tx, ScriptDefinition {
        table_definition_id: f.ids("item").await.1,
        target_column: f.physical("item", "amount").await,
        script: format!(r#"(steel_get_column "{}")"#, f.physical("item", "price").await),
        description: None,
        display_equation: None,
        enforcement: common::blueprint::ScriptEnforcement::Strict,
    }, ScriptWritePolicy::RestoreMissing).await.unwrap();
    tx.commit().await.unwrap();

    f.insert("item", vec![("basket", link(basket)), ("denomination", text("EUR")), ("price", eur("3"))]).await;
    assert_eq!(f.read("basket", basket, "total").await, "10.00");
    let err = f.try_update("item", old, vec![("denomination", text("JPY"))]).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    f.update("item", old, vec![("price", eur("11")), ("amount", eur("7"))]).await;
    assert_eq!(f.read("item", old, "amount").await, "7.00");
}

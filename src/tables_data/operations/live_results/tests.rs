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
    DeleteTableDataRequest, GetTableDataRequest, OwnerMoveReview, PutTableDataRequest,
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
use crate::tables_data::operations::{owner_move, row_lifecycle};
use crate::tables_data::operations::post_table_data::{IncomingRow, TransactionalInsert};
use crate::tables_data::operations::row_batch::RowBatch;
use crate::tables_data::row_locks::{self, RowLockLevel, RowLockSpec};
use crate::tables_data::{delete_table_data, get_table_data, import, write_transaction};

const PROFILE: &str = "live_results";

fn assert_review(error: &Status) {
    assert_eq!(error.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
        common::grpc_error::REVIEW_REQUIRED_REASON);
}

fn cell(kind: Kind) -> CellWrite {
    CellWrite { ledger_reference: None, operation: Some(Operation::Value(CellValue { kind: Some(kind) })) }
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
        let mut batch = self.batch().await;
        let id = batch
            .insert(TransactionalInsert {
                profile_name: PROFILE.into(),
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
        let mut tx = write_transaction::begin(&self.pool).await.unwrap();
        row_locks::acquire_row_lock(&mut tx, &source, schema, definition, id, spec).await.unwrap();
        write_transaction::commit(tx, None).await.unwrap();
    }

    async fn unlock(&self, table: &str, id: i64) {
        let (schema, definition) = self.ids(table).await;
        let source = table_source::load(self.pool.pool(), definition).await.unwrap();
        let mut tx = write_transaction::begin(&self.pool).await.unwrap();
        let released = row_locks::release_row_lock_changing(
            &mut tx, &source, schema, definition, id, "test", "lock", Vec::new(), None,
        ).await.unwrap();
        super::unlock(&mut tx, released, None, &mut Default::default()).await.unwrap();
        write_transaction::commit(tx, None).await.unwrap();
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
        self.invoice_tables(false).await;
    }

    async fn invoice_tables(&self, price: bool) {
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
        let mut columns = vec![
            column("vat_row", "link(vat_row)"),
            column("product", "link(product)"),
            column("quantity", "int"),
            money("amount"),
        ];
        if price {
            columns.push(linked_value("price", "product", "price"));
        }
        self.define("line", columns).await;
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
async fn saving_a_formula_rejects_only_the_cycle(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("sheet", vec![column("reader", "int"), column("a", "int"), column("b", "int")]).await;
    f.formula("sheet", "reader", r#"(steel_get_column "a")"#).await;
    f.formula("sheet", "a", r#"(decimal-add (steel_get_column "b") 1)"#).await;
    let table = f.ids("sheet").await.1;
    let error = post_table_script(&f.pool, PostTableScriptRequest {
        table_definition_id: table,
        target_column: "b".into(),
        script: r#"(decimal-add (steel_get_column "a") 1)"#.into(),
        enforcement: ScriptEnforcement::Strict.into(),
        ..Default::default()
    }).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("a, b"), "{error}");
    assert!(!error.message().contains("reader"));
    let row = f.insert("sheet", vec![("b", int(1))]).await;
    assert_eq!(f.read("sheet", row, "reader").await, "2");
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
async fn imported_lines_check_their_own_results_against_the_complete_invoice(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("invoice", vec![column("number", "text"), column("total", "int")]).await;
    f.define("line", vec![column("invoice", "link(invoice)"), column("amount", "int"), column("others", "int")]).await;
    f.formula("invoice", "total", r#"(steel_related_aggregate "sum" "line" "amount" "line")"#).await;
    f.formula("line", "others", r#"(decimal-sub (steel_get_column "invoice" "total") (steel_get_column "amount"))"#).await;
    let invoice = f.invoice("A").await;
    let lines = |others| vec![
        import_row([("invoice", link(invoice)), ("amount", int(3)), ("others", int(others))]),
        import_row([("invoice", link(invoice)), ("amount", int(4))]),
    ];
    let error = f.import(vec![("line", lines(0))]).await.unwrap_err();
    assert_eq!(error.metadata().get(common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY).unwrap(), "0");
    assert_eq!(f.revision("invoice", invoice).await, 1);

    f.import(vec![("line", lines(4))]).await.unwrap();
    assert_eq!(f.read("invoice", invoice, "total").await, "7");
    assert_eq!(f.revision("invoice", invoice).await, 2);
    // The failed transaction may have consumed sequence values.
    let (_, table) = f.ids("line").await;
    let source = table_source::load(f.pool.pool(), table).await.unwrap();
    let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} lines ORDER BY id", source.read_sql(),
    ))).fetch_all(f.pool.pool()).await.unwrap();
    assert_eq!(ids.len(), 2);
    assert_eq!(f.read("line", ids[0], "others").await, "4");
    assert_eq!(f.read("line", ids[1], "others").await, "3");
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
    for incomplete in [false, true] {
        let mut rows = vec![
            import_row([("basket", link(basket)), ("denomination", text("EUR")), ("price", eur("2"))]),
            import_row([("basket", link(basket)), ("denomination", text("JPY")), ("price", yen("1"))]),
        ];
        if incomplete {
            rows.push(import_row([("basket", link(basket)), ("denomination", text("EUR"))]));
        }
        let error = f.import(vec![("item", rows)]).await.unwrap_err();
        assert!(error.message().contains("item") && error.message().contains("price"), "{error}");
        assert!(error.metadata().get(common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY).is_none());
        assert_eq!(f.read("basket", basket, "total").await, "0.00");
    }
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

fn exchange_rate(basis: &str) -> ColumnDefinition {
    ColumnDefinition {
        exchange_rate: Some(common::proto::kompress::table_definition::ExchangeRateDefinition {
            currency_column: "denomination".into(),
            basis_date_column: basis.into(),
        }),
        ..column("exchange_rate", "exchange_rate")
    }
}

fn manual_rate(rate: &str) -> CellWrite {
    CellWrite { ledger_reference: None, operation: Some(Operation::Manual(CellValue { kind: Some(Kind::Decimal(rate.into())) })) }
}

fn yen(amount: &str) -> CellWrite {
    cell(Kind::Money(Money { amount: amount.into(), currency: "JPY".into() }))
}

async fn check_locked_total(
    f: &Fixture,
    mut columns: Vec<ColumnDefinition>,
    field: &str,
    before: CellWrite,
    after: CellWrite,
) {
    let mut price = row_money("price");
    price.row_currency.as_mut().unwrap().column = "price_unit".into();
    columns.push(price);
    f.define("line", columns).await;
    f.formula("line", "total", r#"(steel_get_column "price")"#).await;
    let line = f.insert("line", vec![(field, before), ("price_unit", text("EUR")), ("price", eur("10.50"))]).await;
    let total = f.physical("line", "total").await;
    f.lock("line", line, RowLockLevel::Columns, vec![total]).await;
    let error = f.try_update("line", line, vec![(field, after.clone())]).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-row-currency-amount-stale");
    assert_eq!(f.read("line", line, "total").await, "10.50");

    f.unlock("line", line).await;
    f.update("line", line, vec![(field, after), ("price_unit", text("JPY")), ("price", yen("11"))]).await;
    assert_eq!(f.read("line", line, "total").await, "11");
}

#[sqlx::test(migrations = false)]
async fn changing_currency_cannot_relabel_a_locked_total(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    check_locked_total(&f, vec![row_money("total")], "denomination", text("EUR"), text("JPY")).await;
}

#[sqlx::test(migrations = false)]
async fn changing_invoice_cannot_relabel_a_locked_total(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("invoice", vec![column("currency", "currency")]).await;
    let euros = f.insert("invoice", vec![("currency", text("EUR"))]).await;
    let yen = f.insert("invoice", vec![("currency", text("JPY"))]).await;
    let mut total = row_money("total");
    let currency = total.row_currency.as_mut().unwrap();
    currency.fill = common::proto::kompress::common::CurrencyFill::LockedToSource.into();
    currency.source_link_column = "invoice".into();
    currency.source_column = "currency".into();
    let columns = vec![column("invoice", "link(invoice)"), total];
    check_locked_total(&f, columns, "invoice", link(euros), link(yen)).await;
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
    // The same number in another currency is also a mixed sum.
    let error = f.try_update("item", second, vec![("denomination", text("EUR")), ("price", eur("3"))]).await.unwrap_err();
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
async fn manual_unlock_reviews_price_line_vat_and_invoice_before_saving(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.invoice_tables(true).await;
    f.own("vat_row", "invoice").await;
    f.own("line", "vat_row").await;
    sqlx::query("UPDATE table_definition_columns SET hidden_from_forms = TRUE WHERE id = $1")
        .bind(f.column_id("invoice", "base").await).execute(f.pool.pool()).await.unwrap();
    // The price itself can change without advancing the product version.
    f.define("component", vec![column("product", "link(product)"), money("cost")]).await;
    f.formula("product", "price", r#"(steel_related_aggregate "sum" "component" "cost" "component")"#).await;
    let product = f.insert("product", vec![("name", text("Chair"))]).await;
    let component = f.insert("component", vec![("product", link(product)), ("cost", eur("100"))]).await;
    let invoice = f.invoice("1").await;
    let vat = f.vat_row(invoice, 20).await;
    let line = f.line(vat, product, 2).await;
    let actor = history::editor(&f).await;
    let locked = row_lifecycle::freeze_row(
        &f.pool, PROFILE, "invoice", invoice, f.revision("invoice", invoice).await, Some(actor), "",
    ).await.unwrap();
    let product_history = f.history("product", product).await;
    f.update("component", component, vec![("cost", eur("120"))]).await;
    assert_eq!(f.history("product", product).await, product_history);
    let unlock = |apply, token| row_lifecycle::unlock(
        &f.pool, PROFILE, "invoice", invoice, locked.row_revision, Some(actor), "", None, token, apply,
    );
    let error = unlock(true, "").await.unwrap_err();
    assert_review(&error);
    let history = f.history("invoice", invoice).await;
    let (_, preview) = unlock(false, "").await.unwrap();
    assert_eq!(preview.records.len(), 3);
    for (name, row_id, column, before, after) in [
        ("line", line, "price", "100.00", "120.00"),
        ("line", line, "amount", "200.00", "240.00"),
        ("vat_row", vat, "vat", "40.00", "48.00"),
        ("invoice", invoice, "total", "240.00", "288.00"),
    ] {
        let row = preview.records.iter().find(|r| r.table_name == name && r.id == row_id).unwrap();
        let change = row.changes.iter().find(|c| c.column == column).unwrap();
        for (value, amount) in [(&change.before, before), (&change.after, after)] {
            assert_eq!(value.as_ref().unwrap().kind, Some(Kind::Money(Money {
                amount: amount.into(), currency: "EUR".into(),
            })));
        }
        if name == "invoice" {
            assert!(!row.changes.iter().any(|c| c.column == "base"));
        }
    }
    assert_eq!(f.read("line", line, "amount").await, "200.00");
    assert_eq!(f.totals(invoice).await, ["200.00", "40.00", "240.00"]);
    assert_eq!(f.history("invoice", invoice).await, history);
    f.update("component", component, vec![("cost", eur("130"))]).await;
    assert_eq!(unlock(true, &preview.preview_token).await.unwrap_err().code(), Code::Aborted);
    assert_eq!(f.read("line", line, "amount").await, "200.00");
    f.update("component", component, vec![("cost", eur("120"))]).await;
    let (_, preview) = unlock(false, "").await.unwrap();
    unlock(true, &preview.preview_token).await.unwrap();
    assert_eq!(f.totals(invoice).await, ["240.00", "48.00", "288.00"]);
}

#[sqlx::test(migrations = false)]
async fn locked_results_catch_up_on_unlock(pool: sqlx::PgPool) {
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
    assert_eq!(f.read("line", frozen, "amount").await, "20.00");
    f.update("product", chair, vec![("price", eur("30"))]).await;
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
        ledger_reference: None,
        operation: Some(Operation::Manual(CellValue { kind: Some(Kind::Integer(1)) })),
    };
    let manual = f.insert("offer", vec![("product", link(pen)), ("price", own)]).await;

    // An unrelated edit keeps a held price. Releasing the lock catches it up.
    let price = f.physical("offer", "price").await;
    f.lock("offer", automatic, RowLockLevel::Columns, vec![price]).await;
    f.update("product", pen, vec![("price", int(4))]).await;
    f.update("offer", automatic, vec![("note", text("draft"))]).await;
    assert_eq!(f.read("offer", automatic, "price").await, "3");
    f.unlock("offer", automatic).await;
    assert_eq!(f.read("offer", automatic, "price").await, "4");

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

mod holds;
mod history;
mod chosen;
mod posting;
mod concurrent;
mod documents;
mod scale;
mod journal;
mod random;

fn posted(name: &str, targets: &[(&str, &str)]) -> ColumnDefinition {
    let posting = |&(link, target): &(&str, &str)| LedgerPostingDefinition {
        link_column: link.into(),
        target_column: target.into(),
        ..Default::default()
    };
    ColumnDefinition { ledger_postings: targets.iter().map(posting).collect(), ..money(name) }
}

fn balance(name: &str) -> ColumnDefinition {
    ColumnDefinition { quantity_ledger: true, ..money(name) }
}

#[sqlx::test(migrations = false)]
async fn money_postings_use_each_target_rows_currency(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("basket", vec![ColumnDefinition { quantity_ledger: true, ..row_money("total") }]).await;
    f.define("item", vec![column("basket", "link(basket)"), ColumnDefinition {
        ledger_postings: posted("price", &[("basket", "total")]).ledger_postings,
        ..row_money("price")
    }]).await;
    for (code, expected) in [("EUR", "7.00"), ("CZK", "7.00"), ("JPY", "7")] {
        let basket = f.insert("basket", vec![("denomination", text(code))]).await;
        let price = cell(Kind::Money(Money { currency: code.into(), amount: "7".into() }));
        let item = f.insert("item", vec![("basket", link(basket)), ("denomination", text(code)), ("price", price)]).await;
        assert_eq!(f.read("basket", basket, "total").await, expected);
        let wrong = if code == "JPY" { "EUR" } else { "JPY" };
        let other = cell(Kind::Money(Money { currency: wrong.into(), amount: "7".into() }));
        assert!(f.try_update("item", item, vec![("denomination", text(wrong)), ("price", other)]).await.is_err());
        f.delete("item", item).await;
        assert!(f.try_update("basket", basket, vec![("denomination", text(wrong))]).await.is_err());
    }
}

#[sqlx::test(migrations = false)]
async fn grouped_money_postings_follow_one_source_even_while_empty(pool: sqlx::PgPool) {
    use common::proto::kompress::common::CurrencyFill;
    let f = Fixture::new(pool).await;
    let follows = |name| {
        let mut amount = row_money(name);
        let source = amount.row_currency.as_mut().unwrap();
        source.fill = CurrencyFill::LockedToSource.into();
        source.source_link_column = "basket".into();
        source.source_column = "denomination".into();
        amount
    };
    f.define("basket", vec![ColumnDefinition { quantity_ledger: true, ..row_money("total") }]).await;
    f.define("section", vec![column("basket", "link(basket)"), ColumnDefinition {
        quantity_ledger: true, ..follows("subtotal")
    }]).await;
    let mut price = follows("price");
    price.ledger_postings = posted("price", &[("section", "subtotal"), ("basket", "total")]).ledger_postings;
    price.ledger_postings[0].same_currency_source = true;
    f.define("item", vec![column("basket", "link(basket)"), column("section", "link(section)"), price]).await;
    let first = f.insert("basket", vec![("denomination", text("EUR"))]).await;
    let second = f.insert("basket", vec![("denomination", text("EUR"))]).await;
    let left = f.insert("section", vec![("basket", link(first))]).await;
    let right = f.insert("section", vec![("basket", link(second))]).await;
    let item = f.insert("item", vec![("basket", link(first)), ("section", link(left))]).await;
    assert_eq!(f.read("basket", first, "total").await, "0.00");
    assert!(f.try_update("section", left, vec![("basket", link(second))]).await.is_err());
    assert!(f.try_update("item", item, vec![("section", link(right))]).await.is_err());
    f.update("item", item, vec![("price", eur("8"))]).await;
    assert_eq!(f.read("section", left, "subtotal").await, "8.00");
    f.update("item", item, vec![("section", link(right)), ("basket", link(second))]).await;
    assert_eq!(f.read("basket", first, "total").await, "0.00");
    assert_eq!(f.read("section", left, "subtotal").await, "0.00");
    assert_eq!(f.read("basket", second, "total").await, "8.00");
    assert_eq!(f.read("section", right, "subtotal").await, "8.00");
    f.delete("item", item).await;
    assert_eq!(f.read("basket", second, "total").await, "0.00");
    assert_eq!(f.read("section", right, "subtotal").await, "0.00");
}

#[sqlx::test(migrations = false)]
async fn imported_manual_money_precedes_the_first_movement(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("basket", vec![ColumnDefinition { ledger_override: true, ..balance("total") }]).await;
    f.define("item", vec![column("basket", "link(basket)"), posted("price", &[("basket", "total")])]).await;
    let manual = CellWrite::manual(eur("9.99").plain_value().unwrap().clone());
    assert_eq!(f.import(vec![("basket", vec![import_row([("total", manual)])])]).await.unwrap(), 1);
    let read = || get_table_data(&f.pool, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "basket".into(), id: 1,
    });
    let row = read().await.unwrap();
    let point = &row.ledger_points["total"];
    assert_eq!(point.reference.unwrap().entry_id, None);
    assert_eq!(point.balance.as_ref().unwrap().amount, "0.00");
    assert_eq!(row.data["total"], "9.99");
    f.insert("item", vec![("basket", link(1)), ("price", eur("10"))]).await;
    let moved = read().await.unwrap();
    assert_eq!(moved.data["total"], "9.99");
    assert_eq!(moved.value_overrides[0].ledger_decision.as_ref(), Some(point));
    let reset = CellWrite { ledger_reference: moved.ledger_points["total"].reference, ..CellWrite::automatic() };
    f.update("basket", 1, vec![("total", reset)]).await;
    assert_eq!(read().await.unwrap().data["total"], "10.00");
}

#[sqlx::test(migrations = false)]
async fn manual_money_keeps_the_reviewed_movement_and_history(pool: sqlx::PgPool) {
    use crate::tables_data::operations::get_table_data::get_table_data_version_for_timezone;
    use common::proto::kompress::tables_data::GetTableDataVersionRequest;
    let f = Fixture::new(pool).await;
    f.define("invoice", vec![
        column("label", "text"),
        ColumnDefinition { ledger_override: true, ..balance("net") }, money("twice"),
    ]).await;
    f.define("line", vec![column("invoice", "link(invoice)"), posted("price", &[("invoice", "net")])]).await;
    f.formula("invoice", "twice", r#"(money-add (steel_get_column "net") (steel_get_column "net"))"#).await;
    let id = f.insert("invoice", vec![("label", text("A"))]).await;
    let read = |version| get_table_data_version_for_timezone(&f.pool, GetTableDataVersionRequest {
        profile_name: PROFILE.into(), table_name: "invoice".into(), id, version,
    }, "UTC");
    let line = |amount: &'static str| vec![("invoice", link(id)), ("price", eur(amount))];
    let manual = |reference| CellWrite {
        ledger_reference: reference, ..CellWrite::manual(eur("99.99").plain_value().unwrap().clone())
    };
    let empty = read(0).await.unwrap().ledger_points["net"].reference;
    assert_eq!(empty.unwrap().entry_id, None);
    f.insert("line", line("60")).await;
    assert!(f.try_update("invoice", id, vec![("net", manual(empty))]).await.is_err());
    f.insert("line", line("40")).await;
    let at_two = read(0).await.unwrap().ledger_points["net"].clone();
    assert_eq!(at_two.balance.as_ref().unwrap().amount, "100.00");
    assert!(f.try_update("invoice", id, vec![("net", manual(None))]).await.is_err());
    f.update("invoice", id, vec![("net", manual(at_two.reference))]).await;
    let version = f.save("invoice", id).await;
    let extra = f.insert("line", line("20")).await;
    let changed = read(0).await.unwrap();
    assert_eq!(changed.data["net"], "99.99");
    assert_eq!(changed.data["twice"], "199.98");
    let warning = &changed.value_overrides[0];
    assert_eq!(warning.ledger_decision.as_ref(), Some(&at_two));
    assert_eq!(warning.expected_value, "120.00");
    assert_eq!(warning.keep_difference.as_ref().unwrap().amount, "119.99");
    let historical = read(version).await.unwrap();
    assert_eq!(historical.ledger_points["net"], at_two);
    assert_eq!(historical.data["net"], "99.99");
    f.delete("line", extra).await;
    let back = read(0).await.unwrap();
    assert_ne!(back.ledger_points["net"].reference, at_two.reference);
    assert_eq!(back.ledger_points["net"].balance, at_two.balance);
    assert_eq!(back.value_overrides[0].ledger_decision.as_ref(), Some(&at_two));
    f.insert("line", line("20")).await;
    let latest = read(0).await.unwrap().ledger_points["net"].clone();
    let carry = CellWrite {
        ledger_reference: latest.reference,
        ..CellWrite::manual(CellValue { kind: Some(Kind::Money(warning.keep_difference.clone().unwrap())) })
    };
    f.update("invoice", id, vec![("net", carry)]).await;
    let carried = read(0).await.unwrap();
    assert_eq!(carried.value_overrides[0].ledger_decision.as_ref(), Some(&latest));
    assert_eq!(carried.data["net"], "119.99");
    assert_eq!(carried.data["twice"], "239.98");
    assert_eq!(carried.ledger_points["net"], latest);
    let late = f.insert("line", line("1")).await;
    assert_eq!(read(0).await.unwrap().data["net"], "119.99");
    let stale = CellWrite { ledger_reference: latest.reference, ..CellWrite::automatic() };
    assert!(f.try_update("invoice", id, vec![("net", stale)]).await.is_err());
    f.delete("line", late).await;
    let latest = read(0).await.unwrap().ledger_points["net"].clone();
    let keep = CellWrite {
        ledger_reference: latest.reference, ..CellWrite::manual(eur("119.99").plain_value().unwrap().clone())
    };
    f.update("invoice", id, vec![("net", keep)]).await;
    assert_eq!(read(0).await.unwrap().value_overrides[0].ledger_decision.as_ref(), Some(&latest));
    let automatic = CellWrite { ledger_reference: latest.reference, ..CellWrite::automatic() };
    f.update("invoice", id, vec![("net", automatic)]).await;
    let final_row = read(0).await.unwrap();
    assert_eq!(final_row.ledger_points["net"], latest);
    assert_eq!(final_row.data["twice"], "240.00");
    assert!(final_row.value_overrides.is_empty());
    assert_eq!(read(version).await.unwrap().value_overrides[0].ledger_decision.as_ref(), Some(&at_two));
}

/// The tax is calculated from a posted base and is itself posted onward.
#[sqlx::test(migrations = false)]
async fn a_result_calculated_from_a_posting_is_posted_onward(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("invoice", vec![column("number", "text"), balance("total")]).await;
    f.define(
        "vat",
        vec![
            column("invoice", "link(invoice)"),
            column("rate", "int"),
            balance("base"),
            posted("tax", &[("invoice", "total")]),
        ],
    )
    .await;
    f.define(
        "line",
        vec![
            column("invoice", "link(invoice)"),
            column("vat", "link(vat)"),
            posted("amount", &[("vat", "base"), ("invoice", "total")]),
        ],
    )
    .await;
    f.formula(
        "vat",
        "tax",
        r#"(money-mul (steel_get_column "base") (decimal-div (steel_get_column "rate") 100))"#,
    )
    .await;
    let invoice = f.insert("invoice", vec![("number", text("1"))]).await;
    let vat = |rate| vec![("invoice", link(invoice)), ("rate", int(rate))];
    let low = f.insert("vat", vat(5)).await;
    let high = f.insert("vat", vat(23)).await;
    let line = |vat, amount| {
        vec![("invoice", link(invoice)), ("vat", link(vat)), ("amount", eur(amount))]
    };

    let first = f.insert("line", line(high, "10.00")).await;
    assert_eq!(f.read("vat", high, "tax").await, "2.30");
    assert_eq!(f.read("invoice", invoice, "total").await, "12.30");
    let second = f.insert("line", line(high, "20.00")).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "36.90");
    f.update("line", first, vec![("amount", eur("30.00"))]).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "61.50");
    f.delete("line", second).await;
    let second = f.insert("line", line(low, "20.00")).await;
    assert_eq!(f.read("vat", high, "tax").await, "6.90");
    assert_eq!(f.read("vat", low, "tax").await, "1.00");
    assert_eq!(f.read("invoice", invoice, "total").await, "57.90");
    f.update("vat", high, vec![("rate", int(19))]).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "56.70");
    f.delete("line", first).await;
    f.delete("line", second).await;
    assert_eq!(f.read("invoice", invoice, "total").await, "0.00");
}

async fn try_posted_formula(f: &Fixture, table: &str, script: &str) -> Result<(), Status> {
    post_table_script(
        &f.pool,
        PostTableScriptRequest {
            table_definition_id: f.ids(table).await.1,
            target_column: "total".into(),
            script: script.into(),
            enforcement: ScriptEnforcement::Strict.into(),
            ..Default::default()
        },
    )
    .await
    .map(|_| ())
}

fn refused_group_posting(error: Status, posting: &str) {
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-ledger-lookup-source");
    for name in [posting, "line.group", "line.product"] {
        assert!(error.message().contains(name), "{error}");
    }
}

const GROUP_SUM: &str = r#"(steel_related_aggregate "sum" "line" "amount" "line")"#;

async fn grouped_lines(f: &Fixture, total: ColumnDefinition, group: ColumnDefinition) {
    f.define("wallet", vec![column("name", "text"), balance("balance")]).await;
    f.define("summary", vec![column("wallet", "link(wallet)"), money("unit"), total]).await;
    f.define("product", vec![column("group", "link(summary)")]).await;
    f.define("line", vec![column("product", "link(product)"), group, money("amount")]).await;
}

#[sqlx::test(migrations = false)]
async fn lookup_group_cannot_select_a_posted_sum(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    grouped_lines(
        &f,
        posted("total", &[("wallet", "balance")]),
        linked_value("group", "product", "group"),
    ).await;
    let error = try_posted_formula(&f, "summary", GROUP_SUM).await.unwrap_err();
    refused_group_posting(error, "summary.total");
}

async fn try_posting(f: &Fixture, table: &str, name: &str) -> Result<(), Status> {
    use common::proto::kompress::table_definition::SetColumnLedgerPostingsRequest;
    let revision = sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
        .bind(f.ids(table).await.1)
        .fetch_one(f.pool.pool()).await.unwrap();
    crate::table_definition::set_column_ledger_postings(
        &f.pool,
        SetColumnLedgerPostingsRequest {
            profile_name: PROFILE.into(),
            table_name: table.into(),
            column_id: f.column_id(table, name).await,
            expected_row_version: revision,
            ledger_postings: posted(name, &[("wallet", "balance")]).ledger_postings,
        },
    ).await.map(|_| ())
}

#[sqlx::test(migrations = false)]
async fn lookup_group_cannot_gain_a_posting(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    grouped_lines(&f, money("total"), linked_value("group", "product", "group")).await;
    f.formula("summary", "total", GROUP_SUM).await;
    refused_group_posting(try_posting(&f, "summary", "total").await.unwrap_err(), "summary.total");
}

#[sqlx::test(migrations = false)]
async fn lookup_group_by_formula_cannot_select_a_posted_count(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    grouped_lines(&f, posted("total", &[("wallet", "balance")]), column("group", "link(summary)")).await;
    f.formula("line", "group", r#"(steel_get_column "product" "group")"#).await;
    let script = r#"(money-mul (steel_get_column "unit") (steel_related_count_rows "line" "line"))"#;
    let error = try_posted_formula(&f, "summary", script).await.unwrap_err();
    refused_group_posting(error, "summary.total");
}

#[sqlx::test(migrations = false)]
async fn lookup_group_mode_alone_allows_a_posted_sum(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    grouped_lines(&f, posted("total", &[("wallet", "balance")]), column("group", "link(summary)")).await;
    f.formula("summary", "total", GROUP_SUM).await;
}

#[sqlx::test(migrations = false)]
async fn lookup_group_cannot_select_a_copied_posting_input(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("wallet", vec![column("name", "text"), balance("balance")]).await;
    f.define("summary", vec![money("price")]).await;
    f.define("product", vec![column("group", "link(summary)")]).await;
    f.define("line", vec![
        column("product", "link(product)"),
        ColumnDefinition { link_mode: LinkMode::Copied.into(), ..linked_value("group", "product", "group") },
        column("wallet", "link(wallet)"),
        posted("total", &[("wallet", "balance")]),
    ]).await;
    let error = try_posted_formula(&f, "line", r#"(steel_get_column "group" "price")"#)
        .await.unwrap_err();
    refused_group_posting(error, "line.total");
}

#[sqlx::test(migrations = false)]
async fn lookup_group_cannot_select_a_copied_posting(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define("wallet", vec![column("name", "text"), balance("balance")]).await;
    f.define("summary", vec![money("price")]).await;
    f.define("product", vec![column("group", "link(summary)")]).await;
    let mut price = linked_value("price", "group", "price");
    price.linked_value.as_mut().unwrap().mode = LinkMode::Copied.into();
    f.define("line", vec![
        column("product", "link(product)"),
        ColumnDefinition { link_mode: LinkMode::Copied.into(), ..linked_value("group", "product", "group") },
        column("wallet", "link(wallet)"),
        price,
    ]).await;
    let error = try_posting(&f, "line", "price").await.unwrap_err();
    refused_group_posting(error, "line.price");
}

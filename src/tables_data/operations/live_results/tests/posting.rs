use super::*;
use crate::modules::accounting;
use common::proto::kompress::accounting::{CloseJournalRequest, ReopenJournalRequest};
use common::proto::kompress::table_definition::AccountingDefinition;
use rust_decimal::Decimal;

struct Groups {
    old: i64,
    new: i64,
    product: i64,
}

impl Groups {
    async fn new(f: &Fixture) -> Self {
        f.define("category", vec![column("name", "text"), money("total")])
            .await;
        f.define(
            "product",
            vec![column("category", "link(category)"), money("price")],
        )
        .await;
        let old = f.insert("category", vec![("name", text("A"))]).await;
        let new = f.insert("category", vec![("name", text("B"))]).await;
        let product = f
            .insert(
                "product",
                vec![("category", link(old)), ("price", eur("10"))],
            )
            .await;
        Self { old, new, product }
    }

    async fn define_lines(f: &Fixture) {
        f.define(
            "line",
            vec![
                column("invoice", "link(invoice)"),
                column("product", "link(product)"),
                linked_value("category", "product", "category"),
                money("amount"),
            ],
        )
        .await;
        f.formula(
            "category",
            "total",
            r#"(steel_related_aggregate "sum" "line" "amount" "line")"#,
        )
        .await;
    }

    async fn line(&self, f: &Fixture, invoice: i64) -> i64 {
        f.insert(
            "line",
            vec![
                ("invoice", link(invoice)),
                ("product", link(self.product)),
                ("amount", eur("5")),
            ],
        )
        .await
    }

    async fn totals(&self, f: &Fixture) -> [String; 2] {
        [
            f.read("category", self.old, "total").await,
            f.read("category", self.new, "total").await,
        ]
    }

    async fn move_product(&self, f: &Fixture) {
        assert_eq!(self.totals(f).await, ["5.00", "0.00"]);
        f.update("product", self.product, vec![("category", link(self.new))])
            .await;
        assert_eq!(self.totals(f).await, ["5.00", "0.00"]);
    }
}

async fn quote(f: &Fixture) -> (Groups, i64) {
    f.enable(&["sales"]).await;
    let groups = Groups::new(f).await;
    f.define("customer", vec![column("name", "text")]).await;
    f.define(
        "invoice",
        vec![
            column("state", "text"),
            ColumnDefinition {
                required: true,
                ..column("customer", "link(customer)")
            },
            money("total"),
        ],
    )
    .await;
    let customer = f.insert("customer", vec![("name", text("Anna"))]).await;
    let invoice = f
        .insert(
            "invoice",
            vec![
                ("customer", link(customer)),
                ("state", text("draft")),
                ("total", eur("5")),
            ],
        )
        .await;
    Groups::define_lines(f).await;
    groups.line(f, invoice).await;
    let rules = f
        .set_up(
            "sales_rules",
            vec![
                ("Name", text("Sales")),
                ("Document table", int(f.ids("invoice").await.1)),
                ("Workflow", text("quote")),
                ("State column", int(f.column_id("invoice", "state").await)),
                (
                    "Customer column",
                    int(f.column_id("invoice", "customer").await),
                ),
                ("Total column", int(f.column_id("invoice", "total").await)),
            ],
        )
        .await;
    f.set_up(
        "sales_line_rules",
        vec![
            ("Sales workflow", link(rules)),
            ("Document link", int(f.column_id("line", "invoice").await)),
        ],
    )
    .await;
    (groups, invoice)
}

#[sqlx::test(migrations = false)]
async fn quote_returned_to_draft_moves_both_sums(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let (groups, invoice) = quote(&f).await;
    f.update("invoice", invoice, vec![("state", text("sent"))])
        .await;
    groups.move_product(&f).await;
    f.update("invoice", invoice, vec![("state", text("draft"))])
        .await;
    assert_eq!(groups.totals(&f).await, ["0.00", "5.00"]);
}

pub(super) fn entry() -> Vec<ColumnDefinition> {
    vec![
        column("number", "text"),
        ColumnDefinition {
            required: true,
            ..column("issued", "date")
        },
        ColumnDefinition {
            accounting: Some(AccountingDefinition {
                name_column: "number".into(),
                tax_point_date_column: "issued".into(),
            }),
            ..column("accounting", "accounting")
        },
    ]
}

pub(super) fn date() -> CellWrite {
    cell(Kind::Temporal("2026-01-10".into()))
}

struct Books {
    journal: i64,
    invoice: i64,
    line: i64,
    report: i64,
}

const DEBIT: &str = r#"(money-add (steel_get_column "base")
    (steel_related_aggregate "sum" "line" "amount" "line"))"#;

impl Books {
    async fn credit(f: &Fixture, number: &str) -> (i64, i64) {
        let id = f
            .insert(
                "invoice",
                vec![
                    ("number", text(number)),
                    ("issued", date()),
                    ("account", text("221")),
                    ("credit", eur("15")),
                    ("base", eur("0")),
                ],
            )
            .await;
        Self::posted(f, id).await
    }

    async fn post_debit_from(f: &Fixture, column: &str) {
        sqlx::query("UPDATE table_accounting_definitions SET debit_physical_column = $2 WHERE table_definition_id = $1")
            .bind(f.ids("invoice").await.1)
            .bind(f.physical("invoice", column).await)
            .execute(f.pool.pool()).await.unwrap();
    }

    /// The journal and the line that an invoice was posted to.
    async fn posted(f: &Fixture, id: i64) -> (i64, i64) {
        let (schema, table) = f.ids("invoice").await;
        sqlx::query_as(
            "SELECT journal_book_id, id FROM journal_lines
             WHERE schema_id = $1 AND source_table_definition_id = $2 AND source_record_id = $3 AND NOT deleted",
        )
        .bind(schema)
        .bind(table)
        .bind(id)
        .fetch_one(f.pool.pool())
        .await
        .unwrap()
    }

    async fn new(f: &Fixture) -> Self {
        Self::with(f, Vec::new()).await
    }

    async fn with(f: &Fixture, more: Vec<ColumnDefinition>) -> Self {
        f.january().await;
        f.define(
            "report",
            vec![
                column("book", "link(journal_books)"),
                column("credit_line", "link(journal_lines)"),
                money("invoiced"),
                money("posted"),
                money("combined"),
            ],
        )
        .await;
        let mut columns = entry();
        columns.extend([
            column("report", "link(report)"),
            column("book", "link(journal_books)"),
            money("base"),
            money("total"),
        ]);
        columns.extend(more);
        f.define("invoice", columns).await;
        // Formulas require a fixed currency. Use the EUR total as the debit
        // instead of the generated amount whose currency follows the account.
        Self::post_debit_from(f, "total").await;
        f.define(
            "line",
            vec![column("invoice", "link(invoice)"), money("amount")],
        )
        .await;
        f.formula("invoice", "total", DEBIT).await;
        let (journal, credit) = Self::credit(f, "I1").await;
        let report = f
            .insert(
                "report",
                vec![
                    ("book", link(journal)),
                    ("credit_line", link(credit)),
                ],
            )
            .await;

        let invoice = f
            .insert(
                "invoice",
                vec![
                    ("number", text("I1")),
                    ("issued", date()),
                    ("account", text("311")),
                    ("base", eur("10")),
                    ("report", link(report)),
                    ("book", link(journal)),
                ],
            )
            .await;
        let line = f
            .insert("line", vec![("invoice", link(invoice)), ("amount", eur("5"))])
            .await;
        Self {
            journal,
            invoice,
            line,
            report,
        }
    }

    async fn close(&self, f: &Fixture) {
        accounting::close_journal(
            &f.pool,
            CloseJournalRequest {
                profile_name: PROFILE.into(),
                journal_id: self.journal,
            },
            Uuid::nil(),
        )
        .await
        .unwrap();
    }

    async fn reopen(&self, f: &Fixture) {
        accounting::reopen_journal(
            &f.pool,
            ReopenJournalRequest {
                profile_name: PROFILE.into(),
                journal_id: self.journal,
            },
        )
        .await
        .unwrap();
    }

    async fn check_debit(&self, f: &Fixture, expected: i64) {
        let sum: Decimal = sqlx::query_scalar(
            "SELECT sum(line.amount) FROM journal_lines line
             WHERE line.schema_id = $1 AND line.journal_book_id = $2 AND line.side = 'debit'
               AND NOT line.deleted AND line.reverses_line_id IS NULL
               AND NOT EXISTS (SELECT 1 FROM journal_lines reversal WHERE reversal.schema_id = $1 AND reversal.reverses_line_id = line.id)",
        )
        .bind(f.ids("journal_lines").await.0)
        .bind(self.journal)
        .fetch_one(f.pool.pool())
        .await
        .unwrap();
        assert_eq!(sum, Decimal::from(expected));
        assert_eq!(
            f.read("report", self.report, "posted")
                .await
                .parse::<Decimal>()
                .unwrap(),
            sum
        );
    }
}

const POSTED: &str = r#"(money-new "EUR" (steel_get_column "book" "total_debit"))"#;

#[sqlx::test(migrations = false)]
async fn reopened_journal_report_matches_its_lines(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let b = Books::new(&f).await;
    // The single credit stays put when the debit is replaced on reopening.
    f.formula(
        "report",
        "posted",
        r#"(money-new "EUR" (decimal-sub
        (steel_get_column "credit_line" "amount") (steel_get_column "book" "balance")))"#,
    )
    .await;
    b.close(&f).await;
    b.check_debit(&f, 15).await;
    b.reopen(&f).await;
    b.check_debit(&f, 15).await;
    f.update("line", b.line, vec![("amount", eur("8"))]).await;
    b.check_debit(&f, 18).await;
}

#[sqlx::test(migrations = false)]
async fn report_follows_invoice_and_its_posting(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let b = Books::new(&f).await;
    f.formula(
        "report",
        "invoiced",
        r#"(steel_related_aggregate "sum" "invoice" "total" "invoice")"#,
    )
    .await;
    f.formula("report", "posted", POSTED).await;
    f.formula(
        "report",
        "combined",
        r#"(money-add (steel_get_column "invoiced") (steel_get_column "posted"))"#,
    )
    .await;
    f.update("invoice", b.invoice, vec![("base", eur("12"))])
        .await;
    assert_eq!(f.read("report", b.report, "invoiced").await, "17.00");
    b.check_debit(&f, 17).await;
    assert_eq!(f.read("report", b.report, "combined").await, "34.00");
    f.update("line", b.line, vec![("amount", eur("8"))]).await;
    assert_eq!(f.read("report", b.report, "invoiced").await, "20.00");
    b.check_debit(&f, 20).await;
    assert_eq!(f.read("report", b.report, "combined").await, "40.00");
}

#[sqlx::test(migrations = false)]
async fn independent_report_follows_a_line_and_its_posting(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let b = Books::new(&f).await;
    // Reads the line and the journal, never the invoice between them.
    f.define(
        "summary",
        vec![
            column("line", "link(line)"),
            column("book", "link(journal_books)"),
            money("combined"),
        ],
    )
    .await;
    f.formula(
        "summary",
        "combined",
        r#"(money-add (steel_get_column "line" "amount")
        (money-new "EUR" (steel_get_column "book" "total_debit")))"#,
    )
    .await;
    let summary = f
        .insert(
            "summary",
            vec![("line", link(b.line)), ("book", link(b.journal))],
        )
        .await;
    assert_eq!(f.read("summary", summary, "combined").await, "20.00");
    f.update("line", b.line, vec![("amount", eur("8"))]).await;
    assert_eq!(f.read("summary", summary, "combined").await, "26.00");
}

/// A line moves between two invoices, and a third one adds up both journals.
#[sqlx::test(migrations = false)]
async fn a_conversion_follows_an_amount_that_changes_twice(pool: sqlx::PgPool) {
    use common::proto::kompress::table_definition::ConversionDefinition;
    let f = Fixture::new(pool).await;
    let b = Books::with(
        &f,
        vec![
            column("first", "link(journal_books)"),
            column("second", "link(journal_books)"),
            ColumnDefinition {
                conversion: Some(ConversionDefinition {
                    column: String::new(),
                    target_currency: "USD".into(),
                    date_column: "issued".into(),
                }),
                ..money("both")
            },
        ],
    )
    .await;
    let rate = super::scale::usd_rate(&f).await;
    f.formula(
        "invoice",
        "both",
        r#"(if (has-var? "first")
            (money-new "EUR" (decimal-add (steel_get_column "first" "total_debit")
                (steel_get_column "second" "total_debit")))
            (money-new "EUR" 0))"#,
    )
    .await;
    let target = f
        .insert(
            "invoice",
            vec![
                ("number", text("I2")),
                ("issued", date()),
                ("account", text("311")),
                ("base", eur("10")),
            ],
        )
        .await;
    let (second, _) = Books::posted(&f, target).await;
    let sum = f
        .insert(
            "invoice",
            vec![
                ("number", text("I3")),
                ("issued", date()),
                ("account", text("221")),
                ("credit", eur("1")),
                ("base", eur("0")),
                ("first", link(b.journal)),
                ("second", link(second)),
                ("both in USD rate mode", text("rate")),
                ("both in USD rate", link(rate)),
            ],
        )
        .await;
    assert_eq!(f.read("invoice", sum, "both").await, "25.00");
    assert_eq!(f.read("invoice", sum, "both in USD").await, "50.00");
    // The first journal falls to 10 before the second one rises to 15.
    f.update("line", b.line, vec![("invoice", link(target))])
        .await;
    assert_eq!(f.read("invoice", b.invoice, "total").await, "10.00");
    assert_eq!(f.read("invoice", target, "total").await, "15.00");
    assert_eq!(f.read("invoice", sum, "both").await, "25.00");
    assert_eq!(f.read("invoice", sum, "both in USD").await, "50.00");
}

#[sqlx::test(migrations = false)]
async fn invoice_can_display_its_own_journal_total_without_posting_it(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let b = Books::with(&f, vec![money("posted")]).await;
    f.formula(
        "invoice",
        "posted",
        &format!(r#"(if (has-var? "book") {POSTED} (money-new "EUR" 0))"#),
    )
    .await;
    let invoice = f
        .insert(
            "invoice",
            vec![
                ("number", text("I1")),
                ("issued", date()),
                ("account", text("311")),
                ("base", eur("5")),
                ("book", link(b.journal)),
            ],
        )
        .await;
    assert_eq!(f.read("invoice", invoice, "posted").await, "20.00");
    f.update("invoice", invoice, vec![("base", eur("8"))]).await;
    assert_eq!(f.read("invoice", invoice, "posted").await, "23.00");
}

async fn feedback(f: &Fixture, b: &Books) {
    // A posted column may not read a journal, so save the formula before it posts.
    // The engine must stop such a circle on its own.
    Books::post_debit_from(f, "debit").await;
    f.formula(
        "invoice",
        "total",
        &format!(
            r#"(if (money-eq (steel_get_column "base") (money-new "EUR" 0))
            (money-new "EUR" 0)
            (money-sub {DEBIT} (money-new "EUR" (steel_get_column "book" "balance"))))"#
        ),
    )
    .await;
    Books::post_debit_from(f, "total").await;
    let error = f
        .try_update("line", b.line, vec![("amount", eur("8"))])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-live-result-cycle",
            &[("table", "invoice".into()), ("row", b.invoice.to_string())]
        )
        .message()
    );
    assert_eq!(f.read("line", b.line, "amount").await, "5.00");
}

#[sqlx::test(migrations = false)]
async fn invoice_reading_its_own_posting_is_refused(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let b = Books::new(&f).await;
    feedback(&f, &b).await;

    // A direct save starts the engine after its own posting.
    let error = f
        .try_update("invoice", b.invoice, vec![("base", eur("12"))])
        .await
        .unwrap_err();
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-live-result-cycle"
    );
    assert_eq!(f.read("invoice", b.invoice, "base").await, "10.00");
}

#[sqlx::test(migrations = false)]
async fn invoices_reading_each_others_postings_are_refused(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    let b = Books::new(&f).await;
    let (other, _) = Books::credit(&f, "I2").await;
    f.update("invoice", b.invoice, vec![("book", link(other))])
        .await;
    f.insert(
        "invoice",
        vec![
            ("number", text("I2")),
            ("issued", date()),
            ("account", text("311")),
            ("base", eur("15")),
            ("book", link(b.journal)),
        ],
    )
    .await;
    feedback(&f, &b).await;
}

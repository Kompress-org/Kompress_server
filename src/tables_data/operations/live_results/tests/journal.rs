use super::*;
use crate::modules::accounting;
use common::proto::kompress::accounting::{CloseJournalRequest, ReopenJournalRequest};
use common::proto::kompress::table_definition::AccountingDefinition;
use rust_decimal::Decimal;

#[derive(Clone, Copy)]
enum NumberSource {
    Direct,
    Header,
    Formula,
}

struct Closed {
    f: Fixture,
    schema: i64,
    book: i64,
    debit: i64,
    customer: i64,
    product: i64,
    header: Option<i64>,
}

fn date(value: &str) -> CellWrite {
    cell(Kind::Temporal(value.into()))
}

impl Closed {
    async fn post(pool: sqlx::PgPool, number: NumberSource) -> Self {
        let f = Fixture::new(pool).await;
        f.january().await;
        f.define(
            "customer",
            vec![column("name", "text"), column("code", "text")],
        )
        .await;
        f.define("product", vec![money("price")]).await;
        let customer = f
            .insert(
                "customer",
                vec![("name", text("Alice")), ("code", text("I1"))],
            )
            .await;
        let product = f.insert("product", vec![("price", eur("100"))]).await;
        let mut columns = vec![
            column("customer", "link(customer)"),
            linked_value("buyer", "customer", "name"),
            column("product", "link(product)"),
            money("estimate"),
            column("note", "text"),
            ColumnDefinition {
                accounting: Some(AccountingDefinition {
                    name_column: "number".into(),
                    tax_point_date_column: "issued".into(),
                }),
                ..column("accounting", "accounting")
            },
        ];
        let header = if matches!(number, NumberSource::Header) {
            post_table_definition(
                &f.pool,
                PostTableDefinitionRequest {
                    profile_name: PROFILE.into(),
                    table_name: "header".into(),
                    columns: vec![
                        column("number", "text"),
                        column("issued", "date"),
                        column("note", "text"),
                    ],
                    row_display_columns: vec!["number".into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            columns.extend([
                column("number", "link(header)"),
                linked_value("issued", "number", "issued"),
            ]);
            Some(
                f.insert(
                    "header",
                    vec![("number", text("I1")), ("issued", date("2026-01-10"))],
                )
                .await,
            )
        } else {
            columns.extend([column("number", "text"), column("issued", "date")]);
            None
        };
        f.define("document", columns).await;
        f.formula("document", "estimate", PRICE).await;
        if matches!(number, NumberSource::Formula) {
            f.formula(
                "document",
                "number",
                r#"(steel_get_column "customer" "code")"#,
            )
            .await;
        }
        let line = |account, side| {
            let mut data = vec![
                ("customer", link(customer)),
                ("product", link(product)),
                ("account", text(account)),
                (side, eur("100")),
            ];
            if let Some(id) = header {
                data.push(("number", link(id)));
            } else {
                data.push(("issued", date("2026-01-10")));
                if matches!(number, NumberSource::Direct) {
                    data.push(("number", text("I1")));
                }
            }
            data
        };
        let debit = f.insert("document", line("311", "debit")).await;
        f.insert("document", line("221", "credit")).await;
        let schema = f.ids("document").await.0;
        let book = sqlx::query_scalar(
            "SELECT id FROM journal_books WHERE schema_id = $1 AND journal_name = 'I1'",
        )
        .bind(schema)
        .fetch_one(f.pool.pool())
        .await
        .unwrap();
        accounting::close_journal(
            &f.pool,
            CloseJournalRequest {
                profile_name: PROFILE.into(),
                journal_id: book,
            },
            Uuid::nil(),
        )
        .await
        .unwrap();
        let closed = Self {
            f,
            schema,
            book,
            debit,
            customer,
            product,
            header,
        };
        assert_eq!(closed.snapshot().await.1.len(), 2);
        closed
    }

    async fn snapshot(&self) -> (serde_json::Value, Vec<serde_json::Value>) {
        let book = sqlx::query_scalar(
            "SELECT to_jsonb(b) FROM journal_books b WHERE schema_id = $1 AND id = $2 AND closed",
        )
        .bind(self.schema)
        .bind(self.book)
        .fetch_one(self.f.pool.pool())
        .await
        .unwrap();
        let lines = sqlx::query_scalar(
            "SELECT to_jsonb(l) FROM journal_lines l WHERE schema_id = $1 ORDER BY id",
        )
        .bind(self.schema)
        .fetch_all(self.f.pool.pool())
        .await
        .unwrap();
        (book, lines)
    }

    async fn refused(&self, table: &str, id: i64, name: &str, value: CellWrite) -> Status {
        let before = self.snapshot().await;
        let revision = self.f.revision(table, id).await;
        let error = self
            .f
            .try_update(table, id, vec![(name, value)])
            .await
            .expect_err(name);
        assert_eq!(error.code(), Code::FailedPrecondition, "{name}: {error}");
        assert_eq!(self.f.revision(table, id).await, revision);
        assert_eq!(self.snapshot().await, before);
        error
    }
}

#[sqlx::test(migrations = false)]
async fn unposted_results_follow_their_sources(pool: sqlx::PgPool) {
    let c = Closed::post(pool, NumberSource::Header).await;
    let f = &c.f;
    let before = c.snapshot().await;
    assert_eq!(f.read("document", c.debit, "buyer").await, "Alice");
    assert_eq!(f.read("document", c.debit, "estimate").await, "100.00");
    f.update("product", c.product, vec![("price", eur("150"))])
        .await;
    assert_eq!(f.read("product", c.product, "price").await, "150.00");
    assert_eq!(c.snapshot().await, before);
    f.update("customer", c.customer, vec![("name", text("Bob"))])
        .await;
    assert_eq!(f.read("customer", c.customer, "name").await, "Bob");
    assert_eq!(c.snapshot().await, before);
    assert_eq!(
        (
            f.read("document", c.debit, "buyer").await,
            f.read("document", c.debit, "estimate").await
        ),
        ("Bob".into(), "150.00".into())
    );
}

#[sqlx::test(migrations = false)]
async fn closed_document_refuses_direct_edits(pool: sqlx::PgPool) {
    let c = Closed::post(pool, NumberSource::Direct).await;
    for (name, value) in [
        ("debit", eur("120")),
        ("account", text("221")),
        ("number", text("I2")),
        ("issued", date("2026-01-11")),
        ("note", text("changed")),
    ] {
        c.refused("document", c.debit, name, value).await;
    }
}

#[sqlx::test(migrations = false)]
async fn only_posted_header_fields_are_protected(pool: sqlx::PgPool) {
    let c = Closed::post(pool, NumberSource::Header).await;
    let header = c.header.unwrap();
    let before = c.snapshot().await;
    c.f.update("header", header, vec![("note", text("changed"))])
        .await;
    assert_eq!(c.f.read("header", header, "note").await, "changed");
    assert_eq!(c.snapshot().await, before);
    c.refused("header", header, "number", text("I2")).await;
    c.refused("header", header, "issued", date("2026-01-11"))
        .await;
}

#[sqlx::test(migrations = false)]
async fn calculated_number_refuses_the_source_change_and_names_the_document(pool: sqlx::PgPool) {
    let c = Closed::post(pool, NumberSource::Formula).await;
    let error = c.refused("customer", c.customer, "code", text("I2")).await;
    assert_eq!(c.f.read("customer", c.customer, "code").await, "I1");
    assert_eq!(c.f.read("document", c.debit, "number").await, "I1");
    let reason = crate::i18n::status_args(
        error.code(),
        "server-template-591cdb409f97",
        &[("v0", c.book.to_string())],
    );
    assert_eq!(
        error.message(),
        crate::i18n::status_args(
            error.code(),
            "server-live-result-refused",
            &[
                ("table", "document".into()),
                ("row", c.debit.to_string()),
                ("reason", reason.message().into())
            ]
        )
        .message()
    );
}

#[sqlx::test(migrations = false)]
async fn reopening_allows_reversal_and_reposting(pool: sqlx::PgPool) {
    let c = Closed::post(pool, NumberSource::Direct).await;
    accounting::reopen_journal(
        &c.f.pool,
        ReopenJournalRequest {
            profile_name: PROFILE.into(),
            journal_id: c.book,
        },
    )
    .await
    .unwrap();
    c.f.update("document", c.debit, vec![("debit", eur("120"))])
        .await;
    let correct: bool = sqlx::query_scalar(
        "SELECT NOT closed AND currency = 'EUR' AND total_debit = 120 AND total_credit = 100
            AND balance = -20 AND active_line_count = 2
         FROM journal_books WHERE schema_id = $1 AND id = $2",
    )
    .bind(c.schema)
    .bind(c.book)
    .fetch_one(c.f.pool.pool())
    .await
    .unwrap();
    assert!(correct);
    let lines: Vec<(i64, String, Decimal, Option<i64>, Option<i64>)> = sqlx::query_as(
        "SELECT id, side, amount, reverses_line_id, corrects_line_id
         FROM journal_lines WHERE schema_id = $1 AND journal_book_id = $2 ORDER BY id",
    )
    .bind(c.schema)
    .bind(c.book)
    .fetch_all(c.f.pool.pool())
    .await
    .unwrap();
    assert_eq!(lines.len(), 4);
    let first = lines[0].0;
    assert_eq!(
        lines,
        [
            (first, "debit".into(), Decimal::from(100), None, None),
            (lines[1].0, "credit".into(), Decimal::from(100), None, None),
            (
                lines[2].0,
                "debit".into(),
                Decimal::from(-100),
                Some(first),
                Some(first)
            ),
            (
                lines[3].0,
                "debit".into(),
                Decimal::from(120),
                None,
                Some(first)
            ),
        ]
    );
}

const PRICE: &str = r#"(steel_get_column "product" "price")"#;

async fn entries(pool: sqlx::PgPool) -> Fixture {
    let f = Fixture::new(pool).await;
    f.january().await;
    f.define(
        "product",
        vec![money("price"), column("account", "link(chart_of_accounts)")],
    )
    .await;
    f.define(
        "entry",
        vec![
            column("number", "text"),
            column("issued", "date"),
            column("product", "link(product)"),
            copied("snapshot", "link(product)"),
            column("account", "link(chart_of_accounts)"),
            money("debit"),
            money("credit"),
            money("base"),
            money("tax"),
            money("line total"),
        ],
    )
    .await;
    f
}

async fn register(f: &Fixture) -> Result<(), Status> {
    let id = f.ids("entry").await.1;
    let name = f.physical("entry", "number").await;
    let account = f.physical("entry", "account").await;
    let date = f.physical("entry", "issued").await;
    let debit = f.physical("entry", "debit").await;
    let credit = f.physical("entry", "credit").await;
    let mut tx = f.pool.begin().await.unwrap();
    accounting::register_accounting_definition(
        &mut tx, id, &name, &account, &date, &debit, &credit,
    )
    .await?;
    tx.commit().await.unwrap();
    Ok(())
}

fn refused_lookup(error: Status, target: &str) {
    assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
    assert_eq!(
        error.metadata().get("kompress-message-key").unwrap(),
        "server-ledger-lookup-source"
    );
    assert!(
        error.message().contains(&format!("entry.{target}")),
        "{error}"
    );
    assert!(error.message().contains("entry.product"), "{error}");
}

#[sqlx::test(migrations = false)]
async fn lookup_debit_blocks_registration(pool: sqlx::PgPool) {
    let f = entries(pool).await;
    f.formula("entry", "debit", PRICE).await;
    refused_lookup(register(&f).await.unwrap_err(), "debit");
}

#[sqlx::test(migrations = false)]
async fn journal_inputs_refuse_direct_and_indirect_lookups(pool: sqlx::PgPool) {
    let f = entries(pool).await;
    register(&f).await.unwrap();
    f.formula("entry", "line total", PRICE).await;
    for (target, script) in [
        ("debit", PRICE),
        ("debit", r#"(steel_get_column "line total")"#),
        ("credit", PRICE),
        ("account", r#"(steel_get_column "product" "account")"#),
    ] {
        let error = post_table_script(
            &f.pool,
            PostTableScriptRequest {
                table_definition_id: f.ids("entry").await.1,
                target_column: target.into(),
                script: script.into(),
                enforcement: ScriptEnforcement::Strict.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        refused_lookup(error, target);
    }
}

#[sqlx::test(migrations = false)]
async fn journal_allows_typed_sums_and_copied_prices(pool: sqlx::PgPool) {
    let f = entries(pool).await;
    f.formula(
        "entry",
        "debit",
        r#"(money-add (steel_get_column "base") (steel_get_column "tax"))"#,
    )
    .await;
    register(&f).await.unwrap();
    f.formula(
        "entry",
        "credit",
        r#"(steel_get_column "snapshot" "price")"#,
    )
    .await;
}

/// Here a formula fills the generated Debit, whose currency follows the account.
#[sqlx::test(migrations = false)]
async fn a_formula_fills_debit_only_from_typed_amounts(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.january().await;
    f.define("product", vec![money("price")]).await;
    f.define(
        "entry",
        vec![
            column("number", "text"),
            column("issued", "date"),
            column("product", "link(product)"),
            money("base"),
            money("estimate"),
            ColumnDefinition {
                accounting: Some(AccountingDefinition {
                    name_column: "number".into(),
                    tax_point_date_column: "issued".into(),
                }),
                ..column("accounting", "accounting")
            },
        ],
    )
    .await;
    f.define(
        "item",
        vec![column("entry", "link(entry)"), money("amount")],
    )
    .await;
    f.formula("entry", "estimate", PRICE).await;
    for script in [PRICE, r#"(steel_get_column "estimate")"#] {
        let error = post_table_script(
            &f.pool,
            PostTableScriptRequest {
                table_definition_id: f.ids("entry").await.1,
                target_column: "debit".into(),
                script: script.into(),
                enforcement: ScriptEnforcement::Strict.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        refused_lookup(error, "debit");
    }
    f.formula(
        "entry",
        "debit",
        r#"(money-add (steel_get_column "base")
            (steel_related_aggregate "sum" "item" "amount" "item"))"#,
    )
    .await;

    let product = f.insert("product", vec![("price", eur("100"))]).await;
    let row = |account, base| {
        vec![
            ("number", text("I1")),
            ("issued", date("2026-01-10")),
            ("product", link(product)),
            ("account", text(account)),
            ("base", eur(base)),
        ]
    };
    let entry = f.insert("entry", row("311", "10")).await;
    let item = f
        .insert("item", vec![("entry", link(entry)), ("amount", eur("5"))])
        .await;
    let mut credit = row("221", "0");
    credit.push(("credit", eur("15")));
    f.insert("entry", credit).await;
    let (schema, table) = f.ids("entry").await;
    let (book, posted): (i64, rust_decimal::Decimal) = sqlx::query_as(
        "SELECT book.id, book.total_debit FROM journal_books book
         WHERE book.schema_id = $1 AND EXISTS (SELECT 1 FROM journal_lines line WHERE line.schema_id = $1
             AND line.journal_book_id = book.id AND line.source_table_definition_id = $2 AND line.source_record_id = $3)",
    )
    .bind(schema)
    .bind(table)
    .bind(entry)
    .fetch_one(f.pool.pool())
    .await
    .unwrap();
    assert_eq!(posted, rust_decimal::Decimal::from(15));

    accounting::close_journal(
        &f.pool,
        CloseJournalRequest {
            profile_name: PROFILE.into(),
            journal_id: book,
        },
        Uuid::nil(),
    )
    .await
    .unwrap();
    f.update("product", product, vec![("price", eur("150"))])
        .await;
    assert_eq!(f.read("entry", entry, "estimate").await, "150.00");
    let error = f
        .try_update("item", item, vec![("amount", eur("9"))])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
    assert_eq!(f.read("entry", entry, "debit").await, "15.00");

    accounting::reopen_journal(
        &f.pool,
        ReopenJournalRequest {
            profile_name: PROFILE.into(),
            journal_id: book,
        },
    )
    .await
    .unwrap();
    f.update("item", item, vec![("amount", eur("9"))]).await;
    assert_eq!(f.read("entry", entry, "debit").await, "19.00");
    let posted: rust_decimal::Decimal = sqlx::query_scalar(
        "SELECT total_debit FROM journal_books WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(book)
    .fetch_one(f.pool.pool())
    .await
    .unwrap();
    assert_eq!(posted, rust_decimal::Decimal::from(19));
}

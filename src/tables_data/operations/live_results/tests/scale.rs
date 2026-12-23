use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use common::proto::kompress::table_definition::ConversionDefinition;
use rust_decimal::Decimal;
use tracing_subscriber::layer::SubscriberExt;

/// One euro is two dollars.
pub(super) async fn usd_rate(f: &Fixture) -> i64 {
    f.set_up(
        "rate_sources",
        vec![
            ("foreign_currency", text("USD")),
            ("source_id", text("ecb")),
            ("is_default", cell(Kind::Boolean(true))),
        ],
    )
    .await;
    f.set_up(
        "custom_rates",
        vec![
            ("rate_date", super::posting::date()),
            ("accounting_currency", text("EUR")),
            ("accounting_units", cell(Kind::Decimal("1".into()))),
            ("foreign_currency", text("USD")),
            ("foreign_units", cell(Kind::Decimal("2".into()))),
        ],
    )
    .await
}

/// Counts the statements sqlx reports on this thread, where a test runs all its queries.
#[derive(Clone, Default)]
struct Statements(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Statements {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() == "sqlx::query" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Lines read a price by LOOKUP, convert it and pick their category from it.
#[sqlx::test(migrations = false)]
async fn statements_grow_in_step_with_the_lines_that_move(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.january().await;
    let rate = usd_rate(&f).await;
    f.define("product", vec![money("price")]).await;
    f.define(
        "category",
        vec![
            column("name", "text"),
            ColumnDefinition {
                currency: "USD".into(),
                ..money("total")
            },
        ],
    )
    .await;
    let old = f.insert("category", vec![("name", text("A"))]).await;
    let new = f.insert("category", vec![("name", text("B"))]).await;
    // Only accounting sources may replace a written conversion.
    let mut columns = super::posting::entry();
    columns.extend([
        column("product", "link(product)"),
        column("category", "link(category)"),
        ColumnDefinition {
            conversion: Some(ConversionDefinition {
                column: String::new(),
                target_currency: "USD".into(),
                date_column: "issued".into(),
            }),
            ..money("amount")
        },
    ]);
    f.define("line", columns).await;
    f.formula("line", "amount", r#"(steel_get_column "product" "price")"#)
        .await;
    f.formula(
        "line",
        "category",
        &format!(r#"(if (money-eq (steel_get_column "amount") (money-new "EUR" 10)) {old} {new})"#),
    )
    .await;
    f.formula(
        "category",
        "total",
        r#"(steel_related_aggregate "sum" "line" "amount in USD" "line")"#,
    )
    .await;

    // With a single subscriber, tracing asks only the thread that logs a statement first.
    // That can be another test, and nothing would be counted here.
    let _second = tracing::Dispatch::new(tracing_subscriber::registry());
    let mut counts = Vec::new();
    let mut moved = 0;
    for size in [5, 10, 20] {
        let product = f.insert("product", vec![("price", eur("10"))]).await;
        for number in 0..size {
            f.insert(
                "line",
                vec![
                    ("product", link(product)),
                    ("issued", super::posting::date()),
                    ("number", text(&format!("I{size}-{number}"))),
                    ("account", text("311")),
                    ("debit", eur("1")),
                    ("amount in USD rate mode", text("rate")),
                    ("amount in USD rate", link(rate)),
                ],
            )
            .await;
        }
        check(&f, [(old, size * 20), (new, moved * 40)]).await;
        let statements = Statements::default();
        let counting = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(statements.clone()),
        );
        f.update("product", product, vec![("price", eur("20"))])
            .await;
        drop(counting);
        counts.push(statements.0.load(Ordering::Relaxed));
        moved += size;
        check(&f, [(old, 0), (new, moved * 40)]).await;
    }
    // Twice as many extra lines cost twice as many extra statements, not four times.
    assert!(
        counts[0] > 0 && counts[2] - counts[1] <= 2 * (counts[1] - counts[0]) + 5,
        "{counts:?}"
    );
}

async fn check(f: &Fixture, categories: [(i64, i64); 2]) {
    for (id, total) in categories {
        let sum = f.read("category", id, "total").await;
        assert_eq!(sum.parse::<Decimal>().unwrap(), Decimal::from(total));
    }
}

#[sqlx::test(migrations = false)]
async fn choosing_a_formula_skips_open_rows(pool: sqlx::PgPool) {
    let f = Fixture::new(pool).await;
    f.define(
        "offer",
        vec![column("name", "text"), column("total", "int")],
    )
    .await;
    f.define(
        "line",
        vec![column("offer", "link(offer)"), column("amount", "int")],
    )
    .await;
    f.formula(
        "offer",
        "total",
        r#"(steel_related_aggregate "sum" "line" "amount" "line")"#,
    )
    .await;
    let open = f.insert("offer", vec![("name", text("A"))]).await;
    let waiting = f.insert("offer", vec![("name", text("B"))]).await;
    let line = f
        .insert("line", vec![("offer", link(waiting)), ("amount", int(10))])
        .await;
    f.lock("offer", waiting, RowLockLevel::Frozen, vec![]).await;
    f.update("line", line, vec![("amount", int(20))]).await;
    assert_eq!(f.read("offer", waiting, "total").await, "10");
    let source = table_source::load(f.pool.pool(), f.ids("offer").await.1)
        .await
        .unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 FOR UPDATE",
        source.physical_relation()
    )))
    .bind(open)
    .execute(&mut *tx)
    .await
    .unwrap();
    tokio::select! {
        result = f.choose("offer", &["total"]) => result.unwrap(),
        _ = super::concurrent::blocked_by(&mut tx) => panic!("choice waited for the open offer"),
    }
    tx.rollback().await.unwrap();
    assert_eq!(f.read("offer", waiting, "total").await, "20");
}

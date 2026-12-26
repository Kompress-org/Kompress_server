use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use rust_decimal::Decimal;
use tracing_subscriber::layer::SubscriberExt;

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
    f.set_up("rate_sources", vec![("foreign_currency", text("USD")), ("source_id", text("ecb")), ("is_default", cell(Kind::Boolean(true)))]).await;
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
    let mut columns = super::posting::entry();
    columns.extend([
        column("product", "link(product)"),
        column("category", "link(category)"),
        money("amount"),
        column("denomination", "currency"),
        exchange_rate("issued"),
        ColumnDefinition { currency: "USD".into(), ..money("amount in USD") },
    ]);
    f.define("line", columns).await;
    f.formula("line", "amount", r#"(steel_get_column "product" "price")"#)
        .await;
    f.formula("line", "amount in USD", r#"(money-new "USD"
        (decimal-mul (money-amount (steel_get_column "amount") "EUR") (steel_get_column "rate")))"#).await;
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
                    ("denomination", text("USD")),
                    ("rate", manual_rate("2")),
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
async fn batch_account_numbers_match_single_reads(pool: sqlx::PgPool) {
    use crate::catalog::shared::table_resolution::resolve_visible_table;
    use crate::column_types::temporal::InstantText;
    use crate::tables_data::operations::get_table_data::{load_link_rows_batch, load_table_read_plan};

    let f = Fixture::new(pool).await;
    f.january().await;
    f.define("postings", super::posting::entry()).await;
    let mut keys = Vec::new();
    for (number, account) in [("A", "311"), ("B", "311"), ("C", "221")] {
        let id = f.insert("postings", vec![
            ("number", text(number)), ("issued", super::posting::date()),
            ("account", text(account)), ("debit", eur("1")),
        ]).await;
        keys.push((id, 0));
    }
    let table = resolve_visible_table(&f.pool, PROFILE, "postings").await.unwrap();
    let schema = table.schema_id;
    let plan = load_table_read_plan(&f.pool, table).await.unwrap();
    let _second = tracing::Dispatch::new(tracing_subscriber::registry());
    for size in [2, 3] {
        let statements = Statements::default();
        let counting = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(statements.clone()),
        );
        let rows = load_link_rows_batch(
            &f.pool, PROFILE, &plan, &keys[..size], InstantText::Canonical, true,
        ).await.unwrap();
        drop(counting);
        assert_eq!(statements.0.load(Ordering::Relaxed), 3);
        for key in &keys[..size] {
            assert_eq!(rows[key].saved.data["account"], f.read("postings", key.0, "account").await);
        }
    }

    // Only the isolated fixture can contain a deleted ledger account.
    sqlx::query("ALTER TABLE ledger_accounts DROP CONSTRAINT ledger_accounts_deleted_check")
        .execute(f.pool.pool()).await.unwrap();
    let deleted: i64 = sqlx::query_scalar(
        "UPDATE ledger_accounts SET deleted = TRUE WHERE schema_id = $1 AND number = '221' RETURNING id",
    ).bind(schema).fetch_one(f.pool.pool()).await.unwrap();
    let single = get_table_data(&f.pool, GetTableDataRequest {
        profile_name: PROFILE.into(), table_name: "postings".into(), id: keys[2].0,
    }).await.unwrap_err();
    let batch = load_link_rows_batch(
        &f.pool, PROFILE, &plan, &keys, InstantText::Canonical, true,
    ).await.err().unwrap();
    assert_eq!(batch.code(), Code::Internal);
    assert_eq!(batch.code(), single.code());
    assert_eq!(batch.message().split(" (reference: ").next(), single.message().split(" (reference: ").next());
    assert_eq!(std::error::Error::source(&batch).unwrap().to_string(), format!("Account {deleted} was not found"));
}

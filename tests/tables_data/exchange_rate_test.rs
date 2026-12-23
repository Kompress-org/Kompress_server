use super::lifecycle_policy_test::{Fixture, column, owned_by, projected, text};
use super::row_lifecycle_grpc_test::formula;
use crate::common::{
    automatic_cell, close_balance_only_fixture, decimal_cell, link_cell, manual_cell, money_cell,
    provision_accounting, publish_ecb_rate, temporal_cell,
};
use common::proto::kompress::accounting::{
    AccountingPeriodType, CloseAccountingPeriodRequest, ConfigureAccountingPeriodRequest,
};
use common::proto::kompress::common::CurrencyFill;
use common::proto::kompress::table_definition::{
    ColumnDefinition, ExchangeRateDefinition, LinkMode, MoneyRounding, RowCurrencyDefinition,
};
use server::modules::accounting::configure_accounting_period;

const EUR: &str = r#"(money-new "EUR" (decimal-div (money-amount (steel_get_column "amount") "USD") (steel_get_column "rate")))"#;

fn eur(name: &str) -> ColumnDefinition {
    ColumnDefinition {
        currency: "EUR".into(),
        rounding: MoneyRounding::HalfUp.into(),
        ..column(name, "money")
    }
}

async fn invoices() -> Fixture {
    let f = Fixture::new().await;
    f.define(
        "invoices",
        vec![
            ColumnDefinition {
                required: true,
                ..column("issued", "date")
            },
            column("note", "text"),
            ColumnDefinition {
                row_currency: Some(RowCurrencyDefinition {
                    column: "currency".into(),
                    fill: CurrencyFill::Manual.into(),
                    ..Default::default()
                }),
                ..column("amount", "money")
            },
            ColumnDefinition {
                exchange_rate: Some(ExchangeRateDefinition {
                    currency_column: "currency".into(),
                    basis_date_column: "issued".into(),
                }),
                ..column("exchange_rate", "exchange_rate")
            },
            eur("converted"),
            eur("total"),
        ],
    )
    .await;
    f.define(
        "lines",
        vec![
            column("invoice", "link(invoices)"),
            projected("rate", "invoice", "rate", LinkMode::Lookup),
            ColumnDefinition {
                currency: "USD".into(),
                ..column("amount", "money")
            },
            eur("converted"),
        ],
    )
    .await;
    f.set_policy("lines", owned_by("invoice")).await.unwrap();
    formula(&f, "invoices", "converted", EUR).await;
    formula(&f, "lines", "converted", EUR).await;
    formula(
        &f,
        "invoices",
        "total",
        r#"(steel_related_aggregate "sum" "lines" "converted" "lines")"#,
    )
    .await;
    f
}

async fn invoice(f: &Fixture) -> i64 {
    f.post(
        "invoices",
        vec![
            ("issued", temporal_cell("2026-11-02")),
            ("currency", text("USD")),
            ("amount", money_cell("25.00", "USD")),
        ],
    )
    .await
    .unwrap()
}

async fn line(f: &Fixture, invoice: i64, amount: &str) -> i64 {
    f.post(
        "lines",
        vec![
            ("invoice", link_cell(invoice)),
            ("amount", money_cell(amount, "USD")),
        ],
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn previous_publication_and_rounded_lines_follow_one_rate() {
    let f = invoices().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "2").await;
    let id = invoice(&f).await;
    assert_eq!(f.read("invoices", id, "rate date").await, "2026-10-30");
    assert_eq!(f.read("invoices", id, "rate").await, "1.25");
    assert_eq!(f.read("invoices", id, "converted").await, "20.00");
    let first = line(&f, id, "10.03").await;
    line(&f, id, "14.97").await;
    assert_eq!(f.read("lines", first, "converted").await, "8.02");
    assert_eq!(f.read("invoices", id, "total").await, "20.00");
    f.put(
        "invoices",
        id,
        vec![("issued", temporal_cell("2026-11-03"))],
    )
    .await
    .unwrap();
    assert_eq!(f.read("lines", first, "converted").await, "5.02");
    assert_eq!(f.read("invoices", id, "total").await, "12.51");
}

#[tokio::test]
async fn unrelated_edit_keeps_the_saved_rate_after_a_correction() {
    let f = invoices().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    let id = invoice(&f).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2").await;
    f.put(
        "invoices",
        id,
        vec![
            ("note", text("Sent")),
            ("issued", temporal_cell("2026-11-02")),
        ],
    )
    .await
    .unwrap();
    assert_eq!(f.read("invoices", id, "rate").await, "1.25");
    assert_eq!(f.read("invoices", id, "converted").await, "20.00");
}

#[tokio::test]
async fn manual_rate_survives_basis_change_until_reset() {
    let f = invoices().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "1.75").await;
    let id = invoice(&f).await;
    f.put(
        "invoices",
        id,
        vec![("rate", manual_cell(decimal_cell("1.5")))],
    )
    .await
    .unwrap();
    f.put(
        "invoices",
        id,
        vec![("issued", temporal_cell("2026-11-03"))],
    )
    .await
    .unwrap();
    assert_eq!(f.read("invoices", id, "rate").await, "1.5");
    assert_eq!(f.read("invoices", id, "rate date").await, "2026-11-02");
    f.put("invoices", id, vec![("rate", automatic_cell())])
        .await
        .unwrap();
    assert_eq!(f.read("invoices", id, "rate").await, "1.75");
}

#[tokio::test]
async fn typed_rate_does_not_move_to_another_currency() {
    let f = invoices().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    publish_ecb_rate(&f.pool, "2026-10-30", "CZK", "25").await;
    let id = f
        .post(
            "invoices",
            vec![
                ("issued", temporal_cell("2026-11-02")),
                ("currency", text("USD")),
            ],
        )
        .await
        .unwrap();
    f.put("invoices", id, vec![("rate", manual_cell(decimal_cell("1.5")))])
        .await
        .unwrap();
    f.put("invoices", id, vec![("currency", text("CZK"))])
        .await
        .unwrap();
    assert_eq!(f.read("invoices", id, "rate").await, "25");
}

#[tokio::test]
async fn typed_date_requires_that_publication() {
    let f = invoices().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    let id = invoice(&f).await;
    let error = f
        .put(
            "invoices",
            id,
            vec![("rate date", manual_cell(temporal_cell("2026-10-29")))],
        )
        .await
        .unwrap_err();
    assert!(error.message().contains("2026-10-29"), "{error}");
    assert_eq!(f.read("invoices", id, "rate date").await, "2026-10-30");
}

#[tokio::test]
async fn missing_rate_leaves_amounts_empty_and_blocks_closing_until_the_next_save() {
    let f = invoices().await;
    provision_accounting(&f.pool, &f.profile).await;
    let period = configure_accounting_period(
        &f.pool,
        ConfigureAccountingPeriodRequest {
            profile_name: f.profile.clone(),
            period_start: "2026-11-01".into(),
            period_type: AccountingPeriodType::Month.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&f.pool)
        .await
        .unwrap();
    let close = || {
        close_balance_only_fixture(
            &f.pool,
            CloseAccountingPeriodRequest {
                period_id: period.id,
                ..Default::default()
            },
            actor,
        )
    };
    let id = invoice(&f).await;
    let first = line(&f, id, "25.00").await;
    for name in ["rate", "rate date", "converted", "total"] {
        assert_eq!(f.read("invoices", id, name).await, "");
    }
    assert_eq!(f.read("lines", first, "converted").await, "");
    let error = close().await.unwrap_err();
    assert!(
        error.message().contains(&format!("invoices #{id}")),
        "{error}"
    );
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    f.put("invoices", id, vec![("note", text("Sent"))])
        .await
        .unwrap();
    assert_eq!(f.read("invoices", id, "rate").await, "1.25");
    assert_eq!(f.read("lines", first, "converted").await, "20.00");
    assert_eq!(f.read("invoices", id, "total").await, "20.00");
    close().await.unwrap();
}

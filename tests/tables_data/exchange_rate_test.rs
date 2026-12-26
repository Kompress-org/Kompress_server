use super::lifecycle_policy_test::{Fixture, column, integer, owned_by, projected, text};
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
    AccountingDefinition, ColumnDefinition, ExchangeRateDefinition, LinkMode, MoneyRounding, RowCurrencyDefinition,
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
    formula(&f, "invoices", "converted", EUR).await;
    invoice_lines(&f).await;
    f
}

async fn invoice_lines(f: &Fixture) {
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
    formula(f, "lines", "converted", EUR).await;
    formula(
        f,
        "invoices",
        "total",
        r#"(steel_related_aggregate "sum" "lines" "converted" "lines")"#,
    )
    .await;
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

async fn hold_column(f: &Fixture, id: i64, column: &str) -> i64 {
    use server::tables_data::row_locks::{
        RowLockLevel, RowLockSpec, acquire_row_locks_batch_in_tx,
    };
    let table = server::catalog::shared::table_resolution::resolve_visible_table(&*f.pool, &f.profile, "invoices").await.unwrap();
    let names = crate::common::load_display_to_physical_map(&f.pool, &f.profile, "invoices").await;
    let mut tx = f.pool.begin().await.unwrap();
    acquire_row_locks_batch_in_tx(&mut tx, table.schema_id, table.table_definition_id, &[id], &RowLockSpec {
        owner_module: "tests".into(), owner_ref: "hold".into(), lock_level: RowLockLevel::Columns,
        locked_columns: vec![names[column].clone()], locked_by: None, reason: String::new(),
    }).await.unwrap();
    tx.commit().await.unwrap();
    table.schema_id
}

async fn held_invoice(column: &str) -> (Fixture, i64) {
    let f = invoices().await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    let id = f.post("invoices", vec![
        ("issued", temporal_cell("2026-11-02")), ("currency", text("USD")),
    ]).await.unwrap();
    hold_column(&f, id, column).await;
    (f, id)
}

#[tokio::test]
async fn held_rate_refuses_a_currency_change() {
    let (f, id) = held_invoice("rate").await;
    let error = f.put("invoices", id, vec![("currency", text("EUR"))]).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-row-lock-column");
    assert_eq!(f.read("invoices", id, "currency").await, "USD");
}

#[tokio::test]
async fn held_rate_date_still_refuses_a_zero_rate() {
    let (f, id) = held_invoice("rate date").await;
    let error = f.put("invoices", id, vec![("rate", manual_cell(decimal_cell("0")))]).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-009be6f5da44");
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

#[tokio::test]
async fn a_held_empty_rate_stays_empty_and_its_unlock_asks_first() {
    let f = invoices().await;
    let id = invoice(&f).await;
    let schema_id = hold_column(&f, id, "rate").await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    f.put("invoices", id, vec![("note", text("Draft"))]).await.unwrap();
    // The unlock would fill the rate, so it needs a confirmation.
    let mut tx = f.pool.begin().await.unwrap();
    let error = server::tables_data::row_locks::release_locks_by_owner_in_tx(&mut tx, schema_id, "tests", "hold", None).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-review-required");
    tx.commit().await.unwrap();
    for name in ["rate", "rate date", "converted"] {
        assert_eq!(f.read("invoices", id, name).await, "");
    }
}

async fn posting_profile() -> Fixture {
    use crate::common::{AccountFixture, configure_accounting_dates_fixture, create_account_fixture};

    let f = Fixture::new().await;
    provision_accounting(&f.pool, &f.profile).await;
    configure_accounting_dates_fixture(&f.pool, &f.profile, "2026-01-01", "2026-12-31").await;
    create_account_fixture(&f.pool, AccountFixture {
        profile_name: f.profile.clone(), account: "311".into(), denomination_currency: "USD".into(),
    }).await.unwrap();
    f
}

async fn posting_fixture(bound: bool) -> Fixture {
    let f = posting_profile().await;
    f.define("invoices", vec![
        ColumnDefinition { required: true, ..column("issued", "date") },
        column("note", "text"),
        column("denomination", "currency"),
        eur("total"),
        ColumnDefinition {
            accounting: Some(AccountingDefinition {
                tax_point_date_column: "issued".into(),
                accounting_amount_column: if bound { "total".into() } else { String::new() },
                ..Default::default()
            }),
            ..column("accounting", "accounting")
        },
        ColumnDefinition {
            exchange_rate: Some(ExchangeRateDefinition {
                currency_column: "denomination".into(),
                basis_date_column: "issued".into(),
            }),
            ..column("exchange_rate", "exchange_rate")
        },
    ]).await;
    invoice_lines(&f).await;
    f
}

async fn entry(f: &Fixture, side: &str) -> Result<i64, tonic::Status> {
    f.post("invoices", vec![
        ("name", text("INV-1")),
        ("issued", temporal_cell("2026-11-02")),
        ("account", text("311")),
        ("denomination", text("USD")),
        (side, money_cell("184.50", "USD")),
    ]).await
}

async fn journal_lines(f: &Fixture) -> Vec<common::proto::kompress::accounting::JournalLine> {
    let journal_id = sqlx::query_scalar(
        "SELECT id FROM journal_books WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)
         AND journal_name = 'INV-1'",
    ).bind(&f.profile).fetch_optional(&f.pool).await.unwrap();
    let Some(journal_id) = journal_id else { return Vec::new() };
    server::modules::accounting::get_journal(&f.pool, common::proto::kompress::accounting::GetJournalRequest {
        profile_name: f.profile.clone(), journal_id, ..Default::default()
    }).await.unwrap().lines
}

async fn posted_invoice() -> (Fixture, i64) {
    let f = posting_fixture(true).await;
    let id = entry(&f, "debit").await.unwrap();
    line(&f, id, "100.00").await;
    line(&f, id, "84.50").await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    f.put("invoices", id, vec![("note", text("Ready"))]).await.unwrap();
    (f, id)
}

#[tokio::test]
async fn invoice_posting_copies_the_eur_column_and_keeps_the_usd_original() {
    let (f, id) = posted_invoice().await;
    let amount = f.read("invoices", id, "total").await;
    assert_eq!(amount, "147.60");
    let lines = journal_lines(&f).await;
    let posted = lines.last().unwrap();
    assert_eq!(posted.amount, crate::common::money(&amount, "EUR"));
    assert_eq!(posted.original, crate::common::money("184.50", "USD"));
    assert_eq!(posted.conversion_evidence_id, 0);
    assert_eq!(posted.conversion_table_definition_id, 0);
    let conversions: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM conversions WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    assert_eq!(conversions, 0);
}

#[tokio::test]
async fn invoice_posting_survives_a_description_edit_after_an_ecb_correction() {
    let (f, id) = posted_invoice().await;
    let before = journal_lines(&f).await;
    assert_eq!(before.last().unwrap().amount, crate::common::money("147.60", "EUR"));
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2").await;
    f.put("invoices", id, vec![("note", text("Sent"))]).await.unwrap();
    assert_eq!(journal_lines(&f).await, before);
}

#[tokio::test]
#[serial_test::serial(db)]
async fn invoice_posting_reviews_the_changed_rate_through_lines() {
    use common::proto::kompress::tables_data::{
        OwnerMoveReview, PutTableDataConfirmedRequest, PutTableDataRequest, tables_data_server::TablesData,
    };

    let (f, id) = posted_invoice().await;
    let before = journal_lines(&f).await;
    let change = manual_cell(decimal_cell("1.5"));
    let error = f.put("invoices", id, vec![("rate", change.clone())]).await.unwrap_err();
    assert_eq!(error.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
        common::grpc_error::REVIEW_REQUIRED_REASON);
    let writer = crate::common::data_writer(&f.pool, &f.profile).await;
    let service = server::tables_data::grpc::TablesDataService {
        db_pool: f.pool.clone(), indexer_tx: f.indexer.clone(),
    };
    let update = PutTableDataRequest {
        profile_name: f.profile.clone(), table_name: "invoices".into(), id,
        expected_revision: f.revision("invoices", id).await,
        data: [("rate".into(), change)].into(),
    };
    let request = |preview_token| {
        let mut request = tonic::Request::new(PutTableDataConfirmedRequest {
            update: Some(update.clone()),
            owner_move: Some(OwnerMoveReview { preview_token, ..Default::default() }),
            ..Default::default()
        });
        request.extensions_mut().insert(server::auth::jwt::Claims {
            sub: writer, exp: i64::MAX, iat: 0, epoch: 0,
        });
        request
    };
    let preview = service.preview_owner_move(request(String::new())).await.unwrap().into_inner();
    assert!(preview.changes.iter().any(|c| c.column == "total"
        && c.before == Some(money_cell("147.60", "EUR")) && c.after == Some(money_cell("123.00", "EUR"))));
    assert_eq!(journal_lines(&f).await, before);
    service.put_table_data_confirmed(request(preview.preview_token)).await.unwrap();
    let lines = &journal_lines(&f).await[before.len()..];
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].amount, crate::common::money("-147.60", "EUR"));
    assert_eq!(lines[1].amount, crate::common::money("123.00", "EUR"));
    assert_eq!(lines[1].original, crate::common::money("184.50", "USD"));
}

#[tokio::test]
#[serial_test::serial(db)]
async fn invoice_posting_requires_the_binding_and_waits_for_an_empty_amount() {
    let f = posting_fixture(false).await;
    let error = entry(&f, "debit").await.unwrap_err();
    assert!(error.message().contains("accounting_amount_column"), "{error}");

    let f = posting_fixture(true).await;
    let id = entry(&f, "debit").await.unwrap();
    line(&f, id, "184.50").await;
    assert_eq!(f.read("invoices", id, "total").await, "");
    let reversed = journal_lines(&f).await;
    assert_eq!(reversed.last().unwrap().original, crate::common::money("-184.50", "USD"));
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    f.put("invoices", id, vec![("note", text("Ready"))]).await.unwrap();
    assert_eq!(journal_lines(&f).await[reversed.len()].amount, crate::common::money("147.60", "EUR"));

    crate::common::reviewed_update(&f.pool, common::proto::kompress::tables_data::PutTableDataRequest {
        profile_name: f.profile.clone(), table_name: "invoices".into(), id,
        expected_revision: f.revision("invoices", id).await,
        data: common::cell_input::value_writes([("issued".into(), temporal_cell("2026-10-30"))]),
    }).await.unwrap();
    assert_eq!(f.read("invoices", id, "total").await, "");
    let lines = journal_lines(&f).await;
    assert_eq!(lines.len(), reversed.len() + 2);
    assert_eq!(lines.last().unwrap().amount, crate::common::money("-147.60", "EUR"));
    assert_eq!(lines.last().unwrap().original, crate::common::money("-184.50", "USD"));
}

#[tokio::test]
async fn a_zero_amount_is_posted_and_only_an_empty_one_blocks_closing() {
    let f = posting_fixture(true).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    let id = entry(&f, "debit").await.unwrap();
    assert_eq!(f.read("invoices", id, "total").await, "0.00");
    let lines = journal_lines(&f).await;
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].amount, crate::common::money("0.00", "EUR"));
    assert_eq!(lines[0].original, crate::common::money("184.50", "USD"));

    // A line without an amount makes the total unknown.
    f.post("lines", vec![("invoice", link_cell(id))]).await.unwrap();
    assert_eq!(f.read("invoices", id, "total").await, "");
    let (period, journal_id, actor): (i64, i64, uuid::Uuid) = sqlx::query_as(
        "SELECT p.id, b.id, u.id FROM periods p JOIN schemas s ON s.id = p.schema_id
         JOIN journal_books b ON b.schema_id = s.id AND b.journal_name = 'INV-1', users u
         WHERE s.name = $1 AND p.period_end >= '2026-11-30' AND u.username = 'superadmin' ORDER BY p.period_start LIMIT 1",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    server::modules::accounting::close_journal(&f.pool, common::proto::kompress::accounting::CloseJournalRequest {
        profile_name: f.profile.clone(), journal_id,
    }, actor).await.unwrap();
    let error = close_balance_only_fixture(&f.pool,
        CloseAccountingPeriodRequest { period_id: period, ..Default::default() }, actor).await.unwrap_err();
    assert!(error.message().contains(&format!("invoices #{id}")), "{error}");
}

#[tokio::test]
async fn the_accounting_column_decides_if_the_copied_amount_is_rounded() {
    for (rounding, posted) in [(MoneyRounding::HalfUp, "2.33"), (MoneyRounding::None, "2.3333")] {
        let f = posting_profile().await;
        f.define("vouchers", vec![
            ColumnDefinition { required: true, ..column("issued", "date") },
            ColumnDefinition { currency: "EUR".into(), ..column("value", "money") },
            ColumnDefinition {
                rounding: rounding.into(),
                accounting: Some(AccountingDefinition {
                    tax_point_date_column: "issued".into(),
                    accounting_amount_column: "value".into(),
                    ..Default::default()
                }),
                ..column("accounting", "accounting")
            },
        ]).await;
        let id = f.post("vouchers", vec![
            ("name", text("INV-1")),
            ("issued", temporal_cell("2026-11-02")),
            ("account", text("311")),
            ("debit", money_cell("70.00", "USD")),
            ("value", money_cell("2.3333", "EUR")),
        ]).await.unwrap();
        assert_eq!(f.read("vouchers", id, "value").await, "2.3333");
        assert_eq!(journal_lines(&f).await[0].amount, crate::common::money(posted, "EUR"));
    }
}

#[tokio::test]
async fn closed_journal_refuses_a_rate_change_that_moves_the_sum() {
    let (f, id) = posted_invoice().await;
    let credit = entry(&f, "credit").await.unwrap();
    line(&f, credit, "184.50").await;
    let (journal_id, actor) = sqlx::query_as(
        "SELECT b.id, u.id FROM journal_books b, users u
         WHERE b.schema_id = (SELECT id FROM schemas WHERE name = $1)
           AND b.journal_name = 'INV-1' AND u.username = 'superadmin'",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    server::modules::accounting::close_journal(&f.pool, common::proto::kompress::accounting::CloseJournalRequest {
        profile_name: f.profile.clone(), journal_id,
    }, actor).await.unwrap();
    let before = journal_lines(&f).await;
    let error = f.put("invoices", id, vec![("rate", manual_cell(decimal_cell("1.5")))]).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-template-591cdb409f97");
    assert_eq!(f.read("invoices", id, "total").await, "147.60");
    assert_eq!(journal_lines(&f).await, before);
}

fn rate_column(currency: &str) -> ColumnDefinition {
    ColumnDefinition {
        exchange_rate: Some(ExchangeRateDefinition {
            currency_column: currency.into(), basis_date_column: "issued".into(),
        }),
        ..column("exchange_rate", "exchange_rate")
    }
}

#[tokio::test]
#[serial_test::serial(db)]
async fn moving_a_link_to_the_same_currency_keeps_both_overrides() {
    let f = Fixture::new().await;
    f.define("parents", vec![column("currency", "currency")]).await;
    f.define("children", vec![
        column("parent", "link(parents)"),
        projected("currency", "parent", "currency", LinkMode::Lookup),
    ]).await;
    f.define("invoices", vec![
        column("child", "link(children)"),
        projected("currency", "child", "currency", LinkMode::Lookup),
        ColumnDefinition { required: true, ..column("issued", "date") },
        rate_column("currency"),
    ]).await;
    let first = f.post("parents", vec![("currency", text("USD"))]).await.unwrap();
    let second = f.post("parents", vec![("currency", text("USD"))]).await.unwrap();
    let child = f.post("children", vec![("parent", link_cell(first))]).await.unwrap();
    let id = f.post("invoices", vec![
        ("child", link_cell(child)), ("issued", temporal_cell("2026-11-02")),
    ]).await.unwrap();
    f.put("invoices", id, vec![
        ("rate", manual_cell(decimal_cell("1.5"))),
        ("rate date", manual_cell(temporal_cell("2026-10-29"))),
    ]).await.unwrap();
    f.replace_link("children", child, "parent", second, None).await;
    assert_eq!(f.read("invoices", id, "rate").await, "1.5");
    assert_eq!(f.read("invoices", id, "rate date").await, "2026-10-29");
    f.put("parents", second, vec![("currency", text("EUR"))]).await.unwrap();
    assert_eq!(f.read("invoices", id, "rate").await, "1");
    assert_eq!(f.read("invoices", id, "rate date").await, "");
}

async fn header_rate(linked: bool, live_currency: bool) -> Fixture {
    let f = posting_profile().await;
    f.define("headers", vec![column("issued", "date"), column("currency", "currency")]).await;
    let mut inputs = vec![
        column("header", "link(headers)"),
        ColumnDefinition { required: true, ..projected("issued", "header", "issued", LinkMode::Lookup) },
        if live_currency { projected("denomination", "header", "currency", LinkMode::Lookup) }
        else { column("denomination", "currency") },
        rate_column("denomination"),
    ];
    if linked {
        f.define("quotes", inputs).await;
        inputs = vec![
            column("quote", "link(quotes)"),
            projected("rate", "quote", "rate", LinkMode::Lookup),
        ];
    }
    inputs.extend([
        eur("total"),
        ColumnDefinition { currency: "USD".into(), ..column("amount", "money") },
        ColumnDefinition {
            accounting: Some(AccountingDefinition { accounting_amount_column: "total".into(), ..Default::default() }),
            ..column("accounting", "accounting")
        },
    ]);
    f.define("invoices", inputs).await;
    f
}

async fn rate_formula(f: &Fixture, target: &str, script: &str) -> Result<(), tonic::Status> {
    let table = server::catalog::shared::table_resolution::resolve_visible_table(&*f.pool, &f.profile, "invoices").await.unwrap();
    server::table_script::post_table_script(&f.pool, common::proto::kompress::table_script::PostTableScriptRequest {
        table_definition_id: table.table_definition_id, target_column: target.into(), script: script.into(),
        enforcement: common::blueprint::ScriptEnforcement::Strict.to_proto(),
        ..Default::default()
    }).await.map(|_| ())
}

#[tokio::test]
async fn accounting_amount_rejects_live_currency_even_behind_a_linked_rate() {
    for linked in [true, false] {
        let f = header_rate(linked, true).await;
        let error = rate_formula(&f, "total", EUR).await.unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-ledger-lookup-source");
    }
}

#[tokio::test]
async fn debit_rejects_a_rate_with_a_lookup_date() {
    let f = header_rate(false, false).await;
    let error = rate_formula(&f, "debit", r#"(money-new "USD" (steel_get_column "rate"))"#).await.unwrap_err();
    assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-ledger-lookup-source");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn accounting_amount_follows_a_lookup_date_and_reviews_the_posting() {
    for linked in [false, true] {
        let f = header_rate(linked, false).await;
        formula(&f, "invoices", "total", EUR).await;
        publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
        publish_ecb_rate(&f.pool, "2026-11-02", "USD", "2").await;
        let header = f.post("headers", vec![("issued", temporal_cell("2026-11-02"))]).await.unwrap();
        let mut data = vec![("header", link_cell(header)), ("denomination", text("USD"))];
        if linked {
            let quote = f.post("quotes", data).await.unwrap();
            data = vec![("quote", link_cell(quote))];
        }
        data.extend([
            ("name", text("INV-1")), ("tax_point_date", temporal_cell("2026-11-02")),
            ("account", text("311")), ("debit", money_cell("25", "USD")), ("amount", money_cell("25", "USD")),
        ]);
        let id = f.post("invoices", data).await.unwrap();
        assert_eq!(f.read("invoices", id, "total").await, "20.00");
        let change = temporal_cell("2026-11-03");
        let error = f.put("headers", header, vec![("issued", change.clone())]).await.unwrap_err();
        assert_eq!(error.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
            common::grpc_error::REVIEW_REQUIRED_REASON);
        assert_eq!(journal_lines(&f).await.len(), 1);
        crate::common::reviewed_update(&f.pool, common::proto::kompress::tables_data::PutTableDataRequest {
            profile_name: f.profile.clone(), table_name: "headers".into(), id: header,
            expected_revision: f.revision("headers", header).await,
            data: common::cell_input::value_writes([("issued".into(), change)]),
        }).await.unwrap();
        assert_eq!(f.read("invoices", id, "rate").await, "2");
        assert_eq!(f.read("invoices", id, "total").await, "12.50");
        assert_eq!(journal_lines(&f).await.last().unwrap().amount, crate::common::money("12.50", "EUR"));
    }
}

#[tokio::test]
async fn moving_a_link_to_the_same_date_keeps_the_saved_rate() {
    let f = Fixture::new().await;
    f.define("parents", vec![column("issued", "date")]).await;
    f.define("children", vec![
        column("parent", "link(parents)"),
        projected("issued", "parent", "issued", LinkMode::Lookup),
    ]).await;
    f.define("invoices", vec![
        column("child", "link(children)"),
        ColumnDefinition { required: true, ..projected("issued", "child", "issued", LinkMode::Lookup) },
        column("currency", "currency"),
        rate_column("currency"),
    ]).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    let first = f.post("parents", vec![("issued", temporal_cell("2026-11-02"))]).await.unwrap();
    let second = f.post("parents", vec![("issued", temporal_cell("2026-11-02"))]).await.unwrap();
    let child = f.post("children", vec![("parent", link_cell(first))]).await.unwrap();
    let id = f.post("invoices", vec![("child", link_cell(child)), ("currency", text("USD"))]).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2").await;
    f.replace_link("children", child, "parent", second, None).await;
    assert_eq!(f.read("invoices", id, "rate").await, "1.25");
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "3").await;
    f.put("parents", second, vec![("issued", temporal_cell("2026-11-03"))]).await.unwrap();
    assert_eq!(f.read("invoices", id, "rate").await, "3");
}

async fn closed_header_invoices(live_currency: bool) -> (Fixture, i64, i64, uuid::Uuid) {
    let f = header_rate(false, live_currency).await;
    let account = sqlx::query_scalar(
        "SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND number = '311'",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    f.post("fx_rules", vec![("account", link_cell(account)), ("mode", text("manual"))]).await.unwrap();
    if !live_currency {
        formula(&f, "invoices", "total", EUR).await;
    }
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    let header = f.post("headers", vec![
        ("issued", temporal_cell("2026-11-02")), ("currency", text("USD")),
    ]).await.unwrap();
    let mut id = 0;
    for side in ["debit", "credit"] {
        let mut data = vec![
            ("header", link_cell(header)), ("name", text("INV-1")),
            ("tax_point_date", temporal_cell("2026-11-02")), ("account", text("311")),
            (side, money_cell("25", "USD")), ("amount", money_cell("25", "USD")),
        ];
        if live_currency {
            data.push(("total", money_cell("20", "EUR")));
        } else {
            data.push(("denomination", text("USD")));
        }
        id = f.post("invoices", data).await.unwrap();
    }
    if live_currency {
        f.put("invoices", id, vec![
            ("rate", manual_cell(decimal_cell("1.5"))),
            ("rate date", manual_cell(temporal_cell("2026-10-29"))),
        ]).await.unwrap();
    }
    let (journal_id, period_id, actor) = sqlx::query_as(
        "SELECT b.id, b.accounting_period_id, u.id FROM journal_books b, users u
         WHERE b.schema_id = (SELECT id FROM schemas WHERE name = $1)
           AND b.journal_name = 'INV-1' AND u.username = 'superadmin'",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    server::modules::accounting::close_journal(&f.pool, common::proto::kompress::accounting::CloseJournalRequest {
        profile_name: f.profile.clone(), journal_id,
    }, actor).await.unwrap();
    close_balance_only_fixture(&f.pool, CloseAccountingPeriodRequest {
        period_id, ..Default::default()
    }, actor).await.unwrap();
    (f, id, period_id, actor)
}

#[tokio::test]
async fn reopening_with_the_same_lookup_currency_keeps_both_overrides() {
    let (f, id, period_id, actor) = closed_header_invoices(true).await;
    server::modules::accounting::reopen_accounting_period(&f.pool,
        common::proto::kompress::accounting::ReopenAccountingPeriodRequest { period_id, ..Default::default() }, actor).await.unwrap();
    let row = server::tables_data::get_table_data(&f.pool, common::proto::kompress::tables_data::GetTableDataRequest {
        profile_name: f.profile.clone(), table_name: "invoices".into(), id,
    }).await.unwrap();
    assert_eq!(row.data["rate"], "1.5");
    assert_eq!(row.data["rate date"], "2026-10-29");
    for name in ["rate", "rate date"] {
        assert!(row.value_overrides.iter().any(|entry| entry.column == name));
    }
}

#[tokio::test]
async fn reopening_with_the_same_lookup_date_keeps_the_posted_amount() {
    let (f, id, period_id, actor) = closed_header_invoices(false).await;
    let before = journal_lines(&f).await;
    assert_eq!(before.len(), 2);
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2").await;
    server::modules::accounting::reopen_accounting_period(&f.pool,
        common::proto::kompress::accounting::ReopenAccountingPeriodRequest { period_id, ..Default::default() }, actor).await.unwrap();
    assert_eq!(f.read("invoices", id, "rate").await, "1.25");
    assert_eq!(f.read("invoices", id, "total").await, "20.00");
    assert_eq!(journal_lines(&f).await, before);
}

async fn calculated_header(header: ColumnDefinition, other: ColumnDefinition) -> Fixture {
    let f = Fixture::new().await;
    let name = header.name.clone();
    f.define("headers", vec![header]).await;
    f.define("choices", vec![column("selected", "int")]).await;
    f.define("invoices", vec![
        column("choice", "link(choices)"), column("header", "link(headers)"),
        ColumnDefinition { required: true, ..projected(&name, "header", &name, LinkMode::Lookup) },
        other, rate_column("currency"),
    ]).await;
    formula(&f, "invoices", "header", r#"(steel_get_column "choice" "selected")"#).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.25").await;
    f
}

#[tokio::test]
async fn calculated_link_keeps_overrides_only_for_the_same_currency() {
    let f = calculated_header(column("currency", "currency"), ColumnDefinition {
        required: true, ..column("issued", "date")
    }).await;
    publish_ecb_rate(&f.pool, "2026-10-30", "CZK", "25").await;
    let first = f.post("headers", vec![("currency", text("USD"))]).await.unwrap();
    let second = f.post("headers", vec![("currency", text("USD"))]).await.unwrap();
    let third = f.post("headers", vec![("currency", text("CZK"))]).await.unwrap();
    let choice = f.post("choices", vec![("selected", integer(first))]).await.unwrap();
    let id = f.post("invoices", vec![
        ("choice", link_cell(choice)), ("issued", temporal_cell("2026-11-02")),
    ]).await.unwrap();
    f.put("invoices", id, vec![
        ("rate", manual_cell(decimal_cell("1.5"))),
        ("rate date", manual_cell(temporal_cell("2026-10-29"))),
    ]).await.unwrap();
    for (header, rate, date, manual) in [
        (second, "1.5", "2026-10-29", true),
        (third, "25", "2026-10-30", false),
    ] {
        f.put("choices", choice, vec![("selected", integer(header))]).await.unwrap();
        let row = server::tables_data::get_table_data(&f.pool, common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: f.profile.clone(), table_name: "invoices".into(), id,
        }).await.unwrap();
        assert_eq!(row.data["header"], header.to_string());
        assert_eq!(row.data["rate"], rate);
        assert_eq!(row.data["rate date"], date);
        for name in ["rate", "rate date"] {
            assert_eq!(row.value_overrides.iter().any(|entry| entry.column == name), manual);
        }
    }
}

#[tokio::test]
async fn calculated_link_to_the_same_date_keeps_the_saved_rate() {
    let f = calculated_header(column("issued", "date"), column("currency", "currency")).await;
    let first = f.post("headers", vec![("issued", temporal_cell("2026-11-02"))]).await.unwrap();
    let second = f.post("headers", vec![("issued", temporal_cell("2026-11-02"))]).await.unwrap();
    let choice = f.post("choices", vec![("selected", integer(first))]).await.unwrap();
    let id = f.post("invoices", vec![("choice", link_cell(choice)), ("currency", text("USD"))]).await.unwrap();
    assert_eq!(f.read("invoices", id, "rate").await, "1.25");
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "2").await;
    f.put("choices", choice, vec![("selected", integer(second))]).await.unwrap();
    assert_eq!(f.read("invoices", id, "header").await, second.to_string());
    assert_eq!(f.read("invoices", id, "rate").await, "1.25");
}

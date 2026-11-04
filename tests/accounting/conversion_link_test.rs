//! An accounting row links to the conversion behind its posted amount.

use std::collections::HashMap;

use common::proto::komp_ac::common::CellValue as Value;
use common::proto::komp_ac::common::cell_value::Kind;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::komp_ac::tables_data::{
    GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use serial_test::serial;
use server::db::DatabaseContext;
use server::modules::accounting::post_accounting_table_data_idempotent_for_timezone;
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::tables_data::{get_table_data, post_table_data, put_table_data_for_actor_timezone};
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tonic::Code;
use uuid::Uuid;

use crate::common::{
    AccountFixture, configure_accounting_dates_fixture, create_account_fixture,
    enable_profile_modules, load_display_to_physical_map, money_cell, provision_accounting,
    setup_isolated_db, test_profile_name,
};

const TABLE: &str = "invoices";
const LINK: &str = "conversion";

struct Fixture {
    pool: DatabaseContext,
    profile_name: String,
    actor: Uuid,
    indexer: Sender<IndexCommand>,
    _indexer_rx: Receiver<IndexCommand>,
}

fn text(value: &str) -> Value {
    Value { kind: Some(Kind::Text(value.to_string())) }
}

fn temporal(value: &str) -> Value {
    Value { kind: Some(Kind::Temporal(value.into())) }
}

fn accounting_table(profile_name: &str) -> PostTableDefinitionRequest {
    PostTableDefinitionRequest {
        accounting_currency: "EUR".to_string(),
        rate_source_id: "ecb".to_string(),
        foreign_currencies: vec!["CZK".to_string()],
        profile_name: profile_name.to_string(),
        table_name: TABLE.to_string(),
        columns: vec![ColumnDefinition {
            name: "accounting".to_string(),
            field_type: "accounting".to_string(),
            rounding: MoneyRounding::None.into(),
            currency: "CZK".to_string(),
            ..Default::default()
        }],
        row_display_columns: vec!["name".to_string()],
        ..Default::default()
    }
}

async fn fixture() -> Fixture {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile_name).await;
    configure_accounting_dates_fixture(&pool, &profile_name, "2026-01-01", "2027-12-31").await;
    post_table_definition(&pool, accounting_table(&profile_name))
        .await
        .expect("accounting table must be created");
    let actor = sqlx::query_scalar::<_, Uuid>(
        "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ('conversion-link-accountant', 'accountant', 'Europe/Bratislava', 'SK')
         RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let (indexer, _indexer_rx) = channel(8);
    Fixture { pool, profile_name, actor, indexer, _indexer_rx }
}

impl Fixture {
    async fn account(&self, account: &str, currency: &str) -> String {
        create_account_fixture(
            &self.pool,
            AccountFixture {
                profile_name: self.profile_name.clone(),
                account: account.to_string(),
                denomination_currency: currency.to_string(),
            },
        )
        .await
        .expect("account must be created")
        .account
    }

    fn row(&self, account: &str, debit: &str, currency: &str) -> PostTableDataRequest {
        PostTableDataRequest {
            profile_name: self.profile_name.clone(),
            table_name: TABLE.to_string(),
            data: HashMap::from([
                ("name".to_string(), text("INV-1")),
                ("tax_point_date".to_string(), temporal("2026-08-13")),
                ("account".to_string(), text(account)),
                ("debit".to_string(), money_cell(debit, currency)),
            ]),
        }
    }

    async fn post_foreign(&self, account: &str) -> (i64, i64) {
        let rate = crate::common::saved_rate_fixture(&self.pool, &self.profile_name, "2026-08-12", "CZK", "25").await;
        self.post_mode(account, "rate", None, Some(rate)).await
    }

    async fn post_mode(&self, account: &str, mode: &str, date: Option<&str>, rate: Option<i64>) -> (i64, i64) {
        let mut row = self.row(account, "2500", "CZK");
        row.data.insert("rate mode".into(), text(mode));
        if let Some(date) = date { row.data.insert("rate date".into(), temporal(date)); }
        if let Some(rate) = rate { row.data.insert("rate".into(), crate::common::link_cell(rate)); }
        let inserted = post_accounting_table_data_idempotent_for_timezone(
            &self.pool, row, self.actor, Uuid::new_v4(), &self.indexer, "Europe/Bratislava", Some("SK"),
        ).await.expect("row rate choice must post");
        (inserted.inserted_id, inserted.row_revision)
    }

    async fn link(&self, id: i64) -> String {
        get_table_data(
            &self.pool,
            GetTableDataRequest {
                profile_name: self.profile_name.clone(),
                table_name: TABLE.to_string(),
                id,
            },
        )
        .await
        .expect("row must be readable")
        .data
        .remove(LINK)
        .unwrap_or_default()
    }

    /// The conversion on the row's live primary journal line.
    async fn posted_conversion(&self, id: i64) -> Option<i64> {
        sqlx::query_scalar::<_, Option<i64>>(
            "SELECT conversion_evidence_id FROM public.journal_lines
             WHERE source_record_id = $1 AND source_component = 'primary' AND deleted = FALSE",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .expect("row must have a live primary journal line")
    }

    async fn conversion_exists(&self, id: i64) -> bool {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM public.conversions WHERE id = $1)",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .expect("conversions must be readable")
    }

    async fn current_revision(&self, id: i64) -> i64 {
        get_table_data(
            &self.pool,
            GetTableDataRequest {
                profile_name: self.profile_name.clone(),
                table_name: TABLE.to_string(),
                id,
            },
        )
        .await
        .expect("row must be readable")
        .data["row_revision"]
            .parse()
            .expect("row_revision must be a number")
    }
}

#[tokio::test]
#[serial]
async fn foreign_amount_links_to_the_conversion_of_its_journal_line() {
    let fixture = fixture().await;
    let account = fixture.account("221/CZK", "CZK").await;

    let (id, revision) = fixture.post_foreign(&account).await;

    let posted = fixture.posted_conversion(id).await.expect("CZK posts through a conversion");
    assert_eq!(fixture.link(id).await, posted.to_string());
    assert!(fixture.conversion_exists(posted).await);
    assert_eq!(revision, fixture.current_revision(id).await);
}

#[tokio::test]
#[serial]
async fn same_currency_leaves_the_link_empty() {
    let fixture = fixture().await;
    let account = fixture.account("221/EUR", "EUR").await;

    let inserted = post_table_data(
        &fixture.pool,
        fixture.row(&account, "100", "EUR"),
        &fixture.indexer,
    )
    .await
    .expect("EUR amount must post");

    assert_eq!(fixture.posted_conversion(inserted.inserted_id).await, None);
    assert_eq!(fixture.link(inserted.inserted_id).await, "");
    assert_eq!(inserted.row_revision, 1, "an empty link must not touch the row");
}

#[tokio::test]
#[serial]
async fn editing_a_converted_amount_is_refused() {
    let fixture = fixture().await;
    let account = fixture.account("221/CZK", "CZK").await;
    let (id, revision) = fixture.post_foreign(&account).await;
    let first = fixture.posted_conversion(id).await.unwrap();

    let refused = put_table_data_for_actor_timezone(
        &fixture.pool,
        PutTableDataRequest {
            profile_name: fixture.profile_name.clone(),
            table_name: TABLE.to_string(),
            id,
            data: HashMap::from([("debit".to_string(), money_cell("5000", "CZK"))]),
            expected_revision: revision,
        },
        fixture.actor,
        &fixture.indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .expect_err("written conversion inputs are final");
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(fixture.posted_conversion(id).await, Some(first));
    assert_eq!(revision, fixture.current_revision(id).await);
}

#[tokio::test]
#[serial]
async fn users_cannot_write_the_link() {
    let fixture = fixture().await;
    let account = fixture.account("221/EUR", "EUR").await;
    let mut row = fixture.row(&account, "100", "EUR");
    row.data.insert(LINK.to_string(), text("1"));

    let refused = post_table_data(&fixture.pool, row, &fixture.indexer)
        .await
        .expect_err("the link is filled by the server");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(
        refused
            .metadata()
            .get("komp-ac-message-key")
            .and_then(|key| key.to_str().ok()),
        Some("server-conversion-generated"),
    );
}

#[tokio::test]
#[serial]
async fn without_exchange_rates_there_is_no_link_column() {
    let pool = setup_isolated_db().await;
    // The shared test profile already has exchange rates on.
    let profile_name = format!("no_fx_{}", Uuid::new_v4().simple());
    enable_profile_modules(&pool, &profile_name, &["accounting"]).await;

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".to_string(),
            accounting_currency: "EUR".to_string(),
            columns: vec![ColumnDefinition {
                name: "account".to_string(),
                field_type: "account".to_string(),
                ..Default::default()
            }],
            row_display_columns: vec!["account".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("account catalogue must be created");
    let mut table = accounting_table(&profile_name);
    table.rate_source_id.clear();
    table.foreign_currencies.clear();
    table.columns[0].currency = "EUR".to_string();
    post_table_definition(&pool, table)
        .await
        .expect("accounting table must be created");

    let columns = load_display_to_physical_map(&pool, &profile_name, TABLE).await;
    assert!(columns.contains_key("debit"));
    assert!(!columns.contains_key(LINK));
}

#[tokio::test]
#[serial]
async fn accounting_rows_post_with_every_rate_mode() {
    let f = fixture().await;
    let account = f.account("221/CZK", "CZK").await;
    crate::common::published_rate_fixture(&f.pool, "2026-08-12", "CZK", "25").await;
    let usd_account = f.account("221/USD", "USD").await;
    let saved_rate = crate::common::saved_rate_fixture(&f.pool, &f.profile_name, "2026-08-11", "CZK", "20").await;
    for (mode, date, rate, used) in [
        ("none", None, None, "2026-08-12"),
        ("date", Some("2026-08-12"), None, "2026-08-12"),
        ("rate", None, Some(saved_rate), "2026-08-11"),
        ("date_and_rate", Some("2026-08-11"), Some(saved_rate), "2026-08-11"),
    ] {
        let (id, revision) = f.post_mode(&account, mode, date, rate).await;
        assert!(f.posted_conversion(id).await.is_some());
        let error = put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
            profile_name: f.profile_name.clone(), table_name: TABLE.into(), id, expected_revision: revision,
            data: HashMap::from([("account".into(), text(&usd_account)), ("debit".into(), money_cell("2500", "USD"))]),
        }, f.actor, &f.indexer, "Europe/Bratislava", Some("SK")).await.unwrap_err();
        assert_eq!(error.metadata().get("komp-ac-message-key").and_then(|key| key.to_str().ok()), Some("server-conversion-final"));
        let read = get_table_data(&f.pool, GetTableDataRequest {
            profile_name: f.profile_name.clone(), table_name: TABLE.into(), id,
        }).await.unwrap();
        assert_eq!(read.data["rate date"], used);
        let amount: rust_decimal::Decimal = sqlx::query_scalar(
            "SELECT amount FROM public.journal_lines WHERE source_record_id = $1 AND NOT deleted AND source_component = 'primary'"
        ).bind(id).fetch_one(&f.pool).await.unwrap();
        assert_eq!(amount, rust_decimal::Decimal::from(if mode == "none" || mode == "date" { 100 } else { 125 }));
        let proof = f.posted_conversion(id).await;
        let resaved = put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
            profile_name: f.profile_name.clone(), table_name: TABLE.into(), id, expected_revision: revision,
            data: HashMap::from([("debit".into(), money_cell("2500", "CZK"))]),
        }, f.actor, &f.indexer, "Europe/Bratislava", Some("SK")).await.unwrap();
        assert_eq!(f.posted_conversion(id).await, proof);
        let revision = resaved.row_revision;
        for change in [
            ("debit", money_cell("5000", "CZK")),
            ("credit", money_cell("2500", "CZK")),
            ("tax_point_date", temporal("2026-08-14")),
            ("rate mode", text(if mode == "none" { "date" } else { "none" })),
            ("rate date", temporal("2026-08-10")),
            ("rate", if rate.is_some() { Value { kind: Some(Kind::Empty(common::proto::komp_ac::common::Empty {})) } } else { crate::common::link_cell(saved_rate) }),
        ] {
            let error = put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
                profile_name: f.profile_name.clone(), table_name: TABLE.into(), id,
                data: HashMap::from([(change.0.into(), change.1)]), expected_revision: revision,
            }, f.actor, &f.indexer, "Europe/Bratislava", Some("SK")).await.unwrap_err();
            assert_eq!(error.metadata().get("komp-ac-message-key").and_then(|key| key.to_str().ok()), Some("server-conversion-final"), "{error}");
        }
    }
}

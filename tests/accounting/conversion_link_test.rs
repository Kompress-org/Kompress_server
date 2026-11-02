//! An accounting row links to the conversion behind its posted amount.

use std::collections::HashMap;

use common::proto::komp_ac::common::CellValue as Value;
use common::proto::komp_ac::common::cell_value::Kind;
use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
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

    /// Saves 2500 CZK at a manual rate; returns the row's id and revision.
    async fn post_foreign(&self, account: &str) -> (i64, i64) {
        let options = server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
            date_rule: ExchangeRateDateRule::SpecificPublicationDate as i32,
            source: ExchangeRateSource::Manual as i32,
            specific_rate_date: Some("2026-08-12".to_string()),
            manual_foreign_units: Some("25".to_string()),
            reason: "Rate stated on the invoice".to_string(),
            rate_source_id: None,
        })
        .unwrap();
        let inserted = post_accounting_table_data_idempotent_for_timezone(
            &self.pool,
            self.row(account, "2500", "CZK"),
            options,
            self.actor,
            Uuid::new_v4(),
            &self.indexer,
            "Europe/Bratislava",
            Some("SK"),
        )
        .await
        .expect("foreign amount must post at the manual rate");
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
async fn editing_the_amount_moves_the_link_and_keeps_the_old_proof() {
    let fixture = fixture().await;
    let account = fixture.account("221/CZK", "CZK").await;
    let (id, revision) = fixture.post_foreign(&account).await;
    let first = fixture.posted_conversion(id).await.unwrap();

    let updated = put_table_data_for_actor_timezone(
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
    .expect("edit must repost");

    let second = fixture.posted_conversion(id).await.unwrap();
    assert_ne!(first, second);
    assert_eq!(fixture.link(id).await, second.to_string());
    assert!(fixture.conversion_exists(first).await, "old proof must stay");
    assert_eq!(updated.row_revision, fixture.current_revision(id).await);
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

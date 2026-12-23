//! Accounting source corrections.

use common::cell_input::value_writes;
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::table_definition::{
    AccountingDefinition, ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::kompress::tables_data::{
    GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use serial_test::serial;
use server::db::DatabaseContext;
use server::modules::accounting::post_accounting_table_data_idempotent_for_timezone;
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::tables_data::{get_table_data, post_table_data, put_table_data_for_actor_timezone};
use tokio::sync::mpsc::{Receiver, Sender, channel};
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
            accounting: Some(AccountingDefinition {
                accounting_amount_column: "book amount".into(),
                ..Default::default()
            }),
            ..Default::default()
        }, ColumnDefinition {
            name: "book amount".into(), field_type: "money".into(), currency: "EUR".into(),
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
            data: value_writes([
                ("name".to_string(), text("INV-1")),
                ("tax_point_date".to_string(), temporal("2026-08-13")),
                ("account".to_string(), text(account)),
                ("debit".to_string(), money_cell(debit, currency)),
            ]),
        }
    }

    /// The conversion on the row's live primary journal line.
    async fn posted_conversion(&self, id: i64) -> Option<i64> {
        sqlx::query_scalar::<_, Option<i64>>(
            "SELECT conversion_evidence_id FROM public.journal_lines line
             WHERE schema_id = (SELECT id FROM schemas WHERE name = $2) AND source_record_id = $1 AND source_component = 'primary' AND deleted = FALSE AND reverses_line_id IS NULL
             AND NOT EXISTS (SELECT 1 FROM public.journal_lines reversal WHERE reversal.schema_id = line.schema_id AND reversal.reverses_line_id = line.id)",
        )
        .bind(id)
        .bind(&self.profile_name)
        .fetch_one(&self.pool)
        .await
        .expect("row must have a live primary journal line")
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
async fn same_currency_posts_without_conversion_evidence() {
    let fixture = fixture().await;
    let account = fixture.account("2211", "EUR").await;

    let inserted = post_table_data(
        &fixture.pool,
        fixture.row(&account, "100", "EUR"),
        &fixture.indexer,
    )
    .await
    .expect("EUR amount must post");

    assert_eq!(fixture.posted_conversion(inserted.inserted_id).await, None);
    assert_eq!(inserted.row_revision, 1);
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
#[serial(db)]
async fn source_amount_corrections_preserve_roots_and_account_balances() {
    use rust_decimal::Decimal;
    use sqlx::Row;

    let f = fixture().await;
    let debit = f.account("3111", "USD").await;
    let credit = f.account("6041", "USD").await;
    let replacement = f.account("3121", "USD").await;
    let mut ids = Vec::new();
    for (account, side) in [(&debit, "debit"), (&credit, "credit")] {
        let mut request = f.row(account, "100", "USD");
        if side == "credit" {
            request.data.remove("debit");
            request.data.insert("credit".into(), money_cell("100", "USD").into());
        }
        request.data.insert("book amount".into(), money_cell("50", "EUR").into());
        let posted = post_accounting_table_data_idempotent_for_timezone(
            &f.pool, request, f.actor, Uuid::new_v4(), &f.indexer, "Europe/Bratislava", Some("SK"),
        ).await.unwrap();
        ids.push(posted.inserted_id);
    }
    let schema: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(&f.profile_name).fetch_one(&f.pool).await.unwrap();
    let originals: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT id, source_record_id FROM public.journal_lines WHERE schema_id = $2 AND source_record_id = ANY($1) ORDER BY id",
    ).bind(&ids).bind(schema).fetch_all(&f.pool).await.unwrap();
    assert_eq!(originals.len(), 2);
    let mut previous_lines: Vec<(i64, i64)> = originals.iter().map(|line| (line.1, line.0)).collect();
    for (amount, expected, count) in [("25", 25, 6_i64), ("20", 20, 10_i64)] {
        for id in &ids {
            put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
                profile_name: f.profile_name.clone(), table_name: TABLE.into(), id: *id,
                expected_revision: f.current_revision(*id).await,
                data: value_writes([("book amount".into(), money_cell(amount, "EUR"))]),
            }, f.actor, &f.indexer, "Europe/Bratislava", Some("SK")).await.unwrap();
        }
        let lines = sqlx::query(
            "SELECT * FROM public.journal_lines WHERE schema_id = $2 AND source_record_id = ANY($1) ORDER BY id",
        ).bind(&ids).bind(schema).fetch_all(&f.pool).await.unwrap();
        assert_eq!(lines.len() as i64, count, "two appended lines per side");
        assert!(lines.iter().all(|line| !line.get::<bool, _>("deleted") && line.get::<i64, _>("row_revision") == 1));
        for line in &lines {
            if let Some(reverses) = line.get::<Option<i64>, _>("reverses_line_id") {
                let old = lines.iter().find(|old| old.get::<i64, _>("id") == reverses).unwrap();
                assert_eq!(line.get::<i64, _>("account_ref"), old.get::<i64, _>("account_ref"));
                assert_eq!(line.get::<String, _>("side"), old.get::<String, _>("side"));
                assert_eq!(line.get::<Decimal, _>("amount"), -old.get::<Decimal, _>("amount"));
                assert_eq!(line.get::<Decimal, _>("original_amount"), -old.get::<Decimal, _>("original_amount"));
            }
            if let Some(root) = line.get::<Option<i64>, _>("corrects_line_id") {
                assert!(originals.iter().any(|original| original.0 == root && original.1 == line.get::<i64, _>("source_record_id")));
            }
        }
        for (id, previous) in &mut previous_lines {
            let storno = lines.iter().find(|line| line.get::<Option<i64>, _>("reverses_line_id") == Some(*previous)).unwrap();
            assert_eq!(storno.get::<i64, _>("source_record_id"), *id);
            *previous = lines.iter().rev().find(|line| line.get::<i64, _>("source_record_id") == *id).unwrap().get("id");
        }
        for (root, id) in &originals {
            let current = lines.iter().rev().find(|line| line.get::<i64, _>("source_record_id") == *id).unwrap();
            assert_eq!(current.get::<Option<i64>, _>("corrects_line_id"), Some(*root));
            assert_eq!(current.get::<Decimal, _>("amount"), Decimal::from(expected));
        }
        let totals: (Decimal, Decimal, i64) = sqlx::query_as(
            "SELECT total_debit, total_credit, active_line_count FROM public.journal_books WHERE schema_id = $1 AND journal_name = 'INV-1'",
        ).bind(schema).fetch_one(&f.pool).await.unwrap();
        assert_eq!(totals, (Decimal::from(expected), Decimal::from(expected), 2));
    }
    let debit_id = ids[0];
    put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
        profile_name: f.profile_name.clone(), table_name: TABLE.into(), id: debit_id,
        expected_revision: f.current_revision(debit_id).await,
        data: value_writes([("account".into(), text(&replacement))]),
    }, f.actor, &f.indexer, "Europe/Bratislava", Some("SK")).await.unwrap();
    let new_original: (i64, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT id, corrects_line_id, reverses_line_id FROM public.journal_lines WHERE schema_id = $2 AND source_record_id = $1 ORDER BY id DESC LIMIT 1",
    ).bind(debit_id).bind(schema).fetch_one(&f.pool).await.unwrap();
    assert_eq!((new_original.1, new_original.2), (None, None));
    for id in &ids {
        server::tables_data::delete_table_data(&f.pool, common::proto::kompress::tables_data::DeleteTableDataRequest {
            profile_name: f.profile_name.clone(), table_name: TABLE.into(), record_id: *id,
            expected_revision: f.current_revision(*id).await,
        }, &f.indexer, None).await.unwrap();
    }
    let effective: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM public.journal_lines line WHERE schema_id = $2 AND source_record_id = ANY($1) AND NOT deleted
         AND reverses_line_id IS NULL AND NOT EXISTS (SELECT 1 FROM public.journal_lines reversal WHERE reversal.schema_id = $2 AND reversal.reverses_line_id = line.id)",
    ).bind(&ids).bind(schema).fetch_one(&f.pool).await.unwrap();
    assert_eq!(effective, 0);
    let deletion_root: i64 = sqlx::query_scalar(
        "SELECT corrects_line_id FROM public.journal_lines WHERE schema_id = $2 AND reverses_line_id = $1",
    ).bind(new_original.0).bind(schema).fetch_one(&f.pool).await.unwrap();
    assert_eq!(deletion_root, new_original.0);
    let totals: (Decimal, Decimal, i64) = sqlx::query_as(
        "SELECT total_debit, total_credit, active_line_count FROM public.journal_books WHERE schema_id = $1 AND journal_name = 'INV-1'",
    ).bind(schema).fetch_one(&f.pool).await.unwrap();
    assert_eq!(totals, (Decimal::ZERO, Decimal::ZERO, 0));

    let error = sqlx::query(
        "INSERT INTO public.journal_lines (schema_id, journal_book_id, line_number, posting_date, account_ref, side, amount, corrects_line_id, reverses_line_id)
         SELECT schema_id, journal_book_id, 1000, posting_date, account_ref, side, -amount, id, id
         FROM public.journal_lines WHERE schema_id = $2 AND id = $1",
    ).bind(originals[0].0).bind(schema).execute(&f.pool).await.unwrap_err();
    assert_eq!(error.as_database_error().and_then(|error| error.code()).as_deref(), Some("23505"));
}

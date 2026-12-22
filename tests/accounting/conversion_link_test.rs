//! An accounting row links to the conversion behind its posted amount.


use common::cell_input::value_writes;
use common::proto::kompress::common::CellValue as Value;
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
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
        }, ColumnDefinition {
            name: "description".into(),
            field_type: "text".into(),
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

    async fn post_foreign(&self, account: &str) -> (i64, i64) {
        let rate = crate::common::saved_rate_fixture(&self.pool, &self.profile_name, "2026-08-12", "CZK", "25").await;
        self.post_mode(account, "rate", None, Some(rate)).await
    }

    async fn post_mode(&self, account: &str, mode: &str, date: Option<&str>, rate: Option<i64>) -> (i64, i64) {
        let mut row = self.row(account, "2500", "CZK");
        row.data.insert("rate mode".into(), text(mode).into());
        if let Some(date) = date { row.data.insert("rate date".into(), temporal(date).into()); }
        if let Some(rate) = rate { row.data.insert("rate".into(), crate::common::link_cell(rate).into()); }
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
            "SELECT conversion_evidence_id FROM public.journal_lines line
             WHERE source_record_id = $1 AND source_component = 'primary' AND deleted = FALSE AND reverses_line_id IS NULL
             AND NOT EXISTS (SELECT 1 FROM public.journal_lines reversal WHERE reversal.reverses_line_id = line.id)",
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
    let account = fixture.account("2212", "CZK").await;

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
    let account = fixture.account("2211", "EUR").await;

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
async fn editing_a_converted_amount_appends_a_correction() {
    let fixture = fixture().await;
    let account = fixture.account("2212", "CZK").await;
    let (id, revision) = fixture.post_foreign(&account).await;
    let first = fixture.posted_conversion(id).await.unwrap();

    let updated = put_table_data_for_actor_timezone(
        &fixture.pool,
        PutTableDataRequest {
            profile_name: fixture.profile_name.clone(),
            table_name: TABLE.to_string(),
            id,
            data: value_writes([("debit".to_string(), money_cell("5000", "CZK"))]),
            expected_revision: revision,
        },
        fixture.actor,
        &fixture.indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .expect("accounting conversion inputs may be corrected");
    assert_ne!(fixture.posted_conversion(id).await, Some(first));
    assert!(fixture.conversion_exists(first).await);
    assert_eq!(updated.row_revision, fixture.current_revision(id).await);
    let lines: Vec<(rust_decimal::Decimal, Option<i64>, Option<i64>, Option<i64>)> = sqlx::query_as(
        "SELECT amount, conversion_evidence_id, corrects_line_id, reverses_line_id FROM public.journal_lines WHERE source_record_id = $1 ORDER BY id",
    ).bind(id).fetch_all(&fixture.pool).await.unwrap();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[1].0, -lines[0].0);
    assert_eq!(lines[1].1, Some(first));
    assert_eq!(lines[2].0, lines[0].0 * rust_decimal::Decimal::from(2));
}

#[tokio::test]
#[serial]
async fn users_cannot_write_the_link() {
    let fixture = fixture().await;
    let account = fixture.account("2211", "EUR").await;
    let mut row = fixture.row(&account, "100", "EUR");
    row.data.insert(LINK.to_string(), text("1").into());

    let refused = post_table_data(&fixture.pool, row, &fixture.indexer)
        .await
        .expect_err("the link is filled by the server");

    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_eq!(
        refused
            .metadata()
            .get("kompress-message-key")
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
    let account = f.account("2212", "CZK").await;
    crate::common::published_rate_fixture(&f.pool, "2026-08-12", "CZK", "25").await;
    let saved_rate = crate::common::saved_rate_fixture(&f.pool, &f.profile_name, "2026-08-11", "CZK", "20").await;
    for (mode, date, rate, used) in [
        ("none", None, None, "2026-08-12"),
        ("date", Some("2026-08-12"), None, "2026-08-12"),
        ("rate", None, Some(saved_rate), "2026-08-11"),
        ("date_and_rate", Some("2026-08-11"), Some(saved_rate), "2026-08-11"),
    ] {
        let (id, revision) = f.post_mode(&account, mode, date, rate).await;
        assert!(f.posted_conversion(id).await.is_some());
        let read = get_table_data(&f.pool, GetTableDataRequest {
            profile_name: f.profile_name.clone(), table_name: TABLE.into(), id,
        }).await.unwrap();
        assert_eq!(read.data["rate date"], used);
        let amount: rust_decimal::Decimal = sqlx::query_scalar(
            "SELECT amount FROM public.journal_lines line WHERE source_record_id = $1 AND NOT deleted AND source_component = 'primary' AND reverses_line_id IS NULL AND NOT EXISTS (SELECT 1 FROM public.journal_lines reversal WHERE reversal.reverses_line_id = line.id)"
        ).bind(id).fetch_one(&f.pool).await.unwrap();
        assert_eq!(amount, rust_decimal::Decimal::from(if mode == "none" || mode == "date" { 100 } else { 125 }));
        let proof = f.posted_conversion(id).await;
        let resaved = put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
            profile_name: f.profile_name.clone(), table_name: TABLE.into(), id, expected_revision: revision,
            data: value_writes([("debit".into(), money_cell("2500", "CZK"))]),
        }, f.actor, &f.indexer, "Europe/Bratislava", Some("SK")).await.unwrap();
        assert_eq!(f.posted_conversion(id).await, proof);
        assert_eq!(resaved.row_revision, f.current_revision(id).await);
        let changed = put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
            profile_name: f.profile_name.clone(), table_name: TABLE.into(), id,
            expected_revision: resaved.row_revision,
            data: value_writes([("debit".into(), money_cell("5000", "CZK"))]),
        }, f.actor, &f.indexer, "Europe/Bratislava", Some("SK")).await.unwrap();
        assert_ne!(f.posted_conversion(id).await, proof);
        assert_eq!(changed.row_revision, f.current_revision(id).await);
    }
}

#[tokio::test]
#[serial(db)]
async fn source_rate_corrections_preserve_roots_proofs_and_account_balances() {
    use rust_decimal::Decimal;
    use sqlx::Row;

    let f = fixture().await;
    let debit = f.account("3111", "USD").await;
    let credit = f.account("6041", "USD").await;
    let replacement = f.account("3121", "USD").await;
    let first_rate = crate::common::saved_rate_fixture(&f.pool, &f.profile_name, "2026-08-12", "USD", "2").await;
    let second_rate = crate::common::saved_rate_fixture(&f.pool, &f.profile_name, "2026-08-11", "USD", "4").await;
    let third_rate = crate::common::saved_rate_fixture(&f.pool, &f.profile_name, "2026-08-10", "USD", "5").await;
    let mut ids = Vec::new();
    for (account, side) in [(&debit, "debit"), (&credit, "credit")] {
        let mut request = f.row(account, "100", "USD");
        if side == "credit" {
            request.data.remove("debit");
            request.data.insert("credit".into(), money_cell("100", "USD").into());
        }
        request.data.insert("rate mode".into(), text("rate").into());
        request.data.insert("rate".into(), crate::common::link_cell(first_rate).into());
        let posted = post_accounting_table_data_idempotent_for_timezone(
            &f.pool, request, f.actor, Uuid::new_v4(), &f.indexer, "Europe/Bratislava", Some("SK"),
        ).await.unwrap();
        ids.push(posted.inserted_id);
    }
    let originals: Vec<(i64, i64, i64)> = sqlx::query_as(
        "SELECT id, source_record_id, conversion_evidence_id FROM public.journal_lines WHERE source_record_id = ANY($1) ORDER BY id",
    ).bind(&ids).fetch_all(&f.pool).await.unwrap();
    assert_eq!(originals.len(), 2);
    let mut previous_lines: Vec<(i64, i64)> = originals.iter().map(|line| (line.1, line.0)).collect();
    for (rate, expected, count) in [(second_rate, 25, 6_i64), (third_rate, 20, 10_i64)] {
        for id in &ids {
            crate::common::reviewed_update(&f.pool, PutTableDataRequest {
                profile_name: f.profile_name.clone(), table_name: TABLE.into(), id: *id,
                expected_revision: f.current_revision(*id).await,
                data: value_writes([("rate".into(), crate::common::link_cell(rate))]),
            }).await.unwrap();
        }
        let lines = sqlx::query(
            "SELECT * FROM public.journal_lines WHERE source_record_id = ANY($1) ORDER BY id",
        ).bind(&ids).fetch_all(&f.pool).await.unwrap();
        assert_eq!(lines.len() as i64, count, "two appended lines per side");
        assert!(lines.iter().all(|line| !line.get::<bool, _>("deleted") && line.get::<i64, _>("row_revision") == 1));
        for line in &lines {
            if let Some(reverses) = line.get::<Option<i64>, _>("reverses_line_id") {
                let old = lines.iter().find(|old| old.get::<i64, _>("id") == reverses).unwrap();
                assert_eq!(line.get::<i64, _>("account_ref"), old.get::<i64, _>("account_ref"));
                assert_eq!(line.get::<String, _>("side"), old.get::<String, _>("side"));
                assert_eq!(line.get::<Decimal, _>("amount"), -old.get::<Decimal, _>("amount"));
                assert_eq!(line.get::<Decimal, _>("original_amount"), -old.get::<Decimal, _>("original_amount"));
                assert_eq!(line.get::<i64, _>("conversion_evidence_id"), old.get::<i64, _>("conversion_evidence_id"));
                assert_eq!(line.get::<i64, _>("conversion_table_definition_id"), old.get::<i64, _>("conversion_table_definition_id"));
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
        for (root, id, proof) in &originals {
            let current = lines.iter().rev().find(|line| line.get::<i64, _>("source_record_id") == *id).unwrap();
            assert_eq!(current.get::<Option<i64>, _>("corrects_line_id"), Some(*root));
            assert_eq!(current.get::<Decimal, _>("amount"), Decimal::from(expected));
            assert_ne!(current.get::<i64, _>("conversion_evidence_id"), *proof);
            assert_eq!(f.link(*id).await, current.get::<i64, _>("conversion_evidence_id").to_string());
        }
        let totals: (Decimal, Decimal, i64) = sqlx::query_as(
            "SELECT total_debit, total_credit, active_line_count FROM public.journal_books WHERE journal_name = 'INV-1'",
        ).fetch_one(&f.pool).await.unwrap();
        assert_eq!(totals, (Decimal::from(expected), Decimal::from(expected), 2));
    }
    let debit_id = ids[0];
    put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
        profile_name: f.profile_name.clone(), table_name: TABLE.into(), id: debit_id,
        expected_revision: f.current_revision(debit_id).await,
        data: value_writes([("account".into(), text(&replacement))]),
    }, f.actor, &f.indexer, "Europe/Bratislava", Some("SK")).await.unwrap();
    let new_original: (i64, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT id, corrects_line_id, reverses_line_id FROM public.journal_lines WHERE source_record_id = $1 ORDER BY id DESC LIMIT 1",
    ).bind(debit_id).fetch_one(&f.pool).await.unwrap();
    assert_eq!((new_original.1, new_original.2), (None, None));
    for id in &ids {
        server::tables_data::delete_table_data(&f.pool, common::proto::kompress::tables_data::DeleteTableDataRequest {
            profile_name: f.profile_name.clone(), table_name: TABLE.into(), record_id: *id,
            expected_revision: f.current_revision(*id).await,
        }, &f.indexer, None).await.unwrap();
    }
    let effective: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM public.journal_lines line WHERE source_record_id = ANY($1) AND NOT deleted
         AND reverses_line_id IS NULL AND NOT EXISTS (SELECT 1 FROM public.journal_lines reversal WHERE reversal.reverses_line_id = line.id)",
    ).bind(&ids).fetch_one(&f.pool).await.unwrap();
    assert_eq!(effective, 0);
    let deletion_root: i64 = sqlx::query_scalar(
        "SELECT corrects_line_id FROM public.journal_lines WHERE reverses_line_id = $1",
    ).bind(new_original.0).fetch_one(&f.pool).await.unwrap();
    assert_eq!(deletion_root, new_original.0);
    let totals: (Decimal, Decimal, i64) = sqlx::query_as(
        "SELECT total_debit, total_credit, active_line_count FROM public.journal_books WHERE journal_name = 'INV-1'",
    ).fetch_one(&f.pool).await.unwrap();
    assert_eq!(totals, (Decimal::ZERO, Decimal::ZERO, 0));

    let error = sqlx::query(
        "INSERT INTO public.journal_lines (schema_id, journal_book_id, line_number, posting_date, account_ref, side, amount, corrects_line_id, reverses_line_id)
         SELECT schema_id, journal_book_id, 1000, posting_date, account_ref, side, -amount, id, id
         FROM public.journal_lines WHERE id = $1",
    ).bind(originals[0].0).execute(&f.pool).await.unwrap_err();
    assert_eq!(error.as_database_error().and_then(|error| error.code()).as_deref(), Some("23505"));
}

#[tokio::test]
#[serial(db)]
async fn ordinary_conversion_columns_on_accounting_sources_get_new_proofs() {
    use common::proto::kompress::tables_data::{PutTableDataConfirmedRequest, tables_data_server::TablesData};

    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile_name).await;
    configure_accounting_dates_fixture(&pool, &profile_name, "2026-01-01", "2027-12-31").await;
    let actor = sqlx::query_scalar::<_, Uuid>(
        "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ('conversion-link-accountant', 'accountant', 'Europe/Bratislava', 'SK')
         RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let (indexer, _indexer_rx) = channel(8);
    let f = Fixture { pool, profile_name, actor, indexer, _indexer_rx };
    let account = f.account("2211", "EUR").await;
    let mut definition = accounting_table(&f.profile_name);
    definition.table_name = "converted_sources".into();
    definition.columns.extend([
        ColumnDefinition { name: "Quote date".into(), field_type: "date".into(), required: true, ..Default::default() },
        ColumnDefinition {
            name: "Price".into(), field_type: "money".into(), currency: "USD".into(),
            conversion: Some(common::proto::kompress::table_definition::ConversionDefinition {
                column: String::new(), target_currency: "EUR".into(), date_column: "Quote date".into(),
            }),
            ..Default::default()
        },
    ]);
    post_table_definition(&f.pool, definition).await.unwrap();
    let first_rate = crate::common::saved_rate_fixture(&f.pool, &f.profile_name, "2026-08-12", "USD", "2").await;
    let second_rate = crate::common::saved_rate_fixture(&f.pool, &f.profile_name, "2026-08-11", "USD", "4").await;
    let mut request = f.row(&account, "100", "EUR");
    request.table_name = "converted_sources".into();
    request.data.extend(value_writes([
        ("Quote date".into(), temporal("2026-08-13")),
        ("Price".into(), money_cell("100", "USD")),
        ("Price in EUR rate mode".into(), text("rate")),
        ("Price in EUR rate".into(), crate::common::link_cell(first_rate)),
    ]));
    let posted = post_accounting_table_data_idempotent_for_timezone(
        &f.pool, request, f.actor, Uuid::new_v4(), &f.indexer, "Europe/Bratislava", Some("SK"),
    ).await.unwrap();
    let read = get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile_name.clone(), table_name: "converted_sources".into(), id: posted.inserted_id,
    }).await.unwrap();
    let first_proof: i64 = read.data["Price in EUR conversion"].parse().unwrap();
    assert_eq!(read.data["Price in EUR"], "50.00");
    let update = PutTableDataRequest {
        profile_name: f.profile_name.clone(), table_name: "converted_sources".into(), id: posted.inserted_id,
        expected_revision: posted.row_revision,
        data: value_writes([("Price in EUR rate".into(), crate::common::link_cell(second_rate))]),
    };
    let writer = crate::common::data_writer(&f.pool, &f.profile_name).await;
    let service = server::tables_data::grpc::TablesDataService {
        db_pool: f.pool.clone(), indexer_tx: f.indexer.clone(),
    };
    let request = |preview_token| {
        let mut request = tonic::Request::new(PutTableDataConfirmedRequest {
            update: Some(update.clone()),
            owner_move: Some(common::proto::kompress::tables_data::OwnerMoveReview {
                preview_token, ..Default::default()
            }),
            ..Default::default()
        });
        request.extensions_mut().insert(server::auth::jwt::Claims {
            sub: writer, exp: i64::MAX, iat: 0, epoch: 0,
        });
        request
    };
    let preview = service.preview_owner_move(request(String::new())).await.unwrap().into_inner();
    assert!(preview.changes.iter().any(|change| change.column == "Price in EUR"
        && change.after == Some(money_cell("25.00", "EUR"))));
    assert!(!preview.changes.iter().any(|change| change.column == "Price in EUR conversion"));
    let updated = service.put_table_data_confirmed(request(preview.preview_token)).await.unwrap().into_inner();
    let read = get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile_name.clone(), table_name: "converted_sources".into(), id: posted.inserted_id,
    }).await.unwrap();
    let second_proof: i64 = read.data["Price in EUR conversion"].parse().unwrap();
    assert_ne!(first_proof, second_proof);
    assert_eq!(read.data["Price in EUR"], "25.00");
    assert_eq!(read.data["Price in EUR rate date"], "2026-08-11");
    assert_eq!(read.data["row_revision"], updated.row_revision.to_string());
    assert!(f.conversion_exists(first_proof).await);
    assert!(f.conversion_exists(second_proof).await);
}

#[derive(Debug, Copy, Clone, PartialEq, sqlx::FromRow)]
struct PostedRate {
    id: i64,
    credit: bool,
    corrects_line_id: Option<i64>,
    amount: rust_decimal::Decimal,
    conversion_evidence_id: i64,
    source_units: rust_decimal::Decimal,
    observation_id: i64,
}

async fn posted_rates(f: &Fixture, id: i64) -> Vec<PostedRate> {
    let schema: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(&f.profile_name).fetch_one(&f.pool).await.unwrap();
    sqlx::query_as(
        "SELECT line.id, line.side = 'credit' AS credit, line.corrects_line_id,
                line.amount, line.conversion_evidence_id, evidence.source_units,
                (evidence.provider_evidence ->> 'official_observation_id')::BIGINT AS observation_id
         FROM journal_lines line
         JOIN conversions c ON c.schema_id = $1 AND c.id = line.conversion_evidence_id
         JOIN rate_evidence evidence ON evidence.schema_id = $1 AND evidence.id = c.metadata_id
         WHERE line.schema_id = $1 AND line.source_record_id = $2 ORDER BY line.id",
    ).bind(schema).bind(id).fetch_all(&f.pool).await.unwrap()
}

async fn corrected_publication() -> (Fixture, i64, PostedRate) {
    let f = fixture().await;
    let account = f.account("2212", "CZK").await;
    crate::common::published_rate_fixture(&f.pool, "2026-08-12", "CZK", "1.10").await;
    let (id, _) = f.post_mode(&account, "none", None, None).await;
    let before = posted_rates(&f, id).await;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].source_units, rust_decimal::Decimal::new(110, 2));
    crate::common::published_rate_fixture(&f.pool, "2026-08-12", "CZK", "1.20").await;
    crate::common::published_rate_fixture(&f.pool, "2026-08-13", "CZK", "1.25").await;
    (f, id, before[0])
}

async fn edit_after_correction(
    f: &Fixture, id: i64, edits: impl IntoIterator<Item = (&'static str, Value)>, rate_date: &str,
) -> Vec<PostedRate> {
    put_table_data_for_actor_timezone(&f.pool, PutTableDataRequest {
        profile_name: f.profile_name.clone(), table_name: TABLE.into(), id, expected_revision: f.current_revision(id).await,
        data: value_writes(edits.into_iter().map(|(column, value)| (column.into(), value))),
    }, f.actor, &f.indexer, "Europe/Bratislava", Some("SK")).await.unwrap();
    let after = posted_rates(f, id).await;
    let row = get_table_data(&f.pool, GetTableDataRequest {
        profile_name: f.profile_name.clone(), table_name: TABLE.into(), id,
    }).await.unwrap();
    assert_eq!(row.data[LINK], after.last().unwrap().conversion_evidence_id.to_string());
    assert_eq!(row.data["rate date"], rate_date);
    after
}

#[tokio::test]
#[serial]
async fn accepted_rate_description_edit_leaves_posting_untouched() {
    let (f, id, before) = corrected_publication().await;
    let after = edit_after_correction(&f, id, [("description", text("Updated"))], "2026-08-12").await;
    assert_eq!(after, [before]);
}

#[tokio::test]
#[serial]
async fn accepted_rate_amount_edit_reuses_publication() {
    let (f, id, before) = corrected_publication().await;
    let after = edit_after_correction(&f, id, [("debit", money_cell("110", "CZK"))], "2026-08-12").await;
    assert_eq!(after.len(), 3);
    assert_eq!(after[1].amount, -before.amount);
    assert_ne!(after[2].conversion_evidence_id, before.conversion_evidence_id);
    assert_eq!(after[2].amount, rust_decimal::Decimal::from(100));
    assert_eq!(after[2].source_units, before.source_units);
    assert_eq!(after[2].observation_id, before.observation_id);

    let second = edit_after_correction(&f, id, [("debit", money_cell("220", "CZK"))], "2026-08-12").await;
    assert_eq!(second.len(), 5);
    assert_eq!(second[4].amount, rust_decimal::Decimal::from(200));
    assert_eq!(second[4].observation_id, before.observation_id);
    let unchanged = edit_after_correction(&f, id, [("description", text("Updated"))], "2026-08-12").await;
    assert_eq!(unchanged, second);
}

#[tokio::test]
#[serial]
async fn accepted_rate_side_flip_keeps_publication() {
    let (f, id, before) = corrected_publication().await;
    let after = edit_after_correction(&f, id, [
        ("debit", money_cell("0", "CZK")), ("credit", money_cell("2500", "CZK")),
    ], "2026-08-12").await;
    assert_eq!(after.len(), 3);
    assert!(after[2].credit);
    assert_eq!(after[2].corrects_line_id, None);
    assert_eq!(after[2].amount, before.amount);
    assert_eq!(after[2].observation_id, before.observation_id);
}

#[tokio::test]
#[serial]
async fn accepted_rate_mode_change_takes_corrected_publication() {
    let (f, id, before) = corrected_publication().await;
    let after = edit_after_correction(&f, id, [
        ("rate mode", text("date")), ("rate date", temporal("2026-08-12")),
    ], "2026-08-12").await;
    assert_eq!(after.len(), 3);
    assert_ne!(after[2].observation_id, before.observation_id);
    assert_eq!(after[2].source_units, rust_decimal::Decimal::new(120, 2));
}

#[tokio::test]
#[serial]
async fn accepted_rate_date_edit_gets_new_publication() {
    let (f, id, _) = corrected_publication().await;
    let after = edit_after_correction(&f, id, [("tax_point_date", temporal("2026-08-14"))], "2026-08-13").await;
    assert_eq!(after.len(), 3);
    assert_eq!(after[2].amount, rust_decimal::Decimal::from(2000));
    assert_eq!(after[2].source_units, rust_decimal::Decimal::new(125, 2));
}

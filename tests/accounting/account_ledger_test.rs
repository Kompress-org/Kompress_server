use std::collections::HashMap;

use common::cell_input::value_writes;
use common::proto::kompress::accounting::{
    CorrectJournalRequest, JournalLineCorrection, JournalLineInput, JournalSide,
    PostJournalRequest, SoftDeleteJournalLineRequest,
};
use common::proto::kompress::common::{CellValue, cell_value::Kind};
use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, PostTableDataRequest, PostTableDataResponse, PutTableDataRequest,
    PutTableDataResponse,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use server::db::DatabaseContext;
use server::modules::accounting::{
    correct_journal, post_accounting_table_data_idempotent_for_timezone, post_journal,
    soft_delete_journal_line,
};
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::tables_data::{delete_table_data, put_table_data_for_actor_timezone};
use tokio::sync::mpsc::{Receiver, Sender, channel};
use uuid::Uuid;

use crate::common::{
    AccountFixture, configure_accounting_dates_fixture, create_account_fixture, money, money_cell,
    provision_accounting, setup_isolated_db, test_profile_name,
};

struct Fixture {
    pool: DatabaseContext,
    profile: String,
    actor: Uuid,
    currency: &'static str,
    indexer: Sender<IndexCommand>,
    _receiver: Receiver<IndexCommand>,
    accounts: Vec<i64>,
}

fn text(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.into())),
    }
}

impl Fixture {
    async fn new(currency: &'static str) -> Self {
        let pool = setup_isolated_db().await;
        let profile = test_profile_name(&pool).await;
        provision_accounting(&pool, &profile).await;
        configure_accounting_dates_fixture(&pool, &profile, "2026-01-01", "2027-12-31").await;
        let mut accounts = Vec::new();
        for number in ["311", "604", "312"] {
            create_account_fixture(
                &pool,
                AccountFixture {
                    profile_name: profile.clone(),
                    account: number.into(),
                    denomination_currency: currency.into(),
                },
            )
            .await
            .unwrap();
            accounts.push(sqlx::query_scalar(
                "SELECT id FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND number = $2",
            ).bind(&profile).bind(number).fetch_one(&pool).await.unwrap());
        }
        post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                accounting_currency: "EUR".into(),
                rate_source_id: "ecb".into(),
                foreign_currencies: vec!["CZK".into(), "USD".into()],
                profile_name: profile.clone(),
                table_name: "account_ledger_rows".into(),
                columns: vec![ColumnDefinition {
                    name: "accounting".into(),
                    field_type: "accounting".into(),
                    currency: currency.into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["name".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let actor = sqlx::query_scalar(
            "INSERT INTO users (username, role, timezone, phone_country)
             VALUES ('account-ledger-accountant', 'accountant', 'Europe/Bratislava', 'SK') RETURNING id",
        ).fetch_one(&pool).await.unwrap();
        let (indexer, _receiver) = channel(32);
        Self {
            pool,
            profile,
            actor,
            currency,
            indexer,
            _receiver,
            accounts,
        }
    }

    async fn post(
        &self,
        account: &str,
        side: &str,
        amount: &str,
        rate_date: Option<&str>,
    ) -> PostTableDataResponse {
        let mut data = HashMap::from([
            ("name".into(), text("LEDGER")),
            (
                "tax_point_date".into(),
                CellValue {
                    kind: Some(Kind::Temporal("2026-08-13".into())),
                },
            ),
            ("account".into(), text(account)),
            (side.into(), money_cell(amount, self.currency)),
        ]);
        if let Some(date) = rate_date {
            data.insert("rate mode".into(), text("manual"));
            data.insert("rate date".into(), CellValue { kind: Some(Kind::Temporal(date.into())) });
        }
        post_accounting_table_data_idempotent_for_timezone(
            &self.pool,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: "account_ledger_rows".into(),
                data: value_writes(data),
            },
            self.actor,
            Uuid::new_v4(),
            &self.indexer,
            "Europe/Bratislava",
            Some("SK"),
        )
        .await
        .unwrap()
    }

    async fn update(
        &self,
        row: &PostTableDataResponse,
        data: HashMap<String, CellValue>,
    ) -> PutTableDataResponse {
        put_table_data_for_actor_timezone(
            &self.pool,
            PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: "account_ledger_rows".into(),
                id: row.inserted_id,
                expected_revision: row.row_revision,
                data: value_writes(data),
            },
            self.actor,
            &self.indexer,
            "Europe/Bratislava",
            Some("SK"),
        )
        .await
        .unwrap()
    }

    async fn history(
        &self,
        account: i64,
        currency: Option<&str>,
    ) -> Vec<(i64, Option<i64>, Decimal, Decimal)> {
        let name = match currency {
            Some(currency) => format!("accounts:{account}:{currency}"),
            None => format!("accounts:{account}"),
        };
        sqlx::query_as(
            "SELECT id, corrects_entry_id, COALESCE(added_amount, 0) - COALESCE(subtracted_amount, 0), balance
             FROM public.quantity_ledger
             WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND name = $2 ORDER BY id",
        ).bind(&self.profile).bind(name).fetch_all(&self.pool).await.unwrap()
    }

    async fn assert_effective_balances(&self) {
        for account in &self.accounts {
            for currency in
                std::iter::once(None).chain((self.currency != "EUR").then_some(Some(self.currency)))
            {
                let effective: Decimal = sqlx::query_scalar(
                    "SELECT COALESCE(SUM(CASE WHEN line.side = 'debit' THEN 1 ELSE -1 END *
                         CASE WHEN $3::TEXT IS NULL THEN line.amount ELSE line.original_amount END), 0)
                     FROM public.journal_lines line
                     WHERE line.schema_id = (SELECT id FROM schemas WHERE name = $1) AND line.account_ref = $2
                       AND NOT line.deleted AND line.reverses_line_id IS NULL
                       AND NOT EXISTS (SELECT 1 FROM public.journal_lines reversal
                           WHERE reversal.schema_id = line.schema_id AND reversal.reverses_line_id = line.id)
                       AND ($3::TEXT IS NULL OR line.original_currency = $3)",
                ).bind(&self.profile).bind(account).bind(currency).fetch_one(&self.pool).await.unwrap();
                let history = self.history(*account, currency).await;
                assert_eq!(
                    history.last().map(|row| row.3).unwrap_or_default(),
                    effective
                );
            }
        }
        let invalid_sources: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM public.quantity_ledger entry
             LEFT JOIN public.journal_lines line ON line.id = entry.source_row_id AND line.schema_id = entry.schema_id
             LEFT JOIN table_definitions definition ON definition.id = entry.source_table_definition_id
             WHERE entry.schema_id = (SELECT id FROM schemas WHERE name = $1) AND entry.name LIKE 'accounts:%'
               AND (line.id IS NULL OR definition.table_name IS DISTINCT FROM 'journal_lines'
                    OR definition.schema_id IS DISTINCT FROM entry.schema_id OR entry.source_row_revision IS NULL
                    OR entry.source_script_id IS NOT NULL OR entry.source_effect_index IS NOT NULL)",
        ).bind(&self.profile).fetch_one(&self.pool).await.unwrap();
        assert_eq!(invalid_sources, 0);
        let streams: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT name FROM public.quantity_ledger
             WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND name LIKE 'accounts:%'",
        )
        .bind(&self.profile)
        .fetch_all(&self.pool)
        .await
        .unwrap();
        assert!(streams.iter().all(|name| {
            self.accounts.iter().any(|id| {
                name == &format!("accounts:{id}")
                    || name == &format!("accounts:{id}:{}", self.currency)
            })
        }));
    }
}

fn assert_history(
    history: &[(i64, Option<i64>, Decimal, Decimal)],
    changes: &[Decimal],
    balance: Decimal,
) {
    assert_eq!(history.iter().map(|row| row.2).collect::<Vec<_>>(), changes);
    assert_eq!(history[0].1, None);
    for entry in &history[1..] {
        assert_eq!(entry.1, Some(history[0].0));
    }
    assert_eq!(history.last().unwrap().3, balance);
}

#[tokio::test]
#[serial]
async fn source_posting_moves_both_account_streams() {
    let f = Fixture::new("EUR").await;
    f.post("311", "debit", "100", None).await;
    f.post("604", "credit", "100", None).await;
    assert_history(
        &f.history(f.accounts[0], None).await,
        &[dec!(100)],
        dec!(100),
    );
    assert_history(
        &f.history(f.accounts[1], None).await,
        &[dec!(-100)],
        dec!(-100),
    );
    f.assert_effective_balances().await;
}

#[tokio::test]
#[serial]
async fn source_amount_corrections_keep_the_original_ledger_root() {
    let f = Fixture::new("EUR").await;
    let mut row = f.post("311", "debit", "100", None).await;
    let updated = f
        .update(
            &row,
            HashMap::from([("debit".into(), money_cell("150", "EUR"))]),
        )
        .await;
    row.row_revision = updated.row_revision;
    f.assert_effective_balances().await;
    f.update(
        &row,
        HashMap::from([("debit".into(), money_cell("80", "EUR"))]),
    )
    .await;
    assert_history(
        &f.history(f.accounts[0], None).await,
        &[dec!(100), dec!(-100), dec!(150), dec!(-150), dec!(80)],
        dec!(80),
    );
    f.assert_effective_balances().await;
}

#[tokio::test]
#[serial]
async fn source_account_correction_starts_a_new_stream_root() {
    let f = Fixture::new("EUR").await;
    let row = f.post("311", "debit", "100", None).await;
    f.update(&row, HashMap::from([("account".into(), text("312"))]))
        .await;
    assert_history(
        &f.history(f.accounts[0], None).await,
        &[dec!(100), dec!(-100)],
        dec!(0),
    );
    assert_history(
        &f.history(f.accounts[2], None).await,
        &[dec!(100)],
        dec!(100),
    );
    f.assert_effective_balances().await;
}

#[tokio::test]
#[serial(db)]
async fn foreign_source_rate_correction_records_both_currency_streams() {
    let f = Fixture::new("CZK").await;
    crate::common::saved_rate_fixture(&f.pool, &f.profile, "2026-08-12", "CZK", "25").await;
    crate::common::saved_rate_fixture(&f.pool, &f.profile, "2026-08-11", "CZK", "20").await;
    let row = f.post("311", "debit", "2500", Some("2026-08-12")).await;
    assert_history(
        &f.history(f.accounts[0], None).await,
        &[dec!(100)],
        dec!(100),
    );
    assert_history(
        &f.history(f.accounts[0], Some("CZK")).await,
        &[dec!(2500)],
        dec!(2500),
    );
    f.assert_effective_balances().await;
    crate::common::reviewed_update(&f.pool, PutTableDataRequest {
        profile_name: f.profile.clone(),
        table_name: "account_ledger_rows".into(),
        id: row.inserted_id,
        expected_revision: row.row_revision,
        data: value_writes([("rate date".into(), CellValue { kind: Some(Kind::Temporal("2026-08-11".into())) })]),
    }).await.unwrap();
    assert_history(
        &f.history(f.accounts[0], None).await,
        &[dec!(100), dec!(-100), dec!(125)],
        dec!(125),
    );
    assert_history(
        &f.history(f.accounts[0], Some("CZK")).await,
        &[dec!(2500), dec!(-2500), dec!(2500)],
        dec!(2500),
    );
    f.assert_effective_balances().await;
}

fn manual_line(side: JournalSide, account: &str, amount: &str) -> JournalLineInput {
    JournalLineInput {
        side: side.into(),
        account: account.into(),
        amount: money(amount, "EUR"),
        description: String::new(),
        conversion_options: None,
    }
}

#[tokio::test]
#[serial]
async fn manual_soft_delete_corrects_the_removed_lines_entry() {
    let f = Fixture::new("EUR").await;
    let journal = post_journal(
        &f.pool,
        PostJournalRequest {
            profile_name: f.profile.clone(),
            journal_name: "MANUAL".into(),
            currency: "EUR".into(),
            accounting_date: "2026-08-13".into(),
            lines: vec![manual_line(JournalSide::Credit, "604", "100")],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    f.assert_effective_balances().await;
    soft_delete_journal_line(
        &f.pool,
        SoftDeleteJournalLineRequest {
            profile_name: f.profile.clone(),
            journal_id: journal.id,
            journal_line_id: journal.lines[0].id,
        },
    )
    .await
    .unwrap();
    assert_history(
        &f.history(f.accounts[1], None).await,
        &[dec!(-100), dec!(100)],
        dec!(0),
    );
    f.assert_effective_balances().await;
}

#[tokio::test]
#[serial]
async fn manual_correction_records_removal_before_replacement() {
    let f = Fixture::new("EUR").await;
    let journal = post_journal(
        &f.pool,
        PostJournalRequest {
            profile_name: f.profile.clone(),
            journal_name: "MANUAL".into(),
            currency: "EUR".into(),
            accounting_date: "2026-08-13".into(),
            lines: vec![manual_line(JournalSide::Debit, "311", "100")],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    correct_journal(
        &f.pool,
        CorrectJournalRequest {
            profile_name: f.profile.clone(),
            journal_id: journal.id,
            tax_point_date: "2026-08-13".into(),
            corrections: vec![JournalLineCorrection {
                journal_line_id: journal.lines[0].id,
                replacement: Some(manual_line(JournalSide::Debit, "311", "150")),
                currency: "EUR".into(),
                correction_reason: "amount correction".into(),
            }],
        },
        f.actor,
    )
    .await
    .unwrap();
    let history = f.history(f.accounts[0], None).await;
    assert_eq!(history.len(), 3);
    assert_eq!(history[1].1, Some(history[0].0));
    assert_eq!(history[2].1, None);
    assert_eq!(
        history.iter().map(|row| row.2).collect::<Vec<_>>(),
        vec![dec!(100), dec!(-100), dec!(150)]
    );
    f.assert_effective_balances().await;
}

#[tokio::test]
#[serial]
async fn source_delete_appends_a_storno_correcting_the_root() {
    let f = Fixture::new("EUR").await;
    let row = f.post("311", "debit", "100", None).await;
    delete_table_data(
        &f.pool,
        DeleteTableDataRequest {
            profile_name: f.profile.clone(),
            table_name: "account_ledger_rows".into(),
            record_id: row.inserted_id,
            expected_revision: row.row_revision,
        },
        &f.indexer,
        Some(f.actor),
    )
    .await
    .unwrap();
    assert_history(
        &f.history(f.accounts[0], None).await,
        &[dec!(100), dec!(-100)],
        dec!(0),
    );
    f.assert_effective_balances().await;
}

#[tokio::test]
#[serial]
async fn chart_fields_depending_on_postings_are_locked() {
    use common::proto::kompress::table_definition::AddTableColumnsRequest;

    let f = Fixture::new("EUR").await;
    server::table_definition::add_table_columns(
        &f.pool,
        AddTableColumnsRequest {
            profile_name: f.profile.clone(),
            table_name: "chart_of_accounts".into(),
            columns: vec![
                ColumnDefinition {
                    name: "APNV".into(),
                    field_type: "account_statement_class".into(),
                    ..Default::default()
                },
                ColumnDefinition {
                    name: "Account name".into(),
                    field_type: "text".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let account_column: String = sqlx::query_scalar(
        "SELECT column_definition.physical_name FROM profile_account_definitions catalogue
         JOIN table_definition_columns column_definition ON column_definition.id = catalogue.account_column_id
         WHERE catalogue.schema_id = (SELECT id FROM schemas WHERE name = $1)",
    ).bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    let load_sql = format!(
        "SELECT id, row_revision FROM \"{}\".chart_of_accounts WHERE \"{}\" = $1 AND NOT deleted",
        f.profile, account_column,
    );
    let update = |id, revision, column: &str, value: &str| {
        put_table_data_for_actor_timezone(
            &f.pool,
            PutTableDataRequest {
                profile_name: f.profile.clone(),
                table_name: "chart_of_accounts".into(),
                id,
                expected_revision: revision,
                data: value_writes([(column.into(), text(value))]),
            },
            f.actor,
            &f.indexer,
            "Europe/Bratislava",
            Some("SK"),
        )
    };
    let (id, revision): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(load_sql.clone()))
        .bind(f.accounts[0]).fetch_one(&f.pool).await.unwrap();
    let revision = update(id, revision, "APNV", "A").await.unwrap().row_revision;
    f.post("311", "debit", "100", None).await;
    for (column, value) in [("Account currency", "CZK"), ("APNV", "P")] {
        let error = update(id, revision, column, value).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.metadata().get("kompress-message-key").unwrap(),
            "server-7f934dab6021"
        );
    }
    let revision = update(id, revision, "APNV", "A").await.unwrap().row_revision;
    update(id, revision, "Account name", "Renamed posted account").await.unwrap();

    let (id, revision): (i64, i64) = sqlx::query_as(sqlx::AssertSqlSafe(load_sql))
        .bind(f.accounts[2]).fetch_one(&f.pool).await.unwrap();
    let revision = update(id, revision, "APNV", "N").await.unwrap().row_revision;
    update(id, revision, "Account currency", "CZK").await.unwrap();
    let currency: String = sqlx::query_scalar(
        "SELECT denomination_currency FROM public.ledger_accounts WHERE id = $1",
    ).bind(f.accounts[2]).fetch_one(&f.pool).await.unwrap();
    assert_eq!(currency, "CZK");
}

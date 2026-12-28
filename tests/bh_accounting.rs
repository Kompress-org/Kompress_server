#[path = "common/mod.rs"]
#[allow(dead_code)]
mod common;

// Bug hunt, double-entry accounting. A test that carries `BUG` in its comment
// asserts the correct behaviour and fails while the bug exists. A test that
// carries `GUARD` passes today and protects behaviour that already works.

use std::str::FromStr;

use ::common::proto::kompress::accounting::{
    AccountingPeriod, AccountingPeriodType, ApproveProfileRequest, CloseAccountingPeriodRequest,
    CloseJournalRequest, ConfigureAccountingPeriodRequest, CorrectJournalRequest,
    GetJournalRequest, Journal, JournalLineCorrection, JournalLineInput, JournalSide,
    ListPeriodBalancesRequest, PostJournalRequest, ReopenAccountingPeriodRequest,
    SoftDeleteJournalLineRequest,
};
use ::common::proto::kompress::common::{CellValue, Money, cell_value::Kind};
use ::common::proto::kompress::table_definition::{
    AccountingDefinition, ColumnDefinition, ExchangeRateDefinition, MoneyRounding,
    PostTableDefinitionRequest,
};
use ::common::proto::kompress::table_script::PostTableScriptRequest;
use ::common::proto::kompress::tables_data::{
    PostTableDataRequest, PostTableDataResponse, PutTableDataRequest,
};
use rust_decimal::Decimal;
use server::db::DatabaseContext;
use server::modules::accounting::{
    approve_profile, close_journal, configure_accounting_period, correct_journal, get_journal,
    list_period_balances, post_journal_for_actor, reopen_accounting_period,
    soft_delete_journal_line,
};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::common::{
    AccountFixture, close_balance_only_fixture, create_account_fixture, enable_profile_modules,
    integer_cell, link_cell, money, money_cell, official_rate_options, provision_accounting,
    publish_ecb_rate, setup_isolated_db, temporal_cell, test_profile_name,
};

fn text(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn decimal(value: &str) -> Decimal {
    Decimal::from_str(value).expect("a money amount must be a decimal number")
}

fn amount(value: &Option<Money>) -> Decimal {
    decimal(&value.as_ref().expect("the amount must be present").amount)
}

/// Lines as `debit 311 70.00 CZK = 2.33 EUR`, for failure messages.
fn describe(journal: &Journal) -> String {
    let money = |value: &Option<Money>| {
        value
            .as_ref()
            .map(|money| format!("{} {}", money.amount, money.currency))
    };
    journal
        .lines
        .iter()
        .map(|line| {
            let side = if line.side == i32::from(JournalSide::Debit) {
                "debit"
            } else {
                "credit"
            };
            let booked = money(&line.amount).unwrap_or_default();
            match money(&line.original) {
                Some(original) => format!("{side} {} {original} = {booked}", line.account),
                None => format!("{side} {} {booked}", line.account),
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// EUR books with ECB rates for CZK, accounting and manual transfers between years.
async fn provision(pool: &DatabaseContext, profile: &str, create: bool) {
    let mut tx = pool.begin().await.expect("setup: transaction must start");
    if create {
        sqlx::query(sqlx::AssertSqlSafe(format!(r#"CREATE SCHEMA "{profile}""#)))
            .execute(&mut *tx)
            .await
            .expect("setup: physical profile schema must be created");
    }
    let schema_id: i64 = sqlx::query_scalar(
        "INSERT INTO schemas (name, accounting_currency) VALUES ($1, 'EUR')
         ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
         RETURNING id",
    )
    .bind(profile)
    .fetch_one(&mut *tx)
    .await
    .expect("setup: profile must exist");
    sqlx::query(
        "INSERT INTO rate_sources (schema_id, foreign_currency, source_id, is_default)
         VALUES ($1, 'CZK', 'ecb', TRUE), ($1, 'USD', 'ecb', TRUE)
         ON CONFLICT DO NOTHING",
    )
    .bind(schema_id)
    .execute(&mut *tx)
    .await
    .expect("setup: currency sources must exist");
    sqlx::query(
        "INSERT INTO exchange_rate_coverage (
             source_id, accounting_currency, foreign_currency, status,
             verified_from_date, verified_through_date, completed_at)
         VALUES ('ecb', 'EUR', 'CZK', 'complete', DATE '1999-01-04', DATE '9999-12-31', CURRENT_TIMESTAMP),
                ('ecb', 'EUR', 'USD', 'complete', DATE '1999-01-04', DATE '9999-12-31', CURRENT_TIMESTAMP)
         ON CONFLICT DO NOTHING",
    )
    .execute(&mut *tx)
    .await
    .expect("setup: rate coverage must exist");
    tx.commit().await.expect("setup: profile must commit");
    provision_accounting(pool, profile).await;
    enable_profile_modules(pool, profile, &["carry_manual"]).await;
}

async fn accountant(pool: &DatabaseContext) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ('bh-accountant', 'accountant', 'Europe/Bratislava', 'SK') RETURNING id",
    )
    .fetch_one(pool)
    .await
    .expect("setup: accountant must be created")
}

/// A year without a configured previous year.
async fn year(pool: &DatabaseContext, profile: &str, start: &str) -> i64 {
    configure_accounting_period(
        pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile.to_string(),
            period_start: start.to_string(),
            period_type: AccountingPeriodType::Year.into(),
            ..Default::default()
        },
    )
    .await
    .expect("setup: the year must be configured")
    .id
}

async fn accounts(pool: &DatabaseContext, profile: &str, currency: &str, numbers: &[&str]) {
    for number in numbers {
        create_account_fixture(
            pool,
            AccountFixture {
                profile_name: profile.to_string(),
                account: number.to_string(),
                denomination_currency: currency.to_string(),
            },
        )
        .await
        .expect("setup: account must be created");
    }
}

/// The running balance of an account, debit positive.
async fn account_balance(pool: &DatabaseContext, profile: &str, number: &str) -> Decimal {
    let account = account_id(pool, profile, number).await;
    sqlx::query_scalar(
        "SELECT COALESCE(SUM(COALESCE(added_amount, 0) - COALESCE(subtracted_amount, 0)), 0)
         FROM quantity_ledger
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND name = $2",
    )
    .bind(profile)
    .bind(format!("accounts:{account}"))
    .fetch_one(pool)
    .await
    .expect("the account balance must be readable")
}

async fn account_id(pool: &DatabaseContext, profile: &str, number: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT id FROM ledger_accounts
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND number = $2 AND deleted = FALSE",
    )
    .bind(profile)
    .bind(number)
    .fetch_one(pool)
    .await
    .expect("the account must exist")
}

async fn save(
    pool: &DatabaseContext,
    profile: &str,
    actor: Uuid,
    table: &str,
    data: Vec<(&str, CellValue)>,
) -> Result<PostTableDataResponse, Status> {
    let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
    server::tables_data::post_table_data_idempotent_for_timezone(
        pool,
        PostTableDataRequest {
            profile_name: profile.to_string(),
            table_name: table.to_string(),
            data: data
                .into_iter()
                .map(|(name, value)| (name.to_string(), value.into()))
                .collect(),
        },
        actor,
        Uuid::new_v4(),
        &indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
}

/// A typed journal line. A foreign one is converted at the official rate.
fn typed_line(side: JournalSide, account: &str, value: &str, currency: &str) -> JournalLineInput {
    JournalLineInput {
        side: side.into(),
        account: account.to_string(),
        amount: money(value, currency),
        description: String::new(),
        conversion_options: (currency != "EUR").then(official_rate_options),
    }
}

async fn post(
    pool: &DatabaseContext,
    profile: &str,
    actor: Uuid,
    name: &str,
    currency: &str,
    lines: Vec<JournalLineInput>,
) -> Journal {
    post_journal_for_actor(
        pool,
        PostJournalRequest {
            profile_name: profile.to_string(),
            journal_id: None,
            currency: currency.to_string(),
            description: String::new(),
            lines,
            journal_name: name.to_string(),
            accounting_date: "2026-01-15".to_string(),
        },
        actor,
    )
    .await
    .expect("setup: the journal must post")
}

async fn close(
    pool: &DatabaseContext,
    profile: &str,
    journal_id: i64,
    actor: Uuid,
) -> Result<Journal, Status> {
    close_journal(
        pool,
        CloseJournalRequest {
            profile_name: profile.to_string(),
            journal_id,
        },
        actor,
    )
    .await
}

async fn delete_line(
    pool: &DatabaseContext,
    profile: &str,
    journal_id: i64,
    journal_line_id: i64,
) -> Result<Journal, Status> {
    soft_delete_journal_line(
        pool,
        SoftDeleteJournalLineRequest {
            profile_name: profile.to_string(),
            journal_id,
            journal_line_id,
        },
    )
    .await
}

// ---------------------------------------------------------------------------
// Finding: manual_carry_reopen_mutates_closed_target
// ---------------------------------------------------------------------------

/// Two years of one company. 2027 takes its opening from 2026 through a manual
/// transfer that names 2026 itself. 2027 has no configured previous year.
struct LinkedYears {
    pool: DatabaseContext,
    source: i64,
    target: i64,
    target_profile: String,
    actor: Uuid,
}

/// What the live books of 2027 hold.
#[derive(Debug, PartialEq)]
struct Books {
    journals: i64,
    balance_311: Decimal,
}

impl LinkedYears {
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let source_profile = test_profile_name(&pool).await;
        let target_profile = format!("{source_profile}_next");
        provision(&pool, &source_profile, false).await;
        provision(&pool, &target_profile, true).await;
        let actor = accountant(&pool).await;

        let source = year(&pool, &source_profile, "2026-01-01").await;
        accounts(&pool, &source_profile, "EUR", &["311", "602"]).await;
        let sale = post(
            &pool,
            &source_profile,
            actor,
            "SALE",
            "EUR",
            vec![
                typed_line(JournalSide::Debit, "311", "300", "EUR"),
                typed_line(JournalSide::Credit, "602", "300", "EUR"),
            ],
        )
        .await;
        close(&pool, &source_profile, sale.id, actor)
            .await
            .expect("setup: the 2026 journal must close");

        let target = year(&pool, &target_profile, "2027-01-01").await;
        accounts(&pool, &target_profile, "EUR", &["311", "602"]).await;
        let transfer = save(
            &pool,
            &target_profile,
            actor,
            "carryovers",
            vec![("source_period_id", integer_cell(source))],
        )
        .await
        .expect("setup: a transfer that names 2026 must save")
        .inserted_id;
        for number in ["311", "602"] {
            let account = account_id(&pool, &target_profile, number).await;
            let line = save(
                &pool,
                &target_profile,
                actor,
                "carryover_lines",
                vec![
                    ("transfer_id", link_cell(transfer)),
                    ("target_account", link_cell(account)),
                    ("kind", text("query")),
                    ("group_by", text("total")),
                    ("when_sign", text("any")),
                    ("target_mode", text("fixed")),
                    ("take", text("all")),
                ],
            )
            .await
            .expect("setup: a transfer line must save")
            .inserted_id;
            save(
                &pool,
                &target_profile,
                actor,
                "carryover_conditions",
                vec![
                    ("line_id", link_cell(line)),
                    ("attribute", text("account")),
                    ("operator", text("under")),
                    ("value", text(number)),
                ],
            )
            .await
            .expect("setup: a transfer condition must save");
        }

        let link: (Option<i64>, Option<i64>) = sqlx::query_as(
            "SELECT period.previous_period_id, transfer.source_period_id
             FROM periods period
             JOIN carryovers transfer ON transfer.schema_id = period.schema_id AND transfer.deleted = FALSE
             WHERE period.id = $1",
        )
        .bind(target)
        .fetch_one(&pool)
        .await
        .expect("setup: the link between the years must be readable");
        assert_eq!(
            link,
            (None, Some(source)),
            "setup: 2027 must read 2026 through the transfer only"
        );
        Self {
            pool,
            source,
            target,
            target_profile,
            actor,
        }
    }

    async fn close_year(&self, period_id: i64) -> Result<AccountingPeriod, Status> {
        close_balance_only_fixture(
            &self.pool,
            CloseAccountingPeriodRequest {
                period_id,
                revaluation_preview: String::new(),
            },
            self.actor,
        )
        .await
    }

    async fn books(&self) -> Books {
        let journals = sqlx::query_scalar(
            "SELECT COUNT(*) FROM journal_books WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)",
        )
        .bind(&self.target_profile)
        .fetch_one(&self.pool)
        .await
        .expect("the 2027 journals must be readable");
        let balance_311 = account_balance(&self.pool, &self.target_profile, "311").await;
        Books {
            journals,
            balance_311,
        }
    }

    /// The closing balance of account 311 in the closed report of 2027.
    async fn reported_311(&self) -> Decimal {
        let report = list_period_balances(
            &self.pool,
            ListPeriodBalancesRequest {
                period_id: self.target,
                preview_revaluation: false,
            },
        )
        .await
        .expect("the closed report of 2027 must be readable");
        let row = report
            .balances
            .iter()
            .find(|row| row.account == "311")
            .expect("the closed report of 2027 must hold account 311");
        amount(&row.closing_balance)
    }

    /// Reopens 2026 while 2027 is `state` and expects a refusal that leaves
    /// the books of 2027 alone.
    async fn assert_reopening_2026_is_refused(&self, state: &str) {
        let before = self.books().await;
        let reported = self.reported_311().await;
        assert_eq!(
            (before.balance_311, reported),
            (decimal("300"), decimal("300")),
            "setup: 2027 must open with 300 EUR on account 311 in its books and in its report"
        );

        let reopened = reopen_accounting_period(
            &self.pool,
            ReopenAccountingPeriodRequest {
                period_id: self.source,
                ..Default::default()
            },
            self.actor,
        )
        .await;

        let after = self.books().await;
        let reported = self.reported_311().await;
        let Err(error) = reopened else {
            panic!(
                "reopening 2026 must be refused while 2027 is {state}, but it was accepted. \
                 Books of 2027 before: {before:?}, after: {after:?}. \
                 The report of 2027 still says {reported} EUR on account 311"
            );
        };
        assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
        assert_eq!(
            after, before,
            "a refused reopen must not change the books of 2027"
        );
    }
}

// BUG manual_carry_reopen_mutates_closed_target
#[tokio::test]
#[serial_test::serial(db)]
async fn reopening_a_year_is_refused_while_a_manually_linked_year_is_closed() {
    let years = LinkedYears::new().await;
    years
        .close_year(years.source)
        .await
        .expect("setup: 2026 must close");
    years
        .close_year(years.target)
        .await
        .expect("setup: 2027 must close");
    years.assert_reopening_2026_is_refused("closed").await;
}

// BUG manual_carry_reopen_mutates_closed_target
#[tokio::test]
#[serial_test::serial(db)]
async fn reopening_a_year_is_refused_while_a_manually_linked_year_is_approved() {
    let years = LinkedYears::new().await;
    years
        .close_year(years.source)
        .await
        .expect("setup: 2026 must close");
    years
        .close_year(years.target)
        .await
        .expect("setup: 2027 must close");
    let approval = approve_profile(
        &years.pool,
        ApproveProfileRequest {
            profile_name: years.target_profile.clone(),
        },
        years.actor,
    )
    .await
    .expect("setup: 2027 must be approved");
    assert!(approval.approved, "setup: 2027 must be approved");
    years.assert_reopening_2026_is_refused("approved").await;
}

// BUG manual_carry_reopen_mutates_closed_target, same cause from the other side
#[tokio::test]
#[serial_test::serial(db)]
async fn closing_a_year_does_not_post_into_a_closed_manually_linked_year() {
    let years = LinkedYears::new().await;
    if let Err(error) = years.close_year(years.target).await {
        // Also correct: 2027 waits for 2026. Then nothing else may be in the way.
        assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
        years
            .close_year(years.source)
            .await
            .expect("2026 must close first");
        years
            .close_year(years.target)
            .await
            .expect("2027 must close after 2026");
        return;
    }
    let before = years.books().await;
    let reported = years.reported_311().await;
    assert_eq!(
        (before.balance_311, reported),
        (decimal("0"), decimal("0")),
        "setup: 2027 closed before 2026, so nothing was carried into it"
    );

    let closed = years.close_year(years.source).await;

    let after = years.books().await;
    let reported = years.reported_311().await;
    assert_eq!(
        after,
        before,
        "closing 2026 (accepted: {}) must not change the closed books of 2027. \
         The report of 2027 still says {reported} EUR on account 311",
        closed.is_ok()
    );
}

// ---------------------------------------------------------------------------
// Finding: soft_delete_corrected_journal_lines
// ---------------------------------------------------------------------------

/// Records in an accounting table with one exchange rate per record. The EUR
/// amount is calculated on the record and copied into the journal.
struct Records {
    pool: DatabaseContext,
    profile: String,
    actor: Uuid,
}

impl Records {
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let profile = test_profile_name(&pool).await;
        provision(&pool, &profile, false).await;
        let actor = accountant(&pool).await;
        year(&pool, &profile, "2026-01-01").await;
        let column = |name: &str, field_type: &str| ColumnDefinition {
            name: name.to_string(),
            field_type: field_type.to_string(),
            ..Default::default()
        };
        server::table_definition::post_table_definition(
            &pool,
            PostTableDefinitionRequest {
                profile_name: profile.clone(),
                table_name: "documents".to_string(),
                columns: vec![
                    ColumnDefinition {
                        required: true,
                        ..column("issued", "date")
                    },
                    column("denomination", "currency"),
                    ColumnDefinition {
                        currency: "CZK".to_string(),
                        ..column("foreign_amount", "money")
                    },
                    ColumnDefinition {
                        currency: "EUR".to_string(),
                        rounding: MoneyRounding::HalfUp.into(),
                        ..column("book_amount", "money")
                    },
                    ColumnDefinition {
                        accounting: Some(AccountingDefinition {
                            tax_point_date_column: "issued".to_string(),
                            accounting_amount_column: "book_amount".to_string(),
                            ..Default::default()
                        }),
                        ..column("accounting", "accounting")
                    },
                    ColumnDefinition {
                        exchange_rate: Some(ExchangeRateDefinition {
                            currency_column: "denomination".to_string(),
                            basis_date_column: "issued".to_string(),
                        }),
                        ..column("exchange_rate", "exchange_rate")
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .expect("setup: the accounting table must be created");
        let table_definition_id: i64 = sqlx::query_scalar(
            "SELECT id FROM table_definitions
             WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND table_name = 'documents'",
        )
        .bind(&profile)
        .fetch_one(&pool)
        .await
        .expect("setup: the accounting table must exist");
        server::table_script::post_table_script(
            &pool,
            PostTableScriptRequest {
                table_definition_id,
                target_column: "book_amount".to_string(),
                script: r#"(money-new "EUR" (decimal-div (money-amount (steel_get_column "foreign_amount") "CZK") (steel_get_column "rate")))"#.to_string(),
                enforcement: ::common::blueprint::ScriptEnforcement::Strict.to_proto(),
                ..Default::default()
            },
        )
        .await
        .expect("setup: the EUR amount must be calculated from the CZK amount and the rate");
        publish_ecb_rate(&pool, "2026-10-30", "CZK", "30").await;
        Self {
            pool,
            profile,
            actor,
        }
    }

    /// One record of document FX-1. Its account decides the currency.
    async fn record(
        &self,
        side: &str,
        account: &str,
        value: &str,
        currency: &str,
    ) -> PostTableDataResponse {
        // An EUR record posts its own amount, its CZK amount is not used.
        let foreign = if currency == "CZK" { value } else { "0" };
        save(
            &self.pool,
            &self.profile,
            self.actor,
            "documents",
            vec![
                ("name", text("FX-1")),
                ("issued", temporal_cell("2026-11-02")),
                ("account", text(account)),
                ("denomination", text(currency)),
                (side, money_cell(value, currency)),
                ("foreign_amount", money_cell(foreign, "CZK")),
            ],
        )
        .await
        .expect("setup: the record must save")
    }

    async fn journal(&self) -> Journal {
        let journal_id: i64 = sqlx::query_scalar(
            "SELECT id FROM journal_books
             WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND journal_name = 'FX-1'",
        )
        .bind(&self.profile)
        .fetch_one(&self.pool)
        .await
        .expect("setup: the records must have posted document FX-1");
        journal(&self.pool, &self.profile, journal_id).await
    }

    /// An invoice total of 70 CZK and its two parts of 35 CZK, one record each.
    async fn total_and_parts(&self) -> Journal {
        accounts(&self.pool, &self.profile, "CZK", &["311", "602", "604"]).await;
        self.record("debit", "311", "70", "CZK").await;
        self.record("credit", "602", "35", "CZK").await;
        self.record("credit", "604", "35", "CZK").await;
        let journal = self.journal().await;
        assert_balanced_original(&journal, 3);
        journal
    }
}

async fn journal(pool: &DatabaseContext, profile: &str, journal_id: i64) -> Journal {
    get_journal(
        pool,
        GetJournalRequest {
            profile_name: profile.to_string(),
            journal_id,
            include_deleted: false,
        },
    )
    .await
    .expect("the journal must be readable")
}

// GUARD the reproduction in the November note, refused since 17822d5f
#[tokio::test]
#[serial_test::serial(db)]
async fn deleting_the_reversal_of_an_edited_record_is_refused() {
    let records = Records::new().await;
    accounts(&records.pool, &records.profile, "EUR", &["211"]).await;
    let saved = records.record("debit", "211", "100", "EUR").await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
    server::tables_data::put_table_data_for_actor_timezone(
        &records.pool,
        PutTableDataRequest {
            profile_name: records.profile.clone(),
            table_name: "documents".to_string(),
            id: saved.inserted_id,
            expected_revision: saved.row_revision,
            data: ::common::cell_input::value_writes([(
                "debit".to_string(),
                money_cell("150", "EUR"),
            )]),
        },
        records.actor,
        &indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .expect("setup: the record must change from 100 to 150 EUR");
    let before = records.journal().await;
    assert_eq!(
        amount(&before.total_debit),
        decimal("150"),
        "setup: {}",
        describe(&before)
    );
    let (reversal, reversed): (i64, Decimal) = sqlx::query_as(
        "SELECT id, amount FROM journal_lines
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND journal_book_id = $2
           AND reverses_line_id IS NOT NULL",
    )
    .bind(&records.profile)
    .bind(before.id)
    .fetch_one(&records.pool)
    .await
    .expect("setup: the edit must append one reversal line");
    assert_eq!(
        reversed,
        decimal("-100"),
        "setup: the reversal must be -100 EUR"
    );

    let deleted = delete_line(&records.pool, &records.profile, before.id, reversal).await;

    let after = records.journal().await;
    let balance = account_balance(&records.pool, &records.profile, "211").await;
    assert_eq!(
        deleted.err().map(|error| error.code()),
        Some(Code::FailedPrecondition),
        "deleting the reversal must be refused. Lines now: {}",
        describe(&after)
    );
    assert_eq!(
        (amount(&after.total_debit), balance),
        (decimal("150"), decimal("150")),
        "journal total and account balance must both stay at 150 EUR"
    );
}

// GUARD totals and account balances stay in step when a corrected line is removed
#[tokio::test]
#[serial_test::serial(db)]
async fn deleting_a_corrected_line_keeps_totals_and_account_balance_in_step() {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    provision(&pool, &profile, false).await;
    let actor = accountant(&pool).await;
    year(&pool, &profile, "2026-01-01").await;
    accounts(&pool, &profile, "EUR", &["311", "602"]).await;
    let posted = post(
        &pool,
        &profile,
        actor,
        "MANUAL",
        "EUR",
        vec![
            typed_line(JournalSide::Debit, "311", "100", "EUR"),
            typed_line(JournalSide::Credit, "602", "100", "EUR"),
        ],
    )
    .await;
    let original = posted
        .lines
        .iter()
        .find(|line| line.account == "311")
        .expect("setup: the journal must hold account 311")
        .id;
    let corrected = correct_journal(
        &pool,
        CorrectJournalRequest {
            profile_name: profile.clone(),
            journal_id: posted.id,
            tax_point_date: "2026-01-15".to_string(),
            corrections: vec![JournalLineCorrection {
                journal_line_id: original,
                replacement: Some(typed_line(JournalSide::Debit, "311", "150", "EUR")),
                currency: "EUR".to_string(),
                correction_reason: "Wrong amount".to_string(),
            }],
        },
        actor,
    )
    .await
    .expect("setup: 100 EUR must be corrected to 150 EUR");
    let replacement = corrected
        .lines
        .iter()
        .find(|line| line.supersedes_line_id == original)
        .expect("setup: the replacement line must name the line it replaces")
        .id;
    assert_eq!(
        (
            amount(&corrected.total_debit),
            account_balance(&pool, &profile, "311").await
        ),
        (decimal("150"), decimal("150")),
        "setup: the correction must count once"
    );

    let deleted = delete_line(&pool, &profile, posted.id, replacement).await;

    // Refusing the call is fine too. Totals and balance must agree either way.
    let expected = if deleted.is_ok() { "0" } else { "150" };
    let after = journal(&pool, &profile, posted.id).await;
    assert_eq!(
        (
            amount(&after.total_debit),
            account_balance(&pool, &profile, "311").await
        ),
        (decimal(expected), decimal(expected)),
        "journal total and account balance must agree. Lines: {}",
        describe(&after)
    );
    let error = close(&pool, &profile, posted.id, actor)
        .await
        .expect_err("a journal with one side only must not close");
    assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
}

// ---------------------------------------------------------------------------
// Finding: fx-journal-cent-gap (issue #41)
// ---------------------------------------------------------------------------

/// The document must balance in its own currency, so a gap in EUR can only
/// come from the conversion.
fn assert_balanced_original(journal: &Journal, lines: usize) {
    let total = |side: JournalSide| {
        journal
            .lines
            .iter()
            .filter(|line| line.side == i32::from(side))
            .map(|line| amount(&line.original))
            .sum::<Decimal>()
    };
    assert_eq!(journal.lines.len(), lines, "setup: {}", describe(journal));
    assert_eq!(
        total(JournalSide::Debit),
        total(JournalSide::Credit),
        "setup: the document must balance in CZK: {}",
        describe(journal)
    );
}

fn assert_closes(before: &Journal, closed: Result<Journal, Status>) {
    if let Err(error) = closed {
        panic!(
            "a document that balances in CZK at one rate must be closable, but debit is {} EUR \
             and credit is {} EUR. Lines: {}. Closing said: {}",
            amount(&before.total_debit),
            amount(&before.total_credit),
            describe(before),
            error.message()
        );
    }
}

struct Converted {
    pool: DatabaseContext,
    profile: String,
    actor: Uuid,
    journal: Journal,
}

/// Posts one CZK journal at 30 CZK for 1 EUR through the journal API.
async fn converted(debits: &[&str], credits: &[&str]) -> Converted {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    provision(&pool, &profile, false).await;
    let actor = accountant(&pool).await;
    year(&pool, &profile, "2026-01-01").await;
    accounts(&pool, &profile, "CZK", &["311", "602"]).await;
    publish_ecb_rate(&pool, "2026-01-14", "CZK", "30").await;
    let lines = debits
        .iter()
        .map(|value| typed_line(JournalSide::Debit, "311", value, "CZK"))
        .chain(
            credits
                .iter()
                .map(|value| typed_line(JournalSide::Credit, "602", value, "CZK")),
        )
        .collect();
    let journal = post(&pool, &profile, actor, "FX", "CZK", lines).await;
    assert_balanced_original(&journal, debits.len() + credits.len());
    Converted {
        pool,
        profile,
        actor,
        journal,
    }
}

// BUG fx-journal-cent-gap: 2.33 EUR debit against 1.17 + 1.17 EUR credit
#[tokio::test]
#[serial_test::serial(db)]
async fn converted_journal_short_of_a_debit_cent_can_be_closed() {
    let f = converted(&["70"], &["35", "35"]).await;
    let closed = close(&f.pool, &f.profile, f.journal.id, f.actor).await;
    assert_closes(&f.journal, closed);
}

// BUG fx-journal-cent-gap: 0.67 EUR debit against 0.33 + 0.33 EUR credit
#[tokio::test]
#[serial_test::serial(db)]
async fn converted_journal_short_of_a_credit_cent_can_be_closed() {
    let f = converted(&["20"], &["10", "10"]).await;
    let closed = close(&f.pool, &f.profile, f.journal.id, f.actor).await;
    assert_closes(&f.journal, closed);
}

// BUG fx-journal-cent-gap on the route the desktop client uses: a total and its
// parts are separate records, each with its own rounded EUR amount
#[tokio::test]
#[serial_test::serial(db)]
async fn converted_records_of_a_total_and_its_parts_can_be_closed() {
    let records = Records::new().await;
    let journal = records.total_and_parts().await;
    let closed = close(&records.pool, &records.profile, journal.id, records.actor).await;
    assert_closes(&journal, closed);
}

// GUARD the way out through the journal API, in both directions
#[tokio::test]
#[serial_test::serial(db)]
async fn a_one_cent_euro_line_lets_a_converted_journal_close() {
    for (debits, credits, side, account, gap) in [
        (["70"], ["35", "35"], JournalSide::Debit, "563", "0.01"),
        (["20"], ["10", "10"], JournalSide::Credit, "663", "-0.01"),
    ] {
        let f = converted(&debits, &credits).await;
        assert_eq!(
            amount(&f.journal.balance),
            decimal(gap),
            "setup: the cent gap must exist: {}",
            describe(&f.journal)
        );
        accounts(&f.pool, &f.profile, "EUR", &[account]).await;
        post_journal_for_actor(
            &f.pool,
            PostJournalRequest {
                profile_name: f.profile.clone(),
                journal_id: Some(f.journal.id),
                currency: "EUR".to_string(),
                lines: vec![typed_line(side, account, "0.01", "EUR")],
                accounting_date: "2026-01-15".to_string(),
                ..Default::default()
            },
            f.actor,
        )
        .await
        .expect("a one cent EUR line must be accepted in the CZK journal");
        let closed = close(&f.pool, &f.profile, f.journal.id, f.actor)
            .await
            .expect("the journal must close after the one cent line");
        assert!(closed.closed, "{}", describe(&closed));
        assert_eq!(
            closed.total_debit,
            closed.total_credit,
            "{}",
            describe(&closed)
        );
    }
}

// GUARD the way out through records that leaves every rate and amount as it is
#[tokio::test]
#[serial_test::serial(db)]
async fn a_one_cent_euro_record_lets_converted_records_close() {
    let records = Records::new().await;
    let journal = records.total_and_parts().await;
    assert_eq!(
        amount(&journal.balance),
        decimal("0.01"),
        "setup: the cent gap must exist: {}",
        describe(&journal)
    );
    accounts(&records.pool, &records.profile, "EUR", &["563"]).await;
    records.record("debit", "563", "0.01", "EUR").await;
    let closed = close(&records.pool, &records.profile, journal.id, records.actor)
        .await
        .expect("the document must close after the one cent record");
    assert!(closed.closed, "{}", describe(&closed));
    assert_eq!(
        closed.total_debit,
        closed.total_credit,
        "{}",
        describe(&closed)
    );
}

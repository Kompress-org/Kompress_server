use crate::common::close_balance_only_fixture as close_accounting_period;
use crate::common::{
    create_account_fixture, money, provision_accounting, setup_isolated_db, test_profile_name,
};
use common::proto::kompress::accounting::{
    AccountingPeriodType, CarryForwardAllocation, CarryForwardProblemKind, CarryForwardSource,
    CloseAccountingPeriodRequest, CloseJournalRequest, ConfigureAccountingPeriodRequest,
    CorrectJournalRequest, JournalLineCorrection, JournalLineInput, JournalSide,
    ListCarryForwardRequest, ListCarryForwardResponse, ListPeriodBalancesRequest,
    OpeningBalanceStatus, PostJournalRequest, ReopenAccountingPeriodRequest,
};
use common::proto::kompress::tables_data::{DeleteTableDataRequest, PostTableDataRequest};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use rust_decimal::Decimal;
use server::db::DatabaseContext;
use server::modules::accounting::{
    close_journal, configure_accounting_period, correct_journal, list_carry_forward,
    list_period_balances, post_journal_for_actor, reopen_accounting_period,
};
use sqlx::Executor;
use tonic::Code;
use uuid::Uuid;

const TRANSFERS: &str = "carryovers";
const LINES: &str = "carryover_lines";
const CONDITIONS: &str = "carryover_conditions";

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

/// Writes a row the way the forms UI does, row hooks included.
async fn post_row(
    pool: &DatabaseContext,
    profile_name: &str,
    table: &str,
    data: Vec<(&str, Value)>,
) -> Result<i64, tonic::Status> {
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let actor: Option<Uuid> = sqlx::query_scalar("SELECT id FROM users WHERE role = 'accountant' ORDER BY created_at, id LIMIT 1")
        .fetch_optional(pool).await.unwrap();
    let request = PostTableDataRequest {
        profile_name: profile_name.to_string(),
        table_name: table.to_string(),
        data: data.into_iter().map(|(name, value)| (name.to_string(), value.into())).collect(),
    };
    match actor {
        Some(actor) => server::tables_data::post_table_data_idempotent_for_timezone(
            pool, request, actor, Uuid::new_v4(), &indexer, "Europe/Bratislava", Some("SK"),
        ).await,
        None => server::tables_data::post_table_data(pool, request, &indexer).await,
    }.map(|response| response.inserted_id)
}

async fn delete_row(pool: &DatabaseContext, profile_name: &str, table: &str, id: i64) {
    let revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {table} WHERE id = $1"
    )))
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("carry-forward row must exist");
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    server::tables_data::delete_table_data(
        pool,
        DeleteTableDataRequest {
            profile_name: profile_name.to_string(),
            table_name: table.to_string(),
            record_id: id,
            expected_revision: revision,
        },
        &indexer,
        sqlx::query_scalar("SELECT id FROM users WHERE role = 'accountant' ORDER BY created_at, id LIMIT 1")
            .fetch_optional(pool).await.unwrap(),
    )
    .await
    .expect("carry-forward row must delete");
}

/// The profile's transfer; a new one reads the configured predecessor year.
async fn transfer(pool: &DatabaseContext, profile_name: &str) -> i64 {
    let existing = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM carryovers
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND deleted = FALSE",
    )
    .bind(profile_name)
    .fetch_optional(pool)
    .await
    .expect("transfers must be readable");
    match existing {
        Some(id) => id,
        None => post_row(pool, profile_name, TRANSFERS, Vec::new())
            .await
            .expect("a transfer from the predecessor year must save"),
    }
}

async fn account_id(pool: &DatabaseContext, profile_name: &str, path: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT id FROM ledger_accounts
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND number = $2 AND deleted = FALSE",
    )
    .bind(profile_name)
    .bind(path)
    .fetch_one(pool)
    .await
    .expect("target account must exist")
}

/// Rows of one carry-forward line, so a test can remove it again.
#[derive(Debug)]
struct Carried {
    line_id: i64,
    condition_ids: Vec<i64>,
}

/// Saves a line into a fixed `target`, then its conditions as
/// (attribute, operator, value). A refused condition removes the line again,
/// the way a form abandons a line it could not finish.
async fn carry(
    pool: &DatabaseContext,
    profile_name: &str,
    line: Vec<(&str, Value)>,
    conditions: &[(&str, &str, &str)],
    target: &str,
) -> Result<Carried, tonic::Status> {
    let transfer_id = transfer(pool, profile_name).await;
    let target_id = account_id(pool, profile_name, target).await;
    let mut data = vec![
        ("transfer_id", crate::common::link_cell(transfer_id)),
        ("target_account", crate::common::link_cell(target_id)),
    ];
    for (key, value) in [
        ("kind", "query"),
        ("group_by", "total"),
        ("when_sign", "any"),
        ("target_mode", "fixed"),
    ] {
        if !line.iter().any(|(name, _)| *name == key) {
            data.push((key, text(value)));
        }
    }
    data.extend(line);
    let line_id = post_row(pool, profile_name, LINES, data).await?;
    let mut carried = Carried {
        line_id,
        condition_ids: Vec::new(),
    };
    for (attribute, operator, value) in conditions {
        let saved = post_row(
            pool,
            profile_name,
            CONDITIONS,
            vec![
                ("line_id", crate::common::link_cell(line_id)),
                ("attribute", text(attribute)),
                ("operator", text(operator)),
                ("value", text(value)),
            ],
        )
        .await;
        match saved {
            Ok(id) => carried.condition_ids.push(id),
            Err(error) => {
                uncarry(pool, profile_name, carried).await;
                return Err(error);
            }
        }
    }
    Ok(carried)
}

/// Carries all of `source` and its subaccounts into `target`.
async fn carry_balance(
    pool: &DatabaseContext,
    profile_name: &str,
    source: &str,
    target: &str,
) -> Result<Carried, tonic::Status> {
    carry(
        pool,
        profile_name,
        vec![("take", text("all"))],
        &[("account", "under", source)],
        target,
    )
    .await
}

/// Carries a typed amount: an explicit manual line without conditions.
async fn carry_manual(
    pool: &DatabaseContext,
    profile_name: &str,
    amount: &str,
    target: &str,
) -> Result<Carried, tonic::Status> {
    carry(
        pool,
        profile_name,
        vec![
            ("kind", text("manual")),
            ("take", text("fixed")),
            ("take_amount", crate::common::decimal_cell(amount)),
        ],
        &[],
        target,
    )
    .await
}

async fn uncarry(pool: &DatabaseContext, profile_name: &str, carried: Carried) {
    for condition_id in carried.condition_ids {
        delete_row(pool, profile_name, CONDITIONS, condition_id).await;
    }
    delete_row(pool, profile_name, LINES, carried.line_id).await;
}

/// Gives accounts their statement class (A, P, N, V) in the account catalogue.
async fn classify(pool: &DatabaseContext, profile_name: &str, classes: &[(&str, &str)]) {
    use common::proto::kompress::table_definition::{AddTableColumnsRequest, ColumnDefinition};

    let (table_id, table, account_column) = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT definition.id, definition.table_name, column_definition.physical_name
         FROM profile_account_definitions catalogue
         JOIN schemas profile ON profile.id = catalogue.schema_id
         JOIN table_definitions definition ON definition.id = catalogue.table_definition_id
         JOIN table_definition_columns column_definition ON column_definition.id = catalogue.account_column_id
         WHERE profile.name = $1",
    )
    .bind(profile_name)
    .fetch_one(pool)
    .await
    .expect("account catalogue must exist");
    server::table_definition::add_table_columns(
        pool,
        AddTableColumnsRequest {
            profile_name: profile_name.to_string(),
            table_name: table.clone(),
            columns: vec![ColumnDefinition {
                name: "Statement class".into(),
                field_type: "account_statement_class".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("statement class column must be added");
    let class_column = sqlx::query_scalar::<_, String>(
        "SELECT physical_name FROM table_definition_columns
         WHERE table_definition_id = $1 AND LOWER(field_type) = 'account_statement_class'",
    )
    .bind(table_id)
    .fetch_one(pool)
    .await
    .expect("statement class column must exist");
    let quote = |value: &str| format!("\"{}\"", value.replace('"', "\"\""));
    for (account, class) in classes {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {}.{} SET {} = $2
             WHERE {} = (SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND number = $3)",
            quote(profile_name),
            quote(&table),
            quote(&class_column),
            quote(&account_column),
        )))
        .bind(profile_name)
        .bind(*class)
        .bind(*account)
        .execute(pool)
        .await
        .expect("statement class must be set");
    }
}

fn allocations<'a>(
    opening: &'a ListCarryForwardResponse,
    target: &str,
) -> Vec<&'a CarryForwardAllocation> {
    let allocations = opening
        .allocations
        .iter()
        .filter(|allocation| allocation.target_account == target)
        .collect::<Vec<_>>();
    assert!(
        !allocations.is_empty(),
        "{target} must receive an allocation"
    );
    allocations
}

/// What all allocations into `target` carry.
fn landed(opening: &ListCarryForwardResponse, target: &str) -> String {
    allocations(opening, target)
        .iter()
        .map(|allocation| {
            allocation
                .amount
                .as_ref()
                .unwrap()
                .amount
                .parse::<Decimal>()
                .expect("allocation amounts are decimal")
        })
        .sum::<Decimal>()
        .normalize()
        .to_string()
}

/// Predecessor accounts the allocations into `target` read.
fn read_from<'a>(opening: &'a ListCarryForwardResponse, target: &str) -> Vec<&'a str> {
    allocations(opening, target)
        .iter()
        .map(|allocation| allocation.source_account.as_str())
        .collect()
}

fn problems(opening: &ListCarryForwardResponse, kind: CarryForwardProblemKind) -> Vec<&str> {
    opening
        .problems
        .iter()
        .filter(|problem| problem.kind == i32::from(kind))
        .map(|problem| problem.account.as_str())
        .collect()
}

/// The single predecessor year of an opening, as the report shows it.
fn source(opening: &ListCarryForwardResponse) -> &CarryForwardSource {
    match opening.sources.as_slice() {
        [source] => source,
        other => panic!("expected one source year, found {}", other.len()),
    }
}

fn left_behind(opening: &ListCarryForwardResponse) -> Vec<&str> {
    problems(opening, CarryForwardProblemKind::LeftBehind)
}

/// What no line takes of `account`, in the opening's currency.
fn left_behind_amount<'a>(opening: &'a ListCarryForwardResponse, account: &str) -> &'a str {
    opening
        .problems
        .iter()
        .find(|problem| {
            problem.kind == i32::from(CarryForwardProblemKind::LeftBehind) && problem.account == account
        })
        .and_then(|problem| problem.amount.as_ref())
        .map(|money| money.amount.as_str())
        .expect("the account must be reported as left behind with an amount")
}

fn used_twice(opening: &ListCarryForwardResponse) -> Vec<&str> {
    problems(opening, CarryForwardProblemKind::UsedTwice)
}

async fn carry_forward(pool: &DatabaseContext, target_period_id: i64) -> ListCarryForwardResponse {
    list_carry_forward(pool, ListCarryForwardRequest { target_period_id })
        .await
        .expect("carry-forward must list")
}

async fn provision_profile(pool: &DatabaseContext, profile_name: &str, create: bool) {
    let mut tx = pool.begin().await.expect("profile transaction must start");
    if create {
        tx.execute(sqlx::AssertSqlSafe(format!(
            r#"CREATE SCHEMA "{}""#,
            profile_name.replace('"', "\"\"")
        )))
        .await
        .expect("physical profile schema must be created");
    }
    let schema_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO schemas (name, accounting_currency)
           VALUES ($1, 'EUR')
           ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
           RETURNING id"#,
    )
    .bind(profile_name)
    .fetch_one(&mut *tx)
    .await
    .expect("profile metadata must exist");
    sqlx::query(
        r#"INSERT INTO rate_sources
           (schema_id, foreign_currency, source_id, is_default)
           VALUES ($1, 'CZK', 'ecb', TRUE), ($1, 'USD', 'ecb', TRUE)
           ON CONFLICT DO NOTHING"#,
    )
    .bind(schema_id)
    .execute(&mut *tx)
    .await
    .expect("profile currency sources must exist");
    sqlx::query(
        r#"INSERT INTO exchange_rate_coverage (
               source_id, accounting_currency, foreign_currency, status,
               verified_from_date, verified_through_date, completed_at)
           VALUES ('ecb', 'EUR', 'CZK', 'complete', DATE '1999-01-04', DATE '9999-12-31', CURRENT_TIMESTAMP),
                  ('ecb', 'EUR', 'USD', 'complete', DATE '1999-01-04', DATE '9999-12-31', CURRENT_TIMESTAMP)
           ON CONFLICT DO NOTHING"#,
    )
    .execute(&mut *tx)
    .await
    .expect("profile rate coverage must exist");
    tx.commit().await.expect("profile provisioning must commit");
    provision_accounting(pool, profile_name).await;
    crate::common::enable_profile_modules(pool, profile_name, &["carry_manual"]).await;
}

async fn set_manual_revaluation(pool: &DatabaseContext, profile_name: &str, accounts: &[&str]) {
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    for account in accounts {
        let account_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            r#"SELECT id
               FROM (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}'))
               WHERE number = $1"#,
            profile_name.replace('"', "\"\""),
        )))
        .bind(account)
        .fetch_one(pool)
        .await
        .expect("account requiring a revaluation decision must exist");
        server::tables_data::post_table_data(
            pool,
            PostTableDataRequest {
                profile_name: profile_name.to_string(),
                table_name: "fx_rules".to_string(),
                data: [
                    ("account", crate::common::link_cell(account_id).into()),
                    ("mode", text("manual")),
                ]
                .into_iter()
                .map(|(name, value)| {
                    (
                        name.to_string(),
                        value.into(),
                    )
                })
                .collect(),
            },
            &indexer,
        )
        .await
        .expect("balance carry-forward fixture must select manual revaluation");
    }
}

fn lines(debit: &str, credit: &str, amount: &str, currency: &str) -> Vec<JournalLineInput> {
    vec![
        JournalLineInput {
            side: JournalSide::Debit.into(),
            account: [debit.to_string()].join("/"),
            amount: money(amount, currency),
            description: debit.to_string(),
            conversion_options: None,
        },
        JournalLineInput {
            side: JournalSide::Credit.into(),
            account: [credit.to_string()].join("/"),
            amount: money(amount, currency),
            description: credit.to_string(),
            conversion_options: None,
        },
    ]
}

async fn create_accounts(
    pool: &DatabaseContext,
    profile_name: &str,
    currency: &str,
    accounts: &[&str],
) {
    for account in accounts {
        create_account_fixture(
            pool,
            crate::common::AccountFixture {
                profile_name: profile_name.to_string(),
                account: (*account).to_string(),
                denomination_currency: currency.to_string(),
            },
        )
        .await
        .expect("journal account must be defined through the dynamic ACCOUNT table");
    }
}

async fn post_closed(
    pool: &DatabaseContext,
    profile_name: &str,
    journal_name: &str,
    accounting_date: &str,
    lines: Vec<JournalLineInput>,
    accountant_id: Uuid,
) {
    post_closed_in_currency(
        pool,
        profile_name,
        journal_name,
        accounting_date,
        "EUR",
        lines,
        accountant_id,
    )
    .await;
}

async fn post_closed_in_currency(
    pool: &DatabaseContext,
    profile_name: &str,
    journal_name: &str,
    accounting_date: &str,
    currency: &str,
    lines: Vec<JournalLineInput>,
    accountant_id: Uuid,
) {
    let journal = post_journal_for_actor(
        pool,
        PostJournalRequest {
            profile_name: profile_name.to_string(),
            journal_id: None,
            currency: currency.to_string(),
            description: journal_name.to_string(),
            lines,
            journal_name: journal_name.to_string(),
            accounting_date: accounting_date.to_string(),
        },
        accountant_id,
    )
    .await
    .expect("journal must post");
    close_journal(
        pool,
        CloseJournalRequest {
            profile_name: profile_name.to_string(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("journal must close");
}

async fn post_closed_journal(
    pool: &DatabaseContext,
    profile_name: &str,
    journal_name: &str,
    accounting_date: &str,
    lines: Vec<JournalLineInput>,
    accountant_id: Uuid,
) -> common::proto::kompress::accounting::Journal {
    let journal = post_journal_for_actor(
        pool,
        PostJournalRequest {
            profile_name: profile_name.to_string(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: journal_name.to_string(),
            lines,
            journal_name: journal_name.to_string(),
            accounting_date: accounting_date.to_string(),
        },
        accountant_id,
    )
    .await
    .expect("journal must post");
    close_journal(
        pool,
        CloseJournalRequest {
            profile_name: profile_name.to_string(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("journal must close")
}

async fn import_ecb_rate(
    pool: &DatabaseContext,
    rate_date: Date,
    currency: &str,
    units_per_eur: Decimal,
) {
    let payload_hash = "b".repeat(64);
    let batch_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
           VALUES ('ecb', $1, $1, 'opening-balance-test')
           RETURNING id"#,
    )
    .bind(rate_date.to_sqlx())
    .fetch_one(pool)
    .await
    .expect("ECB import batch must be created");
    sqlx::query(
        r#"INSERT INTO official_rates (
               source_id, rate_date, accounting_currency, accounting_units,
               foreign_currency, foreign_units, source_record_key,
               source_payload_hash, observation_hash, import_batch_id
           ) VALUES ('ecb', $1, 'EUR', 1, $2, $3, $1::TEXT || ':' || $2, $4, $5, $6)"#,
    )
    .bind(rate_date.to_sqlx())
    .bind(currency)
    .bind(units_per_eur)
    .bind(&payload_hash)
    .bind(format!("{:064x}", batch_id))
    .bind(batch_id)
    .execute(pool)
    .await
    .expect("ECB observation must be created");
    sqlx::query(
        r#"UPDATE rate_imports
           SET status = 'succeeded', completed_at = CURRENT_TIMESTAMP,
               verified_through_date = requested_through,
               source_payload_hash = $2, observation_count = 1,
               inserted_observation_count = 1
           WHERE id = $1"#,
    )
    .bind(batch_id)
    .bind(payload_hash)
    .execute(pool)
    .await
    .expect("ECB import batch must be completed");
}

#[tokio::test]
#[serial_test::serial]
async fn mapped_opening_balance_tracks_open_predecessor_then_freezes() {
    let pool = setup_isolated_db().await;
    let source_profile = test_profile_name(&pool).await;
    let target_profile = format!("{source_profile}_next");
    provision_profile(&pool, &source_profile, false).await;
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('opening-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");

    let source_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: source_profile.clone(),
            period_start: "2026-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("source year must be configured");
    create_accounts(&pool, &source_profile, "EUR", &["311", "602"]).await;
    post_closed(
        &pool,
        &source_profile,
        "OPEN10000",
        "2026-01-15",
        lines("311", "602", "10000", "EUR"),
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: source_profile.clone(),
            account: ["321".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("second source account must exist");

    let target_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: Some(source_period.id),
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("target year must reference the source year");
    create_accounts(&pool, &target_profile, "EUR", &["221", "311"]).await;
    post_closed(
        &pool,
        &target_profile,
        "PAY2000",
        "2027-01-20",
        lines("221", "311", "2000", "EUR"),
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["315".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("second target account must exist");
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: "3152".to_string(),
            denomination_currency: "CZK".to_string(),
        },
    )
    .await
    .expect("foreign-currency target account must exist");

    carry_balance(&pool, &target_profile, "311", "311")
        .await
        .expect("an active target account may receive a value");
    let january = carry_forward(&pool, target_period.id).await;
    assert_eq!(landed(&january, "311"), "10000");
    assert_eq!(read_from(&january, "311"), ["311"]);
    assert!(
        source(&january).stored_at.is_empty(),
        "an open predecessor is read live"
    );
    assert_eq!(
        source(&january).status,
        i32::from(OpeningBalanceStatus::Provisional)
    );

    let twice = carry_balance(&pool, &target_profile, "311", "315")
        .await
        .expect("a source read twice is reported, not rejected");
    assert_eq!(
        used_twice(&carry_forward(&pool, target_period.id).await),
        ["311"]
    );
    uncarry(&pool, &target_profile, twice).await;
    assert!(used_twice(&carry_forward(&pool, target_period.id).await).is_empty());

    post_closed(
        &pool,
        &source_profile,
        "LATE500",
        "2026-12-20",
        lines("311", "602", "500", "EUR"),
        accountant_id,
    )
    .await;
    let march = carry_forward(&pool, target_period.id).await;
    assert_eq!(landed(&march, "311"), "10500");
    assert_eq!(
        source(&march).status,
        i32::from(OpeningBalanceStatus::Provisional)
    );

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: source_period.id,
        },
        accountant_id,
    )
    .await
    .expect("source year must close");
    let june = carry_forward(&pool, target_period.id).await;
    assert_eq!(landed(&june, "311"), "10500");
    assert!(
        !source(&june).stored_at.is_empty(),
        "closing the predecessor stores the allocations"
    );
    assert_eq!(source(&june).status, i32::from(OpeningBalanceStatus::Final));
    assert_eq!(june.opening_total.as_ref().unwrap().amount, "10500.00");

    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["602".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("balancing target account must exist");
    carry_balance(&pool, &target_profile, "602", "602")
        .await
        .expect("the balancing source account must carry");
    let complete = carry_forward(&pool, target_period.id).await;
    assert_eq!(complete.opening_total.as_ref().unwrap().amount, "0.00");
    assert!(left_behind(&complete).is_empty());
    assert_eq!(landed(&complete, "602"), "-10500");
    let stored = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*)::BIGINT FROM carryover_allocations WHERE target_account = '602'
         AND schema_id = (SELECT id FROM schemas WHERE name = $1)",
    )
    .bind(&target_profile)
    .fetch_one(&pool)
    .await
    .expect("allocations must be countable");
    assert_eq!(stored, 1, "a line added after the close is stored at once");

    set_manual_revaluation(&pool, &target_profile, &["3152"]).await;
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: target_period.id,
        },
        accountant_id,
    )
    .await
    .expect("target year must close from carried openings");
    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: target_period.id,
        },
    )
    .await
    .expect("target snapshot must list");
    let receivable = balances
        .balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("mapped receivable must be present");
    assert_eq!(receivable.opening_balance.as_ref().unwrap().amount, "10500.00");
    assert_eq!(receivable.period_credit.as_ref().unwrap().amount, "2000.00");
    assert_eq!(receivable.closing_balance.as_ref().unwrap().amount, "8500.00");
}

#[tokio::test]
#[serial_test::serial]
async fn internal_closing_periods_carry_balances_by_account_path() {
    use common::proto::kompress::accounting::{
        ConfigureClosingPeriodRequest, GetTrialBalanceRequest,
    };
    use common::proto::kompress::table_definition::{
        self as td, table_definition_server::TableDefinition,
    };
    use server::modules::accounting::configure_closing_period;
    use server::modules::financial_reports_basic::get_trial_balance;

    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    provision_profile(&pool, &profile, false).await;
    let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
    let scope = Some(td::ModuleScope {
        target: Some(td::module_scope::Target::ProfileName(profile.clone())),
    });
    let current = service
        .get_module_configuration(crate::common::superadmin_request(
            td::GetModuleConfigurationRequest {
                scope: scope.clone(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let mut selected = current.selected_modules;
    selected.push("financial_reports_basic".into());
    service
        .set_module_configuration(crate::common::superadmin_request(
            td::SetModuleConfigurationRequest {
                scope,
                enabled_modules: selected,
                accounting_currency: String::new(),
                data_access_updates: vec![td::ModuleDataAccessUpdate {
                    requesting_module: "financial_reports_basic".into(),
                    export_id: Some(td::ModuleDataExportId {
                        providing_module: "accounting".into(),
                        name: "period_balances".into(),
                        version: 1,
                    }),
                    decision: td::ModuleDataAccessDecision::Allow.into(),
                }],
            },
        ))
        .await
        .unwrap();
    let actor = sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let annual = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile.clone(),
            period_start: "2027-01-01".into(),
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .unwrap();
    let january = configure_closing_period(
        &pool,
        ConfigureClosingPeriodRequest {
            financial_year_id: annual.id,
            period_start: "2027-01-01".into(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .unwrap();
    let february = configure_closing_period(
        &pool,
        ConfigureClosingPeriodRequest {
            financial_year_id: annual.id,
            period_start: "2027-02-01".into(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .unwrap();
    create_accounts(&pool, &profile, "EUR", &["311", "602"]).await;
    post_closed(
        &pool,
        &profile,
        "AUTOCARRY",
        "2027-01-15",
        lines("311", "602", "10000", "EUR"),
        actor,
    )
    .await;
    let openings = carry_forward(&pool, february.id).await;
    assert!(
        openings.allocations.is_empty(),
        "a month inside a year opens from the month before it"
    );
    assert!(openings.sources.is_empty());
    for source_closed in [false, true] {
        if source_closed {
            close_accounting_period(
                &pool,
                CloseAccountingPeriodRequest {
                    period_id: january.id,
                    revaluation_preview: String::new(),
                },
                actor,
            )
            .await
            .unwrap();
        }
        let snapshots = list_period_balances(
            &pool,
            ListPeriodBalancesRequest {
                period_id: february.id,
                preview_revaluation: false,
            },
        )
        .await
        .unwrap();
        assert!(
            snapshots.balances.is_empty(),
            "open February must have no frozen balances"
        );
        let report = get_trial_balance(
            &pool,
            GetTrialBalanceRequest {
                period_id: february.id,
            },
        )
        .await
        .unwrap();
        for (account, debit, credit) in [("311", "10000.00", "0.00"), ("602", "0.00", "10000.00")] {
            let balance = report
                .rows
                .iter()
                .find(|balance| balance.account == account)
                .expect("live February report must include the carried account");
            assert_eq!(balance.opening_debit.as_ref().unwrap().amount, debit);
            assert_eq!(balance.opening_credit.as_ref().unwrap().amount, credit);
            assert_eq!(balance.period_debit.as_ref().unwrap().amount, "0.00");
            assert_eq!(balance.period_credit.as_ref().unwrap().amount, "0.00");
            assert_eq!(balance.closing_debit.as_ref().unwrap().amount, debit);
            assert_eq!(balance.closing_credit.as_ref().unwrap().amount, credit);
        }
    }
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: february.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap();
    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: february.id,
            preview_revaluation: false,
        },
    )
    .await
    .unwrap();
    for (account, expected) in [("311", "10000.00"), ("602", "-10000.00")] {
        let balance = balances
            .balances
            .iter()
            .find(|balance| balance.account == account)
            .expect("closed February snapshot must include the carried account");
        assert_eq!(balance.opening_balance.as_ref().unwrap().amount, expected);
        assert_eq!(balance.period_debit.as_ref().unwrap().amount, "0.00");
        assert_eq!(balance.period_credit.as_ref().unwrap().amount, "0.00");
        assert_eq!(balance.closing_balance.as_ref().unwrap().amount, expected);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn mapped_opening_balance_transfers_between_months_in_different_profiles() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('monthly-opening-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");

    let january = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("January must be configured");
    let february = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    create_accounts(&pool, &profile_name, "EUR", &["311", "602"]).await;
    create_accounts(&pool, &target_profile, "EUR", &["602"]).await;
    post_closed(
        &pool,
        &profile_name,
        "JANOPEN",
        "2027-01-15",
        lines("311", "602", "10000", "EUR"),
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["315".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("target account must exist");

    carry_balance(&pool, &target_profile, "311", "315")
        .await
        .expect("successor profile may carry opening balances");
    let opening = carry_forward(&pool, february.id).await;
    assert_eq!(landed(&opening, "315"), "10000");
    assert_eq!(
        source(&opening).status,
        i32::from(OpeningBalanceStatus::Provisional)
    );

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January must close");
    create_accounts(&pool, &target_profile, "EUR", &["221"]).await;
    post_closed(
        &pool,
        &target_profile,
        "FEBPAY",
        "2027-02-15",
        lines("221", "315", "2000", "EUR"),
        accountant_id,
    )
    .await;
    let pending = carry_forward(&pool, february.id).await;
    assert_eq!(
        left_behind(&pending),
        ["602"],
        "a balance without a destination is reported, not enforced"
    );
    assert_eq!(pending.opening_total.as_ref().unwrap().amount, "10000.00");

    carry_balance(&pool, &target_profile, "602", "602")
        .await
        .expect("the balancing January account must carry");
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February must close once every January balance is carried");

    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: february.id,
        },
    )
    .await
    .expect("February balances must load");
    let receivable = balances
        .balances
        .iter()
        .find(|balance| balance.account == ["315"].join("/"))
        .expect("carried target account must be present");
    assert_eq!(receivable.opening_balance.as_ref().unwrap().amount, "10000.00");
    assert_eq!(receivable.period_credit.as_ref().unwrap().amount, "2000.00");
    assert_eq!(receivable.closing_balance.as_ref().unwrap().amount, "8000.00");
}

#[tokio::test]
#[serial_test::serial]
async fn unmapped_source_balances_report_value_left_behind() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('unmapped-opening-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");

    let january = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("January must be configured");
    let february = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    create_accounts(&pool, &profile_name, "EUR", &["31110", "602"]).await;
    create_accounts(&pool, &target_profile, "EUR", &["602"]).await;
    post_closed(
        &pool,
        &profile_name,
        "JANOPEN",
        "2027-01-15",
        vec![
            JournalLineInput {
                side: JournalSide::Debit.into(),
                account: "31110".to_string(),
                amount: money("10000", "EUR"),
                description: "receivable".to_string(),
                conversion_options: None,
            },
            JournalLineInput {
                side: JournalSide::Credit.into(),
                account: ["602".to_string()].join("/"),
                amount: money("10000", "EUR"),
                description: "revenue".to_string(),
                conversion_options: None,
            },
        ],
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["315".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("target account must exist");

    transfer(&pool, &target_profile).await;
    let unmapped = carry_forward(&pool, february.id).await;
    assert_eq!(
        left_behind(&unmapped),
        ["31110", "602"],
        "a transfer without lines leaves every balance behind"
    );

    carry_balance(&pool, &target_profile, "311", "315")
        .await
        .expect("the receivable parent must carry");
    let provisional = carry_forward(&pool, february.id).await;
    assert_eq!(landed(&provisional, "315"), "10000");
    assert_eq!(read_from(&provisional, "315"), ["31110"]);
    assert_eq!(
        left_behind(&provisional),
        ["602"],
        "the parent line reads 31110, so only revenue is left behind"
    );
    assert_eq!(left_behind_amount(&provisional, "602"), "-10000.00");
    assert!(
        provisional
            .problems
            .iter()
            .all(|problem| problem.amount.as_ref().map(|money| money.currency.as_str()) == Some("EUR"))
    );
    assert_eq!(source(&provisional).source_period_id, january.id);
    assert_eq!(
        source(&provisional).status,
        i32::from(OpeningBalanceStatus::Provisional)
    );

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January must close");
    let frozen = carry_forward(&pool, february.id).await;
    assert_eq!(left_behind(&frozen), ["602"]);
    assert_eq!(left_behind_amount(&frozen, "602"), "-10000.00");
    assert_eq!(
        source(&frozen).status,
        i32::from(OpeningBalanceStatus::Final)
    );

    carry_balance(&pool, &target_profile, "602", "602")
        .await
        .expect("revenue must carry");
    let complete = carry_forward(&pool, february.id).await;
    assert!(
        left_behind(&complete).is_empty(),
        "nothing is left behind once every source balance is carried"
    );
    assert_eq!(complete.opening_total.as_ref().unwrap().amount, "0.00");
}

#[tokio::test]
#[serial_test::serial]
async fn foreign_denomination_balance_is_frozen_and_carried_without_conversion() {
    let pool = setup_isolated_db().await;
    let source_profile = test_profile_name(&pool).await;
    let target_profile = format!("{source_profile}_foreign_next");
    provision_profile(&pool, &source_profile, false).await;
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('foreign-carry-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    import_ecb_rate(
        &pool,
        Date::new(2027, 1, 14).expect("valid rate date"),
        "CZK",
        Decimal::new(26, 0),
    )
    .await;

    let source_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: source_profile.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("source year must configure");
    create_accounts(&pool, &source_profile, "CZK", &["311", "602"]).await;
    post_closed_in_currency(
        &pool,
        &source_profile,
        "CZKOPEN",
        "2027-01-15",
        "CZK",
        lines("311", "602", "26000", "CZK")
            .into_iter()
            .map(|line| JournalLineInput {
                conversion_options: Some(crate::common::official_rate_options()),
                ..line
            })
            .collect(),
        accountant_id,
    )
    .await;
    set_manual_revaluation(&pool, &source_profile, &["311", "602"]).await;
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: source_period.id,
        },
        accountant_id,
    )
    .await
    .expect("source year must close");

    let source_snapshot = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: source_period.id,
        },
    )
    .await
    .expect("source snapshot must list");
    let source_receivable = source_snapshot
        .denomination_balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("source CZK quantity must be frozen");
    assert_eq!(source_receivable.denomination_currency, "CZK");
    assert_eq!(source_receivable.closing_quantity.as_ref().unwrap().amount, "26000.00");

    for account in ["311", "602"] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: target_profile.clone(),
                account: [account.to_string()].join("/"),
                denomination_currency: "CZK".to_string(),
            },
        )
        .await
        .expect("target CZK account must exist");
    }
    let target_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2028-01-01".to_string(),
            previous_period_id: Some(source_period.id),
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("target year must configure");
    for account in ["311", "602"] {
        carry_balance(&pool, &target_profile, account, account)
            .await
            .expect("matching CZK accounts must carry");
    }
    let opening = carry_forward(&pool, target_period.id).await;
    for account in ["311", "602"] {
        assert!(
            allocations(&opening, account)
                .iter()
                .all(|allocation| allocation.denomination_currency == "CZK")
        );
    }
    assert!(left_behind(&opening).is_empty());
    assert!(problems(&opening, CarryForwardProblemKind::QuantityNotCarried).is_empty());
    set_manual_revaluation(&pool, &target_profile, &["311", "602"]).await;
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: target_period.id,
        },
        accountant_id,
    )
    .await
    .expect("target year must close with both balance dimensions covered");

    let target_snapshot = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: target_period.id,
        },
    )
    .await
    .expect("target snapshot must list");
    let target_receivable = target_snapshot
        .denomination_balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("target CZK quantity must be carried");
    assert_eq!(target_receivable.opening_quantity.as_ref().unwrap().amount, "26000.00");
    assert_eq!(target_receivable.closing_quantity.as_ref().unwrap().amount, "26000.00");
    let target_book_receivable = target_snapshot
        .balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("target EUR carrying amount must be carried");
    assert_eq!(target_book_receivable.opening_balance.as_ref().unwrap().amount, "1000.00");
    assert_eq!(target_book_receivable.closing_balance.as_ref().unwrap().amount, "1000.00");
}

#[tokio::test]
#[serial_test::serial]
async fn first_year_opens_from_manual_values() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("first-year-accountant-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must exist");
    let january = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("first month must configure");
    create_accounts(&pool, &profile_name, "EUR", &["211", "411"]).await;

    let balance = carry_balance(&pool, &profile_name, "211", "211")
        .await
        .expect_err("a first year has no predecessor balance to read");
    assert_eq!(balance.code(), Code::InvalidArgument);
    for (account, amount) in [("211", "1500"), ("411", "-1500")] {
        carry_manual(&pool, &profile_name, amount, account)
            .await
            .expect("a first year takes typed amounts");
    }
    let opening = carry_forward(&pool, january.id).await;
    assert_eq!(source(&opening).source_period_id, 0);
    assert_eq!(opening.allocations.len(), 2);
    assert!(
        opening
            .allocations
            .iter()
            .all(|allocation| allocation.source_account.is_empty())
    );
    assert!(opening.problems.is_empty());
    assert_eq!(opening.opening_total.as_ref().unwrap().amount, "0.00");

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("first month must close from its manual openings");
    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: january.id,
        },
    )
    .await
    .expect("first month balances must load");
    for (account, expected) in [("211", "1500.00"), ("411", "-1500.00")] {
        let row = balances
            .balances
            .iter()
            .find(|balance| balance.account == account)
            .expect("manual opening must be present");
        assert_eq!(row.opening_balance.as_ref().unwrap().amount, expected);
        assert_eq!(row.closing_balance.as_ref().unwrap().amount, expected);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn result_value_sums_chosen_statement_classes_into_one_target() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("result-accountant-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must exist");
    let january = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("January must configure");
    let february = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    create_accounts(&pool, &profile_name, "EUR", &["311", "501", "602"]).await;
    create_accounts(&pool, &target_profile, "EUR", &["311", "431"]).await;
    post_closed(
        &pool,
        &profile_name,
        "RESSALE",
        "2027-01-10",
        lines("311", "602", "1000", "EUR"),
        accountant_id,
    )
    .await;
    post_closed(
        &pool,
        &profile_name,
        "RESCOST",
        "2027-01-20",
        lines("501", "311", "300", "EUR"),
        accountant_id,
    )
    .await;

    classify(&pool, &profile_name, &[("311", "A"), ("501", "N"), ("602", "V")]).await;

    carry_balance(&pool, &target_profile, "311", "311")
        .await
        .expect("receivable must carry");
    carry(
        &pool,
        &target_profile,
        vec![("take", text("all")), ("label", text("Result"))],
        &[("class", "is", "N"), ("class", "is", "V")],
        "431",
    )
    .await
    .expect("the year result must carry into one account");
    let opening = carry_forward(&pool, february.id).await;
    assert_eq!(landed(&opening, "431"), "-700");
    assert_eq!(read_from(&opening, "431"), ["501", "602"]);
    assert!(
        allocations(&opening, "431")
            .iter()
            .all(|allocation| allocation.line_label == "Result")
    );
    assert_eq!(opening.opening_total.as_ref().unwrap().amount, "0.00");
    assert!(left_behind(&opening).is_empty());
    assert!(used_twice(&opening).is_empty());

    let twice = carry_balance(&pool, &target_profile, "602", "431")
        .await
        .expect("an account read twice is reported, not rejected");
    assert_eq!(
        used_twice(&carry_forward(&pool, february.id).await),
        ["602"]
    );
    uncarry(&pool, &target_profile, twice).await;
    assert!(used_twice(&carry_forward(&pool, february.id).await).is_empty());

    // Closing January moves expenses and revenue into its result account; the
    // stored result must still be read from before that step.
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January must close");
    let stored = carry_forward(&pool, february.id).await;
    assert_eq!(landed(&stored, "431"), "-700");
    assert!(!source(&stored).stored_at.is_empty());
    assert!(
        left_behind(&stored).is_empty(),
        "the income transfer leaves nothing behind in the result account"
    );
    assert_eq!(stored.opening_total.as_ref().unwrap().amount, "0.00");

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February must close from its values");
    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: february.id,
        },
    )
    .await
    .expect("February balances must load");
    let result = balances
        .balances
        .iter()
        .find(|balance| balance.account == "431")
        .expect("the result account must open");
    assert_eq!(result.opening_balance.as_ref().unwrap().amount, "-700.00");
}

#[tokio::test]
#[serial_test::serial]
async fn unmapped_source_balances_include_value_posted_directly_to_a_parent() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('parent-opening-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");

    let january = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("January must be configured");
    let february = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    create_accounts(&pool, &profile_name, "EUR", &["311", "312", "602"]).await;
    post_closed(
        &pool,
        &profile_name,
        "JANPARENT",
        "2027-01-10",
        lines("311", "602", "3000", "EUR"),
        accountant_id,
    )
    .await;
    post_closed(
        &pool,
        &profile_name,
        "JANNEIGH",
        "2027-01-10",
        lines("312", "602", "700", "EUR"),
        accountant_id,
    )
    .await;
    create_accounts(&pool, &profile_name, "EUR", &["31110", "604"]).await;
    post_closed(
        &pool,
        &profile_name,
        "JANCHILD",
        "2027-01-20",
        vec![
            JournalLineInput {
                side: JournalSide::Debit.into(),
                account: "31110".to_string(),
                amount: money("10000", "EUR"),
                description: "child receivable".to_string(),
                conversion_options: None,
            },
            JournalLineInput {
                side: JournalSide::Credit.into(),
                account: ["604".to_string()].join("/"),
                amount: money("10000", "EUR"),
                description: "child revenue".to_string(),
                conversion_options: None,
            },
        ],
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["315".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("target account must exist");
    let child_mapping = carry_balance(&pool, &target_profile, "31110", "315")
        .await
        .expect("the child account must carry");

    let provisional = carry_forward(&pool, february.id).await;
    assert_eq!(
        left_behind_amount(&provisional, "311"),
        "3000.00",
        "the parent's direct balance must not be hidden by its child"
    );
    assert_eq!(
        source(&provisional).status,
        i32::from(OpeningBalanceStatus::Provisional)
    );

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January must close");
    let frozen = carry_forward(&pool, february.id).await;
    assert_eq!(
        left_behind_amount(&frozen, "311"),
        "3000.00",
        "the frozen parent's direct balance must remain visible"
    );
    assert_eq!(
        source(&frozen).status,
        i32::from(OpeningBalanceStatus::Final)
    );
    uncarry(&pool, &target_profile, child_mapping).await;
    carry_balance(&pool, &target_profile, "311", "315").await.unwrap();
    let prefix_total = carry_forward(&pool, february.id).await;
    assert_eq!(landed(&prefix_total, "315"), "13000");
    assert_eq!(read_from(&prefix_total, "315"), ["311", "31110"]);
    assert_eq!(left_behind_amount(&prefix_total, "312"), "700.00");

}

#[tokio::test]
#[serial_test::serial]
async fn predecessor_correction_updates_successor_opening_then_freezes_on_close() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("predecessor-correction-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must exist");

    let january = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("January must configure");
    let february = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must configure");
    create_accounts(&pool, &profile_name, "EUR", &["311", "602"]).await;
    create_accounts(&pool, &target_profile, "EUR", &["311", "602"]).await;
    let journal = post_closed_journal(
        &pool,
        &profile_name,
        "JAN-CORR",
        "2027-01-15",
        lines("311", "602", "100", "EUR"),
        accountant_id,
    )
    .await;

    for account in ["311", "602"] {
        carry_balance(&pool, &target_profile, account, account)
            .await
            .expect("successor opening account must carry");
    }
    let before = carry_forward(&pool, february.id).await;
    assert_eq!(landed(&before, "311"), "100");

    let replacement =
        |line: &common::proto::kompress::accounting::JournalLine| JournalLineCorrection {
            journal_line_id: line.id,
            replacement: Some(JournalLineInput {
                side: line.side,
                account: line.account.clone(),
                amount: money("150", "EUR"),
                description: "corrected predecessor amount".to_string(),
                conversion_options: None,
            }),
            currency: "EUR".to_string(),
            correction_reason: "Source document corrected before period close".to_string(),
        };
    correct_journal(
        &pool,
        CorrectJournalRequest {
            tax_point_date: "2027-01-15".into(),
            profile_name: profile_name.clone(),
            journal_id: journal.id,
            corrections: journal.lines.iter().map(replacement).collect(),
        },
        accountant_id,
    )
    .await
    .expect("balanced predecessor journal correction must succeed");

    let corrected = carry_forward(&pool, february.id).await;
    assert_eq!(landed(&corrected, "311"), "150");
    assert_eq!(
        source(&corrected).status,
        i32::from(OpeningBalanceStatus::Provisional)
    );

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("corrected predecessor must close");
    let frozen = carry_forward(&pool, february.id).await;
    assert_eq!(landed(&frozen, "311"), "150");
    assert!(!source(&frozen).stored_at.is_empty());
    assert_eq!(
        source(&frozen).status,
        i32::from(OpeningBalanceStatus::Final)
    );
}

#[tokio::test]
#[serial_test::serial]
async fn repeated_reopen_remap_and_reclose_rebuilds_without_duplicate_openings() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("reclose-accountant-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must exist");
    for account in ["311", "315", "316", "602"] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: profile_name.clone(),
                account: account.to_string(),
                denomination_currency: "EUR".to_string(),
            },
        )
        .await
        .expect("remapping account must exist");
    }

    create_accounts(&pool, &target_profile, "EUR", &["311", "315", "316", "602"]).await;

    let january = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("January must configure");
    let february = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must configure");
    post_closed_journal(
        &pool,
        &profile_name,
        "JAN-REMAP",
        "2027-01-15",
        lines("311", "602", "100", "EUR"),
        accountant_id,
    )
    .await;
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January must close");
    let mut carried = Vec::new();
    for (from, target) in [("311", "315"), ("602", "602")] {
        carried.push(
            carry_balance(&pool, &target_profile, from, target)
                .await
                .expect("initial carry-forward value must save"),
        );
    }
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February must close with initial values");

    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: february.id,
            ..Default::default()
        },
        accountant_id,
    )
    .await
    .expect("February must reopen for remapping");
    uncarry(&pool, &target_profile, carried.remove(0)).await;
    carry_balance(&pool, &target_profile, "311", "316")
        .await
        .expect("replacement value must save");

    for _ in 0..2 {
        close_accounting_period(
            &pool,
            CloseAccountingPeriodRequest {
                revaluation_preview: String::new(),
                period_id: february.id,
            },
            accountant_id,
        )
        .await
        .expect("February close must be repeatable");
        reopen_accounting_period(
            &pool,
            ReopenAccountingPeriodRequest {
                period_id: february.id,
                ..Default::default()
            },
            accountant_id,
        )
        .await
        .expect("February reopen must invalidate the generated snapshot");
    }
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("final February close must regenerate once");

    let nonzero_openings = sqlx::query_as::<_, (String, Decimal)>(
        r#"SELECT account_number, opening_balance
           FROM period_balances
           WHERE period_id = $1 AND opening_balance <> 0
           ORDER BY account_number"#,
    )
    .bind(february.id)
    .fetch_all(&pool)
    .await
    .expect("regenerated opening rows must be readable");
    assert_eq!(
        nonzero_openings,
        vec![
            ("316".to_string(), Decimal::new(100, 0)),
            ("602".to_string(), Decimal::new(-100, 0)),
        ]
    );
    let allocation_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*)::BIGINT FROM carryover_allocations
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)",
    )
    .bind(&target_profile)
    .fetch_one(&pool)
    .await
    .expect("carry-forward allocations must be countable");
    assert_eq!(
        allocation_count, 2,
        "remapping replaces the stored allocations instead of adding to them"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn counter_allocations_are_stored_separately_and_open_the_counter_account() {
    let pool = setup_isolated_db().await;
    let source_profile = test_profile_name(&pool).await;
    let target_profile = format!("{source_profile}_next");
    provision_profile(&pool, &source_profile, false).await;
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id",
    )
    .bind(format!("counter-accountant-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .unwrap();
    let source_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: source_profile.clone(),
            period_start: "2026-01-01".into(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    ).await.unwrap();
    create_accounts(&pool, &source_profile, "EUR", &["221", "211", "602"]).await;
    post_closed(&pool, &source_profile, "BANK1000", "2026-01-15",
        lines("221", "602", "1000", "EUR"), accountant_id).await;
    post_closed(&pool, &source_profile, "CASH200", "2026-01-16",
        lines("211", "602", "200", "EUR"), accountant_id).await;
    let target_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-01-01".into(),
            previous_period_id: Some(source_period.id),
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    ).await.unwrap();
    create_accounts(&pool, &target_profile, "EUR", &["221", "211", "701"]).await;
    let counter_id = account_id(&pool, &target_profile, "701").await;
    carry(&pool, &target_profile, vec![
        ("take", text("all")),
        ("counter_account", crate::common::link_cell(counter_id)),
    ], &[("account", "under", "2")], "221").await.unwrap();
    let live = carry_forward(&pool, target_period.id).await;
    assert_eq!(live.allocations.len(), 4);
    assert_eq!(allocations(&live, "701").len(), 2);
    assert_eq!(landed(&live, "701"), "-1200");
    close_accounting_period(&pool, CloseAccountingPeriodRequest {
        revaluation_preview: String::new(), period_id: source_period.id,
    }, accountant_id).await.unwrap();
    let stored = carry_forward(&pool, target_period.id).await;
    assert!(!source(&stored).stored_at.is_empty());
    assert!(stored.allocations.iter().all(|allocation| allocation.journal_id > 0));
    let mut unlinked = stored.allocations.clone();
    for allocation in &mut unlinked { allocation.journal_id = 0; }
    assert_eq!(live.allocations, unlinked);
    let mut counters = allocations(&stored, "701");
    counters.sort_by(|left, right| left.source_account.cmp(&right.source_account));
    assert_eq!(counters.len(), 2);
    assert!(counters.iter().all(|row| row.is_counter && row.quantity.is_none()));
    assert_eq!(counters.iter().map(|row| row.source_account.as_str()).collect::<Vec<_>>(),
        vec!["211", "221"]);
    assert_eq!(counters.iter().map(|row| row.amount.as_ref().unwrap().amount.as_str()).collect::<Vec<_>>(),
        vec!["-200.00", "-1000.00"]);
    let rows = sqlx::query_as::<_, (String, Decimal, bool)>(
        "SELECT source_account, amount, is_counter FROM carryover_allocations
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND is_counter = TRUE
         ORDER BY source_account",
    ).bind(&target_profile).fetch_all(&pool).await.unwrap();
    assert_eq!(rows, vec![("211".into(), Decimal::from(-200), true),
        ("221".into(), Decimal::from(-1000), true)]);
    close_accounting_period(&pool, CloseAccountingPeriodRequest {
        revaluation_preview: String::new(), period_id: target_period.id,
    }, accountant_id).await.unwrap();
    let balances = list_period_balances(&pool, ListPeriodBalancesRequest {
        preview_revaluation: false, period_id: target_period.id,
    }).await.unwrap();
    let counter = balances.balances.iter().find(|row| row.account == "701").unwrap();
    assert_eq!(counter.opening_balance.as_ref().unwrap().amount, "-1200.00");
}

struct PostingFixture {
    pool: DatabaseContext,
    source: i64,
    target: i64,
    profile: String,
    actor: Uuid,
}

impl PostingFixture {
    async fn new() -> Self {
        let pool = setup_isolated_db().await;
        let source_profile = test_profile_name(&pool).await;
        let profile = format!("{source_profile}_posted");
        provision_profile(&pool, &source_profile, false).await;
        provision_profile(&pool, &profile, true).await;
        let actor = sqlx::query_scalar(
            "INSERT INTO users (username, role, timezone, phone_country) VALUES ('posting-accountant', 'accountant', 'Europe/Bratislava', 'SK') RETURNING id",
        ).fetch_one(&pool).await.unwrap();
        let source = configure_accounting_period(&pool, ConfigureAccountingPeriodRequest {
            profile_name: source_profile.clone(), period_start: "2026-01-01".into(),
            period_type: AccountingPeriodType::Year.into(), ..Default::default()
        }).await.unwrap().id;
        create_accounts(&pool, &source_profile, "EUR", &["211", "221", "311", "602"]).await;
        post_closed(&pool, &source_profile, "CASH", "2026-01-15", lines("211", "602", "100", "EUR"), actor).await;
        post_closed(&pool, &source_profile, "BANK", "2026-01-15", lines("221", "602", "200", "EUR"), actor).await;
        post_closed(&pool, &source_profile, "SALE", "2026-01-15", lines("311", "602", "300", "EUR"), actor).await;
        let target = configure_accounting_period(&pool, ConfigureAccountingPeriodRequest {
            profile_name: profile.clone(), period_start: "2027-01-01".into(),
            previous_period_id: Some(source), period_type: AccountingPeriodType::Year.into(),
            ..Default::default()
        }).await.unwrap().id;
        create_accounts(&pool, &profile, "EUR", &["211", "221", "311", "315", "602", "701"]).await;
        Self { pool, source, target, profile, actor }
    }

    async fn rules(&self) {
        let counter = account_id(&self.pool, &self.profile, "701").await;
        for account in ["211", "221"] {
            carry(&self.pool, &self.profile, vec![
                ("take", text("all")), ("counter_account", crate::common::link_cell(counter)),
            ], &[("account", "is", account)], account).await.unwrap();
        }
        carry_balance(&self.pool, &self.profile, "311", "311").await.unwrap();
        carry(&self.pool, &self.profile, vec![
            ("take", text("percent")), ("take_amount", crate::common::decimal_cell("50")),
        ], &[("account", "is", "602")], "602").await.unwrap();
    }

    async fn close(&self) {
        close_accounting_period(&self.pool, CloseAccountingPeriodRequest {
            period_id: self.source, revaluation_preview: String::new(),
        }, self.actor).await.unwrap();
    }

    async fn reopen(&self) {
        reopen_accounting_period(&self.pool, ReopenAccountingPeriodRequest {
            period_id: self.source,
            ..Default::default()
        }, self.actor).await.unwrap();
    }

    async fn postings(&self) -> Vec<(Option<i64>, i64, Option<i64>)> {
        sqlx::query_as("SELECT line_id, journal_id, reversal_journal_id FROM carryover_postings WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) ORDER BY id")
            .bind(&self.profile).fetch_all(&self.pool).await.unwrap()
    }

    async fn ledger(&self, account: &str) -> Decimal {
        let id = account_id(&self.pool, &self.profile, account).await;
        sqlx::query_scalar("SELECT COALESCE(SUM(COALESCE(added_amount, 0) - COALESCE(subtracted_amount, 0)), 0) FROM quantity_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND name = $2")
            .bind(&self.profile).bind(format!("accounts:{id}")).fetch_one(&self.pool).await.unwrap()
    }

    /// Balances exist only for a closed year, so the target year is closed to read
    /// them and reopened afterwards. While the source year is open the target year
    /// cannot close, so only the ledger is checked.
    async fn assert_opening(&self, account: &str, expected: &str) {
        let source_closed: bool = sqlx::query_scalar("SELECT status = 'closed' FROM periods WHERE id = $1")
            .bind(self.source).fetch_one(&self.pool).await.unwrap();
        if !source_closed {
            assert_eq!(self.ledger(account).await, expected.parse::<Decimal>().unwrap());
            return;
        }
        close_accounting_period(&self.pool, CloseAccountingPeriodRequest {
            period_id: self.target, revaluation_preview: String::new(),
        }, self.actor).await.unwrap();
        let balances = list_period_balances(&self.pool, ListPeriodBalancesRequest {
            period_id: self.target, preview_revaluation: false,
        }).await.unwrap();
        reopen_accounting_period(&self.pool, ReopenAccountingPeriodRequest {
            period_id: self.target,
            ..Default::default()
        }, self.actor).await.unwrap();
        let balance = balances.balances.iter().find(|balance| balance.account == account).unwrap();
        assert_eq!(balance.opening_balance.as_ref().unwrap().amount, expected);
        assert_eq!(balance.closing_balance.as_ref().unwrap().amount, expected);
        assert_eq!(balance.period_debit.as_ref().unwrap().amount, "0.00");
        assert_eq!(balance.period_credit.as_ref().unwrap().amount, "0.00");
        assert_eq!(self.ledger(account).await, expected.parse::<Decimal>().unwrap());
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_forward_posts_counter_rules_and_one_shared_entry() {
    let f = PostingFixture::new().await;
    f.rules().await;
    f.assert_opening("311", "0.00").await;
    assert!(carry_forward(&f.pool, f.target).await.allocations.iter().all(|allocation| allocation.journal_id == 0));
    f.close().await;
    let postings = f.postings().await;
    assert_eq!(postings.len(), 3);
    assert_eq!(postings.iter().filter(|(line, _, _)| line.is_none()).count(), 1);
    assert!(postings.iter().all(|(_, _, reversal)| reversal.is_none()));
    let report = carry_forward(&f.pool, f.target).await;
    assert!(report.allocations.iter().all(|allocation| postings.iter().any(|(_, journal, _)| *journal == allocation.journal_id)));
    let shared = postings.iter().find(|(line, _, _)| line.is_none()).unwrap().1;
    for allocation in &report.allocations {
        let expected = if ["311", "602"].contains(&allocation.target_account.as_str()) {
            shared
        } else {
            postings.iter().find(|(line, _, _)| *line == Some(allocation.line_id)).unwrap().1
        };
        assert_eq!(allocation.journal_id, expected);
    }
    for (account, expected) in [("211", "100.00"), ("221", "200.00"), ("311", "300.00"), ("602", "-300.00"), ("701", "-300.00")] {
        f.assert_opening(account, expected).await;
    }
    let journals: Vec<(Decimal, Decimal, bool, Date)> = sqlx::query_as(
        "SELECT journal.total_debit, journal.total_credit, journal.closed_at IS NOT NULL, MIN(line.posting_date) FROM journal_books journal JOIN journal_lines line ON line.journal_book_id = journal.id WHERE journal.id = ANY($1) GROUP BY journal.id",
    ).bind(postings.iter().map(|(_, journal, _)| *journal).collect::<Vec<_>>())
        .fetch_all(&f.pool).await.unwrap().into_iter()
        .map(|(debit, credit, closed, date): (Decimal, Decimal, bool, jiff_sqlx::Date)| (debit, credit, closed, date.to_jiff())).collect();
    assert_eq!(journals.len(), 3);
    assert!(journals.iter().all(|(debit, credit, closed, date)| debit == credit && *closed && *date == Date::new(2027, 1, 1).unwrap()));
}

/// A long import into the next year holds the balances the openings are added to.
#[tokio::test]
#[serial_test::serial]
async fn carry_forward_that_waits_too_long_refuses_the_close() {
    let f = PostingFixture::new().await;
    f.rules().await;
    let account = account_id(&f.pool, &f.profile, "311").await;
    let mut import = f.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("{}\u{1f}accounts:{account}", f.profile)).execute(&mut *import).await.unwrap();
    let options = (*f.pool.connect_options()).clone().options([("lock_timeout", "300ms")]);
    let limited = DatabaseContext::uncached(
        sqlx::postgres::PgPoolOptions::new().max_connections(2).connect_with(options).await.unwrap(),
    );
    let error = close_accounting_period(&limited, CloseAccountingPeriodRequest {
        period_id: f.source, revaluation_preview: String::new(),
    }, f.actor).await.unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded, "{}", error.message());
    let open: bool = sqlx::query_scalar("SELECT status = 'open' FROM periods WHERE id = $1")
        .bind(f.source).fetch_one(&f.pool).await.unwrap();
    assert!(open);
    assert!(f.postings().await.is_empty());
    limited.pool().close().await;
    import.rollback().await.unwrap();
    f.close().await;
    assert_eq!(f.postings().await.len(), 3);
}

#[tokio::test]
#[serial_test::serial]
async fn carry_forward_reopen_reverses_and_reclose_posts_once() {
    let f = PostingFixture::new().await;
    f.rules().await;
    f.close().await;
    f.reopen().await;
    assert!(f.postings().await.iter().all(|(_, _, reversal)| reversal.is_some()));
    for account in ["211", "221", "311", "602", "701"] { f.assert_opening(account, "0.00").await; }
    assert!(carry_forward(&f.pool, f.target).await.allocations.iter().all(|allocation| allocation.journal_id == 0));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM carryover_allocations WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)")
        .bind(&f.profile).fetch_one(&f.pool).await.unwrap();
    assert_eq!(count, 0);
    f.close().await;
    let postings = f.postings().await;
    assert_eq!(postings.len(), 6);
    assert_eq!(postings.iter().filter(|(_, _, reversal)| reversal.is_none()).count(), 3);
    f.assert_opening("311", "300.00").await;
    f.assert_opening("701", "-300.00").await;
}

#[tokio::test]
#[serial_test::serial]
async fn carry_forward_closed_source_rule_edit_reverses_and_reposts() {
    let f = PostingFixture::new().await;
    let rule = carry_balance(&f.pool, &f.profile, "311", "311").await.unwrap();
    carry_balance(&f.pool, &f.profile, "602", "602").await.unwrap();
    carry_balance(&f.pool, &f.profile, "211", "211").await.unwrap();
    carry_balance(&f.pool, &f.profile, "221", "221").await.unwrap();
    f.close().await;
    let original = f.postings().await[0].1;
    let target = account_id(&f.pool, &f.profile, "315").await;
    let revision: i64 = sqlx::query_scalar("SELECT row_revision FROM carryover_lines WHERE id = $1")
        .bind(rule.line_id).fetch_one(&f.pool).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    server::tables_data::put_table_data_for_actor_timezone(&f.pool,
        common::proto::kompress::tables_data::PutTableDataRequest {
            profile_name: f.profile.clone(), table_name: LINES.into(), id: rule.line_id,
            expected_revision: revision,
            data: common::cell_input::value_writes([("target_account".into(), crate::common::link_cell(target))]),
        }, f.actor, &indexer, "Europe/Bratislava", Some("SK"),
    ).await.unwrap();
    let postings = f.postings().await;
    assert_eq!(postings.len(), 2);
    assert_eq!(postings[0].1, original);
    assert!(postings[0].2.is_some());
    assert!(postings[1].2.is_none());
    f.assert_opening("311", "0.00").await;
    f.assert_opening("315", "300.00").await;
}

#[tokio::test]
#[serial_test::serial]
async fn carry_forward_unbalanced_transfer_posts_nothing() {
    let f = PostingFixture::new().await;
    let counter = account_id(&f.pool, &f.profile, "701").await;
    carry(&f.pool, &f.profile, vec![("take", text("all")), ("counter_account", crate::common::link_cell(counter))],
        &[("account", "is", "211")], "211").await.unwrap();
    carry_balance(&f.pool, &f.profile, "311", "311").await.unwrap();
    f.close().await;
    assert!(f.postings().await.is_empty());
    let report = carry_forward(&f.pool, f.target).await;
    let problem = report.problems.iter().find(|problem| problem.kind == i32::from(CarryForwardProblemKind::Unbalanced)).unwrap();
    assert_eq!(problem.amount.as_ref().unwrap().amount, "300.00");
    assert_eq!(problem.amount.as_ref().unwrap().currency, "EUR");
    assert!(report.allocations.iter().all(|allocation| allocation.journal_id == 0));
    f.assert_opening("211", "0.00").await;
    f.assert_opening("311", "0.00").await;
}

#[tokio::test]
#[serial_test::serial]
async fn carry_forward_generated_postings_and_reversals_refuse_manual_changes() {
    let f = PostingFixture::new().await;
    f.rules().await;
    f.close().await;
    f.reopen().await;
    let postings = f.postings().await;
    for journal in postings.iter().flat_map(|(_, journal, reversal)| [*journal, reversal.unwrap()]) {
        let line: i64 = sqlx::query_scalar("SELECT id FROM journal_lines WHERE journal_book_id = $1 ORDER BY id LIMIT 1")
            .bind(journal).fetch_one(&f.pool).await.unwrap();
        let error = server::modules::accounting::soft_delete_journal_line(&f.pool,
            common::proto::kompress::accounting::SoftDeleteJournalLineRequest {
                profile_name: f.profile.clone(), journal_id: journal, journal_line_id: line,
            },
        ).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        let error = correct_journal(&f.pool, CorrectJournalRequest {
            profile_name: f.profile.clone(), journal_id: journal, tax_point_date: "2027-01-01".into(),
            corrections: vec![JournalLineCorrection {
                journal_line_id: line, replacement: Some(JournalLineInput {
                    account: "211".into(), side: JournalSide::Debit.into(), amount: money("1", "EUR"),
                    description: String::new(), conversion_options: None,
                }), currency: "EUR".into(), correction_reason: "manual change".into(),
            }],
        }, f.actor).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
    }
}

#[tokio::test]
async fn years_without_carry_manual_open_at_zero_and_never_query_carry_storage() {
    let pool = setup_isolated_db().await;
    let source_profile = test_profile_name(&pool).await;
    let target_profile = format!("{source_profile}_next");
    for profile in [&source_profile, &target_profile] {
        provision_accounting(&pool, profile).await;
        create_accounts(&pool, profile, "EUR", &["311", "321"]).await;
    }
    let actor: Uuid = sqlx::query_scalar(
        "INSERT INTO users (username, role, timezone, phone_country)
         VALUES ('disabled-carry-accountant', 'accountant', 'Europe/Bratislava', 'SK') RETURNING id",
    ).fetch_one(&pool).await.unwrap();
    let source = configure_accounting_period(&pool, ConfigureAccountingPeriodRequest {
        profile_name: source_profile.clone(),
        period_start: "2026-01-01".into(),
        period_type: AccountingPeriodType::Year.into(),
        ..Default::default()
    }).await.unwrap();
    let target = configure_accounting_period(&pool, ConfigureAccountingPeriodRequest {
        profile_name: target_profile.clone(),
        period_start: "2027-01-01".into(),
        previous_period_id: Some(source.id),
        period_type: AccountingPeriodType::Year.into(),
        ..Default::default()
    }).await.unwrap();
    // Without the module its tables do not exist, so any accidental read fails.
    let carry_tables: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pg_tables WHERE tablename LIKE 'carryover%'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(carry_tables, 0);
    post_closed(&pool, &source_profile, "NOCARRY100", "2026-01-15",
        lines("311", "321", "100", "EUR"), actor).await;
    for closed in [false, true] {
        if closed {
            close_accounting_period(&pool, CloseAccountingPeriodRequest {
                period_id: source.id, revaluation_preview: String::new(),
            }, actor).await.unwrap();
        }
        let error = list_carry_forward(&pool, ListCarryForwardRequest { target_period_id: target.id })
            .await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert!(error.message().contains("carry_manual"));
    }
    // Balances exist only for a closed year.
    close_accounting_period(&pool, CloseAccountingPeriodRequest {
        period_id: target.id, revaluation_preview: String::new(),
    }, actor).await.unwrap();
    let balances = list_period_balances(&pool, ListPeriodBalancesRequest {
        period_id: target.id, preview_revaluation: false,
    }).await.unwrap();
    assert!(!balances.balances.is_empty());
    assert!(balances.balances.iter().all(|balance|
        balance.opening_balance.as_ref().unwrap().amount.parse::<Decimal>().unwrap().is_zero()
        && balance.closing_balance.as_ref().unwrap().amount.parse::<Decimal>().unwrap().is_zero()));
    reopen_accounting_period(&pool, ReopenAccountingPeriodRequest { period_id: target.id, ..Default::default() }, actor)
        .await.unwrap();
    reopen_accounting_period(&pool, ReopenAccountingPeriodRequest { period_id: source.id, ..Default::default() }, actor)
        .await.unwrap();
}

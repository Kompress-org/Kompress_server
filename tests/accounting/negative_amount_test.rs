//! Debit and credit amounts are signed: a line keeps the side the caller chose
//! and may carry a negative amount, which is a contra movement on that side.
//! Only zero is rejected, because it moves nothing.

use crate::common::close_balance_only_fixture as close_accounting_period;
use server::db::DatabaseContext;
use crate::common::setup_isolated_db;
use common::proto::komp_ac::accounting::{
    AccountingPeriodStatus, AccountingPeriodType, CloseAccountingPeriodRequest,
    CloseJournalRequest, ConfigureAccountingPeriodRequest, JournalLineInput, JournalSide,
    ListPeriodBalancesRequest, PostJournalRequest,
};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::komp_ac::tables_data::tables_data_server::TablesData;
use common::proto::komp_ac::tables_data::{
    BeginTableDataImportRequest, CommitTableDataImportRequest, GetTableDataByPositionRequest,
    GetTableDataCountRequest, PostTableDataRequest, RowNavigationMode, StageTableDataImportRequest,
    TableDataImportRow,
};
use prost_types::Value;
use prost_types::value::Kind;
use rust_decimal::Decimal;
use server::modules::accounting::{
    close_journal, configure_accounting_period, list_period_balances,
    post_journal,
};
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::tables_data::grpc::TablesDataService;
use server::tables_data::{get_table_data_by_position, get_table_data_count, post_table_data};
use sqlx::Row;
use tonic::{Code, Request};
use uuid::Uuid;

fn text_value(value: &str) -> Value {
    Value {
        kind: Some(Kind::StringValue(value.to_string())),
    }
}

fn bool_value(value: bool) -> Value {
    Value {
        kind: Some(Kind::BoolValue(value)),
    }
}

fn import_request<T>(actor_id: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(server::auth::jwt::Claims {
        sub: actor_id,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
        .extensions_mut()
        .insert(server::auth::middleware::AuthenticatedUser {
            id: actor_id,
            role: server::auth::rbac::SUPERADMIN.to_string(),
        });
    request
}

async fn import_contract_revision(pool: &DatabaseContext, profile_name: &str, table_name: &str) -> i64 {
    sqlx::query_scalar(
        r#"SELECT definition.import_revision
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_one(pool)
    .await
    .expect("import contract revision must exist")
}

/// The account catalogue is a dynamic table, so defining one provisions the
/// profile's books and the accounts themselves are rows in it.
async fn setup_accounting_db(accounts: &[&str]) -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let profile_name = format!("neg_{}", Uuid::new_v4().simple());
    crate::common::enable_profile_modules(&pool, &profile_name, &["accounting", "exchange_rates"]).await;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            accounting_currency: "EUR".into(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
            columns: vec![ColumnDefinition {
                name: "code".into(),
                field_type: "account".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["code".into()],
            ..Default::default()
        },
    )
    .await
    .expect("the account catalogue must provision the profile's books");

    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    for account in accounts {
        post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "chart_of_accounts".into(),
                data: std::collections::HashMap::from([("code".into(), text_value(account))]),
                inventory_review: None,
            },
            &indexer_tx,
        )
        .await
        .expect("test account must be created");
    }
    (pool, profile_name)
}

#[tokio::test]
#[serial]
async fn duplicate_account_path_returns_already_exists() {
    let (pool, profile_name) = setup_accounting_db(&["501/100"]).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);

    let duplicate = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name,
            table_name: "chart_of_accounts".into(),
            data: std::collections::HashMap::from([("code".into(), text_value("501/100"))]),
            inventory_review: None,
        },
        &indexer_tx,
    )
    .await
    .expect_err("a duplicate account path must be rejected");

    assert_eq!(duplicate.code(), Code::AlreadyExists);
    assert_eq!(duplicate.message(), "Account path '501/100' already exists");
}

#[tokio::test]
#[serial]
async fn imported_deleted_duplicates_restore_safely_and_keep_navigation_exact() {
    let (pool, profile_name) = setup_accounting_db(&[]).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&pool)
        .await
        .expect("test superadmin must exist");
    let service = TablesDataService {
        db_pool: pool.clone(),
        indexer_tx,
    };
    let deleted_account = || TableDataImportRow {
        data: std::collections::HashMap::from([
            ("code".into(), text_value("000")),
            ("deleted".into(), bool_value(true)),
        ]),
        account_match: common::proto::komp_ac::tables_data::ImportAccountMatch::Path as i32, link_display_columns: Vec::new(),
    };
    let expected_table_revision =
        import_contract_revision(&pool, &profile_name, "chart_of_accounts").await;
    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: profile_name.clone(),
            },
        ))
        .await
        .expect("import must begin")
        .into_inner()
        .import_id;
    service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: "chart_of_accounts".into(),
                rows: vec![deleted_account(), deleted_account()],
                expected_table_revision,
            },
        ))
        .await
        .expect("duplicate deleted accounts must stage");
    let committed = service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest { import_id, inventory_review: None },
        ))
        .await
        .expect("duplicate deleted accounts must import")
        .into_inner();
    assert_eq!(committed.inserted_rows, 2);

    let table = format!(r#""{}"."chart_of_accounts""#, profile_name.replace('"', "\"\""));
    let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {table} ORDER BY id"
    )))
    .fetch_all(&pool)
    .await
    .expect("imported account ids must be readable");
    assert_eq!(ids.len(), 2);
    let first_id = ids[0];
    let second_id = ids[1];

    let count = get_table_data_count(
        &pool,
        GetTableDataCountRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
        },
    )
    .await
    .expect("navigation count must be readable");
    assert_eq!(count.count, 0, "already-deleted imports must not be visible");
    let no_position = get_table_data_by_position(
        &pool,
        GetTableDataByPositionRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
            position: 1,
            record_id: 0,
            navigation_mode: RowNavigationMode::Position as i32,
        },
    )
    .await
    .expect_err("a table containing only deleted imports has no first position");
    assert_eq!(no_position.code(), Code::NotFound);

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET deleted = FALSE WHERE id = $1"
    )))
    .bind(first_id)
    .execute(&pool)
    .await
    .expect("one deleted account may be restored");

    let restored = get_table_data_by_position(
        &pool,
        GetTableDataByPositionRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
            position: 1,
            record_id: 0,
            navigation_mode: RowNavigationMode::Position as i32,
        },
    )
    .await
    .expect("the restored account must occupy the first visible position");
    assert_eq!(restored.data["id"], first_id.to_string());
    assert_eq!(restored.navigation.unwrap().total, 1);

    let conflict = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET deleted = FALSE WHERE id = $1"
    )))
    .bind(second_id)
    .execute(&pool)
    .await
    .expect_err("PostgreSQL must prevent restoring a second active copy");
    let database_error = conflict
        .as_database_error()
        .expect("restoring the duplicate must be a database constraint failure");
    assert_eq!(database_error.code().as_deref(), Some("23505"));
    assert_eq!(
        database_error.constraint(),
        Some("account_catalog_account_unique")
    );

    let count_after_conflict = get_table_data_count(
        &pool,
        GetTableDataCountRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
        },
    )
    .await
    .expect("navigation count must survive a failed restore");
    assert_eq!(count_after_conflict.count, 1);

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET deleted = TRUE WHERE id = $1"
    )))
    .bind(first_id)
    .execute(&pool)
    .await
    .expect("deleting the active copy must release its unique value");
    let empty_count = get_table_data_count(
        &pool,
        GetTableDataCountRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
        },
    )
    .await
    .expect("navigation count must reflect the deletion");
    assert_eq!(empty_count.count, 0);

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET deleted = FALSE WHERE id = $1"
    )))
    .bind(second_id)
    .execute(&pool)
    .await
    .expect("the other copy may be restored after the active copy is deleted");
    let replacement = get_table_data_by_position(
        &pool,
        GetTableDataByPositionRequest {
            profile_name,
            table_name: "chart_of_accounts".into(),
            position: 1,
            record_id: 0,
            navigation_mode: RowNavigationMode::Position as i32,
        },
    )
    .await
    .expect("the replacement active copy must occupy the first position");
    assert_eq!(replacement.data["id"], second_id.to_string());
    assert_eq!(replacement.navigation.unwrap().total, 1);
}

async fn create_accountant(pool: &DatabaseContext, username: &str) -> Uuid {
    sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .bind(username)
    .fetch_one(pool)
    .await
    .expect("accountant must be created")
}

fn line(side: JournalSide, account: &str, amount: &str) -> JournalLineInput {
    JournalLineInput {
        side: side.into(),
        account: account.to_string(),
        amount: amount.to_string(),
        description: String::new(),
        conversion_options: None,
    }
}

async fn journal_totals(
    pool: &DatabaseContext,
    profile_name: &str,
    journal_id: i64,
) -> (String, String, String) {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT total_debit::TEXT AS total_debit,
                  total_credit::TEXT AS total_credit,
                  balance::TEXT AS balance
           FROM (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}'))
           WHERE id = $1"#
    )))
    .bind(journal_id)
    .fetch_one(pool)
    .await
    .expect("journal totals must be readable");
    (
        row.get::<String, _>("total_debit"),
        row.get::<String, _>("total_credit"),
        row.get::<String, _>("balance"),
    )
}

async fn root_account_sides(pool: &DatabaseContext, profile_name: &str, segment: &str) -> (String, String) {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT debit::TEXT AS debit, credit::TEXT AS credit
           FROM (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}'))
           WHERE segment = $1 AND parent_account_id IS NULL"#
    )))
    .bind(segment)
    .fetch_one(pool)
    .await
    .expect("tracked account must be readable");
    (
        row.get::<String, _>("debit"),
        row.get::<String, _>("credit"),
    )
}

#[tokio::test]
#[serial]
async fn negative_lines_keep_their_side_and_close_when_the_signed_totals_match() {
    let (pool, profile_name) = setup_accounting_db(&["221", "311"]).await;
    let accountant_id = create_accountant(&pool, "negative-line-closer").await;

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Reversal of a cash receipt".to_string(),
            journal_name: "NEG01".to_string(),
            lines: vec![
                line(JournalSide::Debit, "221", "-1000"),
                line(JournalSide::Credit, "311", "-1000"),
            ],
            accounting_date: String::new(),
        },
    )
    .await
    .expect("a wholly negative posting must be accepted");

    assert_eq!(
        journal_totals(&pool, &profile_name, journal.id).await,
        ("-1000".to_string(), "-1000".to_string(), "0".to_string())
    );

    let stored = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT side, amount::TEXT AS amount
           FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}'))
           WHERE journal_entry_id = $1
           ORDER BY line_number"#
    )))
    .bind(journal.id)
    .fetch_all(&pool)
    .await
    .expect("journal lines must be readable");
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0].get::<String, _>("side"), "debit");
    assert_eq!(stored[0].get::<String, _>("amount"), "-1000");
    assert_eq!(stored[1].get::<String, _>("side"), "credit");
    assert_eq!(stored[1].get::<String, _>("amount"), "-1000");

    // A negative debit stays a debit movement: it lands in the debit column of
    // the tracked account with a negative sign, not in the credit column.
    assert_eq!(
        root_account_sides(&pool, &profile_name, "221").await,
        ("-1000".to_string(), "0".to_string())
    );
    assert_eq!(
        root_account_sides(&pool, &profile_name, "311").await,
        ("0".to_string(), "-1000".to_string())
    );

    let closed = close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("equal negative totals are balanced and must close");
    assert!(closed.closed);

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn a_contra_line_reduces_the_total_of_its_own_side() {
    let (pool, profile_name) = setup_accounting_db(&["311", "604"]).await;
    let accountant_id = create_accountant(&pool, "contra-line-closer").await;

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Invoice with a debit correction".to_string(),
            journal_name: "NEG02".to_string(),
            lines: vec![
                line(JournalSide::Debit, "311", "120"),
                line(JournalSide::Debit, "311", "-20"),
                line(JournalSide::Credit, "604", "100"),
            ],
            accounting_date: String::new(),
        },
    )
    .await
    .expect("a contra debit must be accepted alongside positive lines");

    assert_eq!(
        journal_totals(&pool, &profile_name, journal.id).await,
        ("100".to_string(), "100".to_string(), "0".to_string())
    );
    assert_eq!(
        root_account_sides(&pool, &profile_name, "311").await,
        ("100".to_string(), "0".to_string())
    );

    let closed = close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("the contra line leaves the journal balanced");
    assert!(closed.closed);

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn a_zero_line_posts_beside_a_line_that_moves_value() {
    let (pool, profile_name) = setup_accounting_db(&["311", "604"]).await;
    let accountant_id = create_accountant(&pool, "zero-line-closer").await;

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Invoice with an unused line".to_string(),
            journal_name: "NEG03".to_string(),
            lines: vec![
                line(JournalSide::Debit, "311", "120"),
                line(JournalSide::Credit, "604", "0"),
                line(JournalSide::Credit, "604", "120"),
            ],
            accounting_date: String::new(),
        },
    )
    .await
    .expect("a zero line is valid while another line moves value");

    assert_eq!(journal.lines.len(), 3);
    let amounts = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        r#"SELECT amount::TEXT
           FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}'))
           WHERE journal_entry_id = $1
           ORDER BY line_number"#
    )))
    .bind(journal.id)
    .fetch_all(&pool)
    .await
    .expect("journal lines must be readable");
    assert_eq!(amounts, vec!["120", "0", "120"]);
    assert_eq!(
        journal_totals(&pool, &profile_name, journal.id).await,
        ("120".to_string(), "120".to_string(), "0".to_string())
    );

    let closed = close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("the zero line does not unbalance the journal");
    assert!(closed.closed);

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn a_posting_that_moves_nothing_is_rejected() {
    let (pool, profile_name) = setup_accounting_db(&["311", "604"]).await;

    let error = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Empty movement".to_string(),
            journal_name: "NEG07".to_string(),
            lines: vec![
                line(JournalSide::Debit, "311", "0"),
                line(JournalSide::Credit, "604", "0"),
            ],
            accounting_date: String::new(),
        },
    )
    .await
    .expect_err("a posting whose every line is zero must fail");
    assert_eq!(error.code(), Code::InvalidArgument);
    assert!(
        error.message().contains("must move a nonzero amount"),
        "unexpected message: {}",
        error.message()
    );

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn accounting_table_rows_post_negative_amounts_on_the_column_they_were_entered_in() {
    let (pool, profile_name) = setup_accounting_db(&["311", "604"]).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            accounting_currency: "EUR".into(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
            profile_name: profile_name.clone(),
            table_name: "journal_rows".to_string(),
            columns: vec![ColumnDefinition {
                linked_value: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                rounding: MoneyRounding::None.into(),
                currency: "EUR".to_string(),
            }],
            row_display_columns: vec!["name".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("accounting table must be created");

    for (account, side) in [("311", "debit"), ("604", "credit")] {
        post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "journal_rows".to_string(),
                data: std::collections::HashMap::from([
                    ("name".to_string(), text_value("NEG04")),
                    ("tax_point_date".to_string(), text_value("2026-01-15")),
                    ("account".to_string(), text_value(account)),
                    (side.to_string(), text_value("-120.00")),
                ]),
                inventory_review: None,
            },
            &indexer_tx,
        )
        .await
        .expect("a negative accounting row must create one journal line");
    }

    let journal_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) WHERE journal_name = $1"#
    )))
    .bind("NEG04")
    .fetch_one(&pool)
    .await
    .expect("journal must exist");
    let (debit, credit, balance) = journal_totals(&pool, &profile_name, journal_id).await;
    assert_eq!(Decimal::from_str_exact(&debit).unwrap(), Decimal::from(-120));
    assert_eq!(Decimal::from_str_exact(&credit).unwrap(), Decimal::from(-120));
    assert_eq!(Decimal::from_str_exact(&balance).unwrap(), Decimal::ZERO);

    // A zero typed in the column the row does not use is not a posting on that
    // side: the nonzero column still decides the line's side.
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "journal_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("NEG08")),
                ("tax_point_date".to_string(), text_value("2026-01-15")),
                ("account".to_string(), text_value("604")),
                ("debit".to_string(), text_value("0")),
                ("credit".to_string(), text_value("-120.00")),
            ]),
            inventory_review: None,
        },
        &indexer_tx,
    )
    .await
    .expect("a zero beside a nonzero amount must post the nonzero side");
    let mixed_line = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.side, line.amount::TEXT AS amount
           FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) line
           JOIN (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) journal
             ON journal.id = line.journal_entry_id
           WHERE journal.journal_name = 'NEG08'"#
    )))
    .fetch_one(&pool)
    .await
    .expect("the mixed row must post exactly one line");
    assert_eq!(mixed_line.get::<String, _>("side"), "credit");
    assert_eq!(
        Decimal::from_str_exact(&mixed_line.get::<String, _>("amount")).unwrap(),
        Decimal::from(-120)
    );

    let zero_row = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "journal_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("NEG05")),
                ("tax_point_date".to_string(), text_value("2026-01-15")),
                ("account".to_string(), text_value("311")),
                ("debit".to_string(), text_value("0")),
                ("credit".to_string(), text_value("0")),
            ]),
            inventory_review: None,
        },
        &indexer_tx,
    )
    .await
    .expect_err("a row that is zero on both sides must not post a journal line");
    assert_eq!(zero_row.code(), Code::InvalidArgument);

    let rolled_back = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*) FROM (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) WHERE journal_name = $1"#
    )))
    .bind("NEG05")
    .fetch_one(&pool)
    .await
    .expect("journal count must be readable");
    assert_eq!(rolled_back, 0);

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn a_failed_import_rolls_back_source_rows_journals_and_ledger_lines() {
    let (pool, profile_name) = setup_accounting_db(&["311"]).await;
    let (indexer_tx, mut indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            accounting_currency: "EUR".into(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
            profile_name: profile_name.clone(),
            table_name: "atomic_journal_rows".to_string(),
            columns: vec![ColumnDefinition {
                linked_value: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                rounding: MoneyRounding::None.into(),
                currency: "EUR".to_string(),
            }],
            row_display_columns: vec!["name".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("accounting table must be created");

    let row = |name: &str, debit: &str, credit: &str| TableDataImportRow {
        data: std::collections::HashMap::from([
            ("name".to_string(), text_value(name)),
            ("tax_point_date".to_string(), text_value("2026-01-15")),
            ("account".to_string(), text_value("311")),
            ("debit".to_string(), text_value(debit)),
            ("credit".to_string(), text_value(credit)),
        ]),
        account_match: common::proto::komp_ac::tables_data::ImportAccountMatch::Path as i32, link_display_columns: Vec::new(),
    };
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let actor_id: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'")
        .fetch_one(&pool)
        .await
        .expect("test superadmin must exist");
    let service = TablesDataService {
        db_pool: pool.clone(),
        indexer_tx,
    };
    let expected_table_revision =
        import_contract_revision(&pool, &profile_name, "atomic_journal_rows").await;
    let import_id = service
        .begin_table_data_import(import_request(
            actor_id,
            BeginTableDataImportRequest {
                profile_name: profile_name.clone(),
            },
        ))
        .await
        .expect("import session must begin")
        .into_inner()
        .import_id;
    service
        .stage_table_data_import(import_request(
            actor_id,
            StageTableDataImportRequest {
                import_id: import_id.clone(),
                table_name: "atomic_journal_rows".to_string(),
                rows: vec![row("ATOMIC01", "10.00", "0"), row("ATOMIC02", "0", "0")],
                expected_table_revision,
            },
        ))
        .await
        .expect("rows must stage without changing profile data");
    service
        .commit_table_data_import(import_request(
            actor_id,
            CommitTableDataImportRequest { import_id, inventory_review: None },
        ))
        .await
        .expect_err("the zero-value second row must reject the complete import");

    let source_rows = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*) FROM "{profile_name}"."atomic_journal_rows""#
    )))
    .fetch_one(&pool)
    .await
    .expect("source rows must be countable");
    let journals = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*) FROM (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}'))
           WHERE journal_name IN ('ATOMIC01', 'ATOMIC02')"#
    )))
    .fetch_one(&pool)
    .await
    .expect("journals must be countable");
    let lines = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*) FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) line
           JOIN (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) journal ON journal.id = line.journal_entry_id
           WHERE journal.journal_name IN ('ATOMIC01', 'ATOMIC02')"#
    )))
    .fetch_one(&pool)
    .await
    .expect("ledger lines must be countable");

    assert_eq!(source_rows, 0);
    assert_eq!(journals, 0);
    assert_eq!(lines, 0);
    assert!(indexer_rx.try_recv().is_err());
    pool.close().await;
}

#[tokio::test]
#[serial]
async fn a_closed_period_freezes_negative_activity_totals() {
    let (pool, profile_name) = setup_accounting_db(&["221", "311"]).await;
    let accountant_id = create_accountant(&pool, "negative-period-closer").await;

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "January reversal".to_string(),
            journal_name: "NEG06".to_string(),
            lines: vec![
                line(JournalSide::Debit, "221", "-1000"),
                line(JournalSide::Credit, "311", "-1000"),
            ],
            accounting_date: "2027-01-15".to_string(),
        },
    )
    .await
    .expect("negative journal must post into the open period");
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("balanced negative journal must close");

    let period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            period_type: AccountingPeriodType::Month as i32,
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .expect("period must configure");
    let closed = close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: period.id,
        },
        accountant_id,
    )
    .await
    .expect("a period whose activity is negative must still close");
    assert_eq!(closed.status, AccountingPeriodStatus::Closed as i32);

    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: period.id,
        },
    )
    .await
    .expect("frozen balances must load");
    let cash = balances
        .balances
        .iter()
        .find(|balance| balance.account == "221")
        .expect("cash balance must exist");
    assert_eq!(cash.period_debit, "-1000");
    assert_eq!(cash.period_credit, "0");
    assert_eq!(cash.closing_balance, "-1000");

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn account_import_modes_validate_ids_and_preserve_numeric_paths() {
    use common::proto::komp_ac::tables_data::{AbortTableDataImportRequest, ImportAccountMatch};
    use server::modules::accounting::resolve_external_account_id;

    async fn import_one(
        service: &TablesDataService,
        actor: Uuid,
        profile: &str,
        revision: i64,
        row: TableDataImportRow,
    ) -> Result<(), tonic::Status> {
        let id = service.begin_table_data_import(import_request(actor, BeginTableDataImportRequest {
            profile_name: profile.into(),
        })).await?.into_inner().import_id;
        let result = async {
            service.stage_table_data_import(import_request(actor, StageTableDataImportRequest {
                import_id: id.clone(), table_name: "account_imports".into(), rows: vec![row],
                expected_table_revision: revision,
            })).await?;
            service.commit_table_data_import(import_request(actor, CommitTableDataImportRequest {
                import_id: id.clone(),
                inventory_review: None,
            })).await?;
            Ok(())
        }.await;
        if result.is_err() {
            service.abort_table_data_import(import_request(actor, AbortTableDataImportRequest { import_id: id })).await?;
        }
        result
    }

    let (pool, profile) = setup_accounting_db(&["221/20/1"]).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(128);
    let account_id = resolve_external_account_id(&pool, &profile, "221/20/1", "EUR").await.unwrap();
    let numeric_path = account_id.to_string();
    for (path, currency, deleted) in [
        (numeric_path.as_str(), "EUR", false), ("900", "USD", false), ("901", "EUR", true),
    ] {
        post_table_data(&pool, PostTableDataRequest {
            profile_name: profile.clone(), table_name: "chart_of_accounts".into(),
            data: std::collections::HashMap::from([
                ("code".into(), text_value(path)), ("Account currency".into(), text_value(currency)),
                ("deleted".into(), bool_value(deleted)),
            ]),
            inventory_review: None,
        }, &indexer_tx).await.unwrap();
    }
    let usd_id = resolve_external_account_id(&pool, &profile, "900", "USD").await.unwrap();
    let inactive_id: i64 = sqlx::query_scalar(
        "SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = '901'",
    ).bind(&profile).fetch_one(&pool).await.unwrap();
    let parent_id: i64 = sqlx::query_scalar(
        "SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = '221'",
    ).bind(&profile).fetch_one(&pool).await.unwrap();
    let foreign_profile = format!("other_{}", Uuid::new_v4().simple());
    crate::common::provision_accounting(&pool, &foreign_profile).await;
    let foreign = crate::common::create_account_fixture(&pool, crate::common::AccountFixture {
        profile_name: foreign_profile, account: "221/20/1".into(), denomination_currency: "EUR".into(),
    }).await.unwrap();

    post_table_definition(&pool, PostTableDefinitionRequest {
        profile_name: profile.clone(), table_name: "account_imports".into(), accounting_currency: "EUR".into(),
        rate_source_id: "ecb".into(), foreign_currencies: vec!["USD".into(), "CZK".into()],
        columns: vec![ColumnDefinition { name: "accounting".into(), field_type: "accounting".into(), currency: "EUR".into(), ..Default::default() }],
        row_display_columns: vec!["name".into()], ..Default::default()
    }).await.unwrap();
    let descriptor = server::table_structure::get_table_import_descriptor(&pool,
        common::proto::komp_ac::table_structure::GetTableImportDescriptorRequest {
            profile_name: profile.clone(), table_name: "account_imports".into(),
        },
    ).await.unwrap();
    let account_field = descriptor.fields.iter().find(|field| field.name == "account").unwrap();
    assert!(account_field.account_reference);
    assert!(account_field.link.is_none());
    assert_eq!(account_field.storage_type, "TEXT");
    let _ = server::auth::rbac::init_rbac(&pool).await;
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin'").fetch_one(&pool).await.unwrap();
    let service = TablesDataService { db_pool: pool.clone(), indexer_tx };
    let row = |name: &str, value: &str, mode: ImportAccountMatch| TableDataImportRow {
        data: std::collections::HashMap::from([
            ("name".into(), text_value(name)), ("tax_point_date".into(), text_value("2026-01-15")),
            ("account".into(), text_value(value)), ("debit".into(), text_value("10")), ("credit".into(), text_value("0")),
        ]),
        link_display_columns: Vec::new(), account_match: mode as i32,
    };
    for (index, (value, mode, expected)) in [
        ("221/20/1", ImportAccountMatch::Path, "221/20/1"),
        (numeric_path.as_str(), ImportAccountMatch::Id, "221/20/1"),
        (numeric_path.as_str(), ImportAccountMatch::Path, numeric_path.as_str()),
    ].into_iter().enumerate() {
        import_one(&service, actor, &profile, descriptor.table_revision, row(&format!("MODE{index}"), value, mode)).await.unwrap();
        let imported = get_table_data_by_position(&pool, GetTableDataByPositionRequest {
            profile_name: profile.clone(), table_name: "account_imports".into(), position: index as i32 + 1,
            navigation_mode: RowNavigationMode::Position as i32, ..Default::default()
        }).await.unwrap();
        assert_eq!(imported.data["account"], expected);
    }
    for (id, expected) in [
        (foreign.id, Code::NotFound), (inactive_id, Code::NotFound), (parent_id, Code::NotFound),
        (usd_id, Code::FailedPrecondition), (i64::MAX, Code::NotFound),
    ] {
        let error = import_one(&service, actor, &profile, descriptor.table_revision,
            row("REJECTED", &id.to_string(), ImportAccountMatch::Id),
        ).await.unwrap_err();
        assert_eq!(error.code(), expected);
    }
    let mut invalid = row("INVALID", &numeric_path, ImportAccountMatch::Id);
    invalid.account_match = 99;
    assert_eq!(import_one(&service, actor, &profile, descriptor.table_revision, invalid).await.unwrap_err().code(), Code::InvalidArgument);
    let count = get_table_data_count(&pool, GetTableDataCountRequest {
        profile_name: profile, table_name: "account_imports".into(),
    }).await.unwrap();
    assert_eq!(count.count, 3);
}

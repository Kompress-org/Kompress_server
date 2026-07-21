use crate::common::{setup_isolated_db, test_profile_name};
use common::proto::komp_ac::accounting::{
    GetAccountingStatusRequest, JournalLineInput, JournalSide, ListUnbalancedJournalsRequest,
    LockJournalRequest, PostJournalRequest, SearchJournalsRequest, SoftDeleteJournalLineRequest,
};
use common::proto::komp_ac::tables_data::{GetTableDataRequest, PostTableDataRequest};
use common::search::JOURNAL_TABLE_NAME;
use server::accounting::{
    get_accounting_status, list_unbalanced_journals, lock_journal, post_journal,
    search_journals, soft_delete_journal_line,
};
use server::indexer::IndexCommand;
use server::tables_data::handlers::{get_table_data, post_table_data};
use sqlx::{PgPool, Row};
use tonic::Code;
use uuid::Uuid;

#[tokio::test]
#[serial]
async fn journals_are_registered_read_only_system_tables() {
    let pool = setup_isolated_db().await;
    let table_kind = sqlx::query_scalar::<_, String>(
        r#"SELECT td.table_kind
           FROM table_definitions td
           JOIN schemas schema_meta ON schema_meta.id = td.schema_id
           WHERE schema_meta.name = $1 AND td.table_name = 'journal_entries'"#,
    )
    .bind(test_profile_name(&pool).await)
    .fetch_one(&pool)
    .await
    .expect("journal system-table metadata must exist");
    assert_eq!(table_kind, "system");

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_name: "System table journal".to_string(),
            currency: "EUR".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account_code: "311".to_string(),
                amount: "1".to_string(),
                description: String::new(),
            }],
            ..Default::default()
        },
    )
    .await
    .expect("journal must be created through the accounting API");

    let row = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: test_profile_name(&pool).await,
            table_name: "journal_entries".to_string(),
            id: journal.id,
        },
    )
    .await
    .expect("journal must be readable through the generic table API");
    assert_eq!(row.row_display_column, "journal_name");
    assert_eq!(row.row_display_value, "System table journal");

    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(1);
    let error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: test_profile_name(&pool).await,
            table_name: "journal_entries".to_string(),
            ..Default::default()
        },
        &indexer_tx,
    )
    .await
    .expect_err("generic writes to system tables must be rejected");
    assert_eq!(error.code(), Code::FailedPrecondition);
}

async fn assert_journal_totals(
    pool: &PgPool,
    journal_id: i64,
    total_debit: &str,
    total_credit: &str,
    balance: &str,
    active_line_count: i64,
) {
    let row = sqlx::query(
        r#"SELECT total_debit::TEXT AS total_debit,
                  total_credit::TEXT AS total_credit,
                  balance::TEXT AS balance,
                  active_line_count
           FROM journal_entries
           WHERE id = $1"#,
    )
    .bind(journal_id)
    .fetch_one(pool)
    .await
    .expect("journal totals must be readable");

    assert_eq!(row.get::<String, _>("total_debit"), total_debit);
    assert_eq!(row.get::<String, _>("total_credit"), total_credit);
    assert_eq!(row.get::<String, _>("balance"), balance);
    assert_eq!(row.get::<i64, _>("active_line_count"), active_line_count);
}

#[tokio::test]
#[serial]
async fn journal_totals_follow_every_line_state_transition() {
    let pool = setup_isolated_db().await;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(test_profile_name(&pool).await)
        .fetch_one(&pool)
        .await
        .expect("isolated test profile must exist");
    let first_journal_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO journal_entries (schema_id, journal_name, currency, description)
           VALUES ($1, 'Sales 2026', 'EUR', 'Invoice FV-2026-001')
           RETURNING id"#,
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .expect("first journal must be created");
    let second_journal_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO journal_entries (schema_id, journal_name, currency, description)
           VALUES ($1, 'Purchases 2026', 'EUR', 'Second journal')
           RETURNING id"#,
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .expect("second journal must be created");

    assert_journal_totals(&pool, first_journal_id, "0", "0", "0", 0).await;

    sqlx::query(
        r#"INSERT INTO journal_lines
           (journal_entry_id, line_number, account_code, side, amount, description)
           VALUES
             ($1, 1, '311', 'debit', 120, 'Receivable'),
             ($1, 2, '604', 'credit', 100, 'Revenue'),
             ($1, 3, '343', 'credit', 20, 'VAT')"#,
    )
    .bind(first_journal_id)
    .execute(&pool)
    .await
    .expect("journal lines must be inserted");
    assert_journal_totals(&pool, first_journal_id, "120", "120", "0", 3).await;

    sqlx::query(
        r#"UPDATE journal_lines
           SET deleted = TRUE
           WHERE journal_entry_id = $1 AND line_number = 3"#,
    )
    .bind(first_journal_id)
    .execute(&pool)
    .await
    .expect("journal line must be soft-deleted");
    assert_journal_totals(&pool, first_journal_id, "120", "100", "-20", 2).await;

    sqlx::query(
        r#"UPDATE journal_lines
           SET deleted = FALSE, amount = 25
           WHERE journal_entry_id = $1 AND line_number = 3"#,
    )
    .bind(first_journal_id)
    .execute(&pool)
    .await
    .expect("journal line must be restored and changed");
    assert_journal_totals(&pool, first_journal_id, "120", "125", "5", 3).await;

    sqlx::query(
        r#"UPDATE journal_lines
           SET side = 'debit'
           WHERE journal_entry_id = $1 AND line_number = 3"#,
    )
    .bind(first_journal_id)
    .execute(&pool)
    .await
    .expect("journal line side must be changed");
    assert_journal_totals(&pool, first_journal_id, "145", "100", "-45", 3).await;

    sqlx::query(
        r#"UPDATE journal_lines
           SET journal_entry_id = $2
           WHERE journal_entry_id = $1 AND line_number = 3"#,
    )
    .bind(first_journal_id)
    .bind(second_journal_id)
    .execute(&pool)
    .await
    .expect("journal line must move between journals");
    assert_journal_totals(&pool, first_journal_id, "120", "100", "-20", 2).await;
    assert_journal_totals(&pool, second_journal_id, "25", "0", "-25", 1).await;

    sqlx::query(
        r#"DELETE FROM journal_lines
           WHERE journal_entry_id = $1 AND line_number = 3"#,
    )
    .bind(second_journal_id)
    .execute(&pool)
    .await
    .expect("journal line must be deleted");
    assert_journal_totals(&pool, second_journal_id, "0", "0", "0", 0).await;

    let status = get_accounting_status(
        &pool,
        GetAccountingStatusRequest {
            profile_name: test_profile_name(&pool).await,
        },
    )
    .await
    .expect("accounting status must load from materialized totals");
    assert!(!status.all_journals_balanced);
    assert_eq!(status.journal_count, 2);
    assert_eq!(status.balanced_journal_count, 1);
    assert_eq!(status.unbalanced_journal_count, 1);

    let response = list_unbalanced_journals(
        &pool,
        ListUnbalancedJournalsRequest {
            profile_name: test_profile_name(&pool).await,
            page_size: 50,
            page_token: String::new(),
            currency: String::new(),
        },
    )
    .await
    .expect("unbalanced journal queue must load from materialized totals");
    assert_eq!(response.total_unbalanced_count, 1);
    assert_eq!(response.journals.len(), 1);
    assert!(response.next_page_token.is_empty());

    let summary = &response.journals[0];
    assert_eq!(summary.journal_id, first_journal_id);
    assert_eq!(summary.journal_name, "Sales 2026");
    assert_eq!(summary.total_debit, "120");
    assert_eq!(summary.total_credit, "100");
    assert_eq!(summary.balance, "-20");
    assert_eq!(JournalSide::try_from(summary.missing_side).unwrap(), JournalSide::Credit);
    assert_eq!(summary.missing_amount, "20");
    assert_eq!(summary.active_line_count, 2);

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn post_journal_creates_with_lines_and_appends_atomically() {
    let pool = setup_isolated_db().await;
    let created = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Invoice FV-2026-001".to_string(),
            journal_name: "Sales 2026".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account_code: "311".to_string(),
                amount: "120".to_string(),
                description: "Receivable".to_string(),
            }],
        },
    )
    .await
    .expect("posting without journal_id must create the journal and first line");
    assert_eq!(created.total_debit, "120");
    assert_eq!(created.journal_name, "Sales 2026");
    assert_eq!(created.total_credit, "0");
    assert_eq!(created.balance, "-120");
    assert_eq!(created.lines.len(), 1);

    let indexing_job = sqlx::query(
        r#"SELECT table_name, row_id, operation
           FROM search_index_outbox
           WHERE table_name = $1 AND row_id = $2"#,
    )
    .bind(JOURNAL_TABLE_NAME)
    .bind(created.id)
    .fetch_one(&pool)
    .await
    .expect("journal creation must enqueue durable Tantivy indexing");
    assert_eq!(
        indexing_job.get::<String, _>("table_name"),
        JOURNAL_TABLE_NAME
    );
    assert_eq!(indexing_job.get::<i64, _>("row_id"), created.id);
    assert_eq!(indexing_job.get::<String, _>("operation"), "upsert");

    let search = search_journals(
        &pool,
        SearchJournalsRequest {
            profile_name: test_profile_name(&pool).await,
            name_query: "sales".to_string(),
            page_size: 50,
            page_token: String::new(),
        },
    )
    .await
    .expect("journal names must be searchable case-insensitively");
    assert_eq!(search.total_count, 1);
    assert_eq!(search.journals.len(), 1);
    assert_eq!(search.journals[0].journal_id, created.id);
    assert_eq!(search.journals[0].journal_name, "Sales 2026");

    let duplicate_name = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: None,
            currency: "EUR".to_string(),
            description: String::new(),
            journal_name: "Sales 2026".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account_code: "311".to_string(),
                amount: "1".to_string(),
                description: String::new(),
            }],
        },
    )
    .await
    .expect_err("journal names must be unique within a profile");
    assert_eq!(duplicate_name.code(), Code::AlreadyExists);

    let appended = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account_code: "604".to_string(),
                    amount: "100".to_string(),
                    description: "Revenue".to_string(),
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account_code: "343".to_string(),
                    amount: "20".to_string(),
                    description: "VAT".to_string(),
                },
            ],
        },
    )
    .await
    .expect("posting with journal_id must append every line");
    assert_eq!(appended.id, created.id);
    assert_eq!(appended.total_debit, "120");
    assert_eq!(appended.total_credit, "120");
    assert_eq!(appended.balance, "0");
    assert_eq!(appended.lines.len(), 3);
    assert_eq!(
        appended
            .lines
            .iter()
            .map(|line| line.line_number)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    let invalid_batch = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account_code: "311".to_string(),
                    amount: "10".to_string(),
                    description: String::new(),
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account_code: "604".to_string(),
                    amount: "0".to_string(),
                    description: String::new(),
                },
            ],
        },
    )
    .await
    .expect_err("one invalid line must reject the complete append");
    assert_eq!(invalid_batch.code(), Code::InvalidArgument);
    assert_journal_totals(&pool, created.id, "120", "120", "0", 3).await;

    let missing_journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(i64::MAX),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account_code: "311".to_string(),
                amount: "1".to_string(),
                description: String::new(),
            }],
        },
    )
    .await
    .expect_err("an unknown supplied journal_id must never create a journal");
    assert_eq!(missing_journal.code(), Code::NotFound);

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn balanced_journal_locks_only_on_request_and_stays_immutable() {
    let pool = setup_isolated_db().await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('journal-lock-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("locking accountant must be created");
    let created = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Invoice FV-2026-LOCK".to_string(),
            journal_name: "Lock test".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account_code: "311".to_string(),
                amount: "120".to_string(),
                description: "Receivable".to_string(),
            }],
        },
    )
    .await
    .expect("journal must be created unlocked");
    assert!(!created.locked);
    assert!(created.locked_at.is_empty());
    assert!(created.locked_by_user_id.is_empty());

    let unbalanced_lock = lock_journal(
        &pool,
        LockJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: created.id,
        },
        accountant_id,
    )
    .await
    .expect_err("an unbalanced journal must not be lockable");
    assert_eq!(unbalanced_lock.code(), Code::FailedPrecondition);

    let balanced = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![JournalLineInput {
                side: JournalSide::Credit.into(),
                account_code: "604".to_string(),
                amount: "120".to_string(),
                description: "Revenue".to_string(),
            }],
        },
    )
    .await
    .expect("journal must be balanceable while unlocked");
    assert_eq!(balanced.balance, "0");
    assert!(!balanced.locked, "becoming balanced must never lock automatically");

    let locked = lock_journal(
        &pool,
        LockJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: created.id,
        },
        accountant_id,
    )
    .await
    .expect("balanced journal must lock on explicit request");
    assert!(locked.locked);
    assert!(!locked.locked_at.is_empty());
    assert_eq!(locked.locked_by_user_id, accountant_id.to_string());

    let locked_again = lock_journal(
        &pool,
        LockJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: created.id,
        },
        accountant_id,
    )
    .await
    .expect("locking an already locked journal must be idempotent");
    assert_eq!(locked_again.locked_at, locked.locked_at);
    assert_eq!(locked_again.locked_by_user_id, locked.locked_by_user_id);

    let append_error = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account_code: "311".to_string(),
                amount: "1".to_string(),
                description: String::new(),
            }],
        },
    )
    .await
    .expect_err("manual posting must not append to a locked journal");
    assert_eq!(append_error.code(), Code::FailedPrecondition);

    let soft_delete_error = soft_delete_journal_line(
        &pool,
        SoftDeleteJournalLineRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: created.id,
            journal_line_id: locked.lines[0].id,
        },
    )
    .await
    .expect_err("locked journal line must not be soft-deleted");
    assert_eq!(soft_delete_error.code(), Code::FailedPrecondition);

    let direct_line_error = sqlx::query(
        r#"UPDATE journal_lines
           SET amount = amount + 1
           WHERE id = $1"#,
    )
    .bind(locked.lines[0].id)
    .execute(&pool)
    .await
    .expect_err("database must reject direct locked-line mutation");
    let direct_line_code = direct_line_error
        .as_database_error()
        .and_then(|error| error.code())
        .map(|code| code.into_owned());
    assert_eq!(direct_line_code.as_deref(), Some("55000"));

    let unlock_error = sqlx::query(
        r#"UPDATE journal_entries
           SET locked_at = NULL,
               locked_by_user_id = NULL
           WHERE id = $1"#,
    )
    .bind(created.id)
    .execute(&pool)
    .await
    .expect_err("database must reject unlocking a journal");
    let unlock_code = unlock_error
        .as_database_error()
        .and_then(|error| error.code())
        .map(|code| code.into_owned());
    assert_eq!(unlock_code.as_deref(), Some("55000"));

    pool.close().await;
}

use crate::common::setup_isolated_db;
use common::proto::komp_ac::accounting::{
    GetAccountingStatusRequest, JournalLineInput, JournalSide, ListUnbalancedJournalsRequest,
    PostJournalRequest,
};
use server::accounting::{get_accounting_status, list_unbalanced_journals, post_journal};
use sqlx::{PgPool, Row};
use tonic::Code;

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
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = 'default'")
        .fetch_one(&pool)
        .await
        .expect("default profile must exist");
    let first_journal_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO journal_entries (schema_id, currency, description)
           VALUES ($1, 'EUR', 'Invoice FV-2026-001')
           RETURNING id"#,
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .expect("first journal must be created");
    let second_journal_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO journal_entries (schema_id, currency, description)
           VALUES ($1, 'EUR', 'Second journal')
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
            profile_name: "default".to_string(),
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
            profile_name: "default".to_string(),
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
            profile_name: "default".to_string(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Invoice FV-2026-001".to_string(),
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
    assert_eq!(created.total_credit, "0");
    assert_eq!(created.balance, "-120");
    assert_eq!(created.lines.len(), 1);

    let appended = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: "default".to_string(),
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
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
            profile_name: "default".to_string(),
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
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
            profile_name: "default".to_string(),
            journal_id: Some(i64::MAX),
            currency: String::new(),
            description: String::new(),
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

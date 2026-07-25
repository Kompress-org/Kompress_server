use crate::common::{setup_isolated_db, test_profile_name};
use common::proto::komp_ac::accounting::{
    AccountingPeriodStatus, ConfigureAccountingPeriodRequest, JournalLineInput, JournalSide,
    ListPeriodBalancesRequest, LockAccountingPeriodRequest, LockJournalRequest, PostJournalRequest,
};
use server::accounting::{
    configure_accounting_period, list_period_balances, lock_accounting_period, lock_journal,
    post_journal, provision_journal_system_table,
};
use server::account_tracking::provision_accounts_system_table;
use server::quantity_ledger::provision_quantity_ledger_system_table;
use sqlx::PgPool;
use std::time::Duration;
use tokio::time::timeout;
use tonic::Code;
use uuid::Uuid;

async fn setup_accounting_db() -> (PgPool, String) {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    let mut tx = pool
        .begin()
        .await
        .expect("accounting provisioning transaction must start");
    let schema_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO schemas (name)
           VALUES ($1)
           ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
           RETURNING id"#,
    )
    .bind(&profile_name)
    .fetch_one(&mut *tx)
    .await
    .expect("accounting test profile must exist");
    provision_journal_system_table(&mut tx, schema_id, &profile_name)
        .await
        .expect("accounting bundle must be provisioned");
    provision_quantity_ledger_system_table(&mut tx, schema_id, &profile_name)
        .await
        .expect("quantity ledger must be provisioned");
    provision_accounts_system_table(&mut tx, schema_id, &profile_name)
        .await
        .expect("account tracking must be provisioned");
    tx.commit()
        .await
        .expect("accounting provisioning must commit");
    (pool, profile_name)
}

fn balanced_lines() -> Vec<JournalLineInput> {
    vec![
        JournalLineInput {
            side: JournalSide::Debit.into(),
            account_code: "221".to_string(),
            amount: "1000".to_string(),
            description: "cash".to_string(),
        },
        JournalLineInput {
            side: JournalSide::Credit.into(),
            account_code: "311".to_string(),
            amount: "1000".to_string(),
            description: "receivable".to_string(),
        },
    ]
}

#[tokio::test]
#[serial_test::serial]
async fn locked_period_freezes_balances_and_blocks_dated_postings() {
    let (pool, profile_name) = setup_accounting_db().await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('period-locker', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "January entry".to_string(),
            lines: balanced_lines(),
            journal_name: "JAN01".to_string(),
            accounting_date: "2027-01-15".to_string(),
        },
    )
    .await
    .expect("journal in open period must post");
    assert_eq!(journal.accounting_date, "2027-01-15");

    lock_journal(
        &pool,
        LockJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("balanced journal must lock");

    let period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            period_end: "2027-01-31".to_string(),
            previous_period_id: None,
        },
    )
    .await
    .expect("period must configure");
    assert_eq!(period.status, AccountingPeriodStatus::Open as i32);

    let locked = lock_accounting_period(
        &pool,
        LockAccountingPeriodRequest {
            period_id: period.id,
        },
        accountant_id,
    )
    .await
    .expect("period with locked journals must lock");
    assert_eq!(locked.status, AccountingPeriodStatus::Locked as i32);
    assert!(!locked.locked_at.is_empty());

    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: period.id,
        },
    )
    .await
    .expect("locked balances must load");
    assert_eq!(balances.balances.len(), 2);
    let cash = balances
        .balances
        .iter()
        .find(|balance| balance.account_code == "221")
        .expect("cash balance must exist");
    assert_eq!(cash.opening_balance, "0");
    assert_eq!(cash.period_debit, "1000");
    assert_eq!(cash.period_credit, "0");
    assert_eq!(cash.closing_balance, "1000");

    let rejected = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "late January entry".to_string(),
            lines: balanced_lines(),
            journal_name: "JAN02".to_string(),
            accounting_date: "2027-01-20".to_string(),
        },
    )
    .await
    .expect_err("posting into a locked period must fail");
    assert_eq!(rejected.code(), Code::FailedPrecondition);

    let february = post_journal(
        &pool,
        PostJournalRequest {
            profile_name,
            journal_id: None,
            currency: "EUR".to_string(),
            description: "February entry".to_string(),
            lines: balanced_lines(),
            journal_name: "FEB01".to_string(),
            accounting_date: "2027-02-01".to_string(),
        },
    )
    .await
    .expect("posting outside the locked period must succeed");
    assert_eq!(february.accounting_date, "2027-02-01");
}

#[tokio::test]
#[serial_test::serial]
async fn successor_uses_locked_predecessor_and_freezes_all_earlier_dates() {
    let (pool, profile_name) = setup_accounting_db().await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .bind(format!("period-chain-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");

    let january_journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "January entry".to_string(),
            lines: balanced_lines(),
            journal_name: "CHAINJAN".to_string(),
            accounting_date: "2027-01-15".to_string(),
        },
    )
    .await
    .expect("January journal must post");
    lock_journal(
        &pool,
        LockJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: january_journal.id,
        },
        accountant_id,
    )
    .await
    .expect("January journal must lock");

    let january = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            period_end: "2027-01-31".to_string(),
            previous_period_id: None,
        },
    )
    .await
    .expect("January period must configure");
    let february = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-02-01".to_string(),
            period_end: "2027-02-28".to_string(),
            previous_period_id: Some(january.id),
        },
    )
    .await
    .expect("February period must configure");

    let premature = lock_accounting_period(
        &pool,
        LockAccountingPeriodRequest {
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect_err("a successor must not lock before its predecessor");
    assert_eq!(premature.code(), Code::FailedPrecondition);

    lock_accounting_period(
        &pool,
        LockAccountingPeriodRequest {
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January period must lock");

    let backdated = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Earlier entry".to_string(),
            lines: balanced_lines(),
            journal_name: "TOOEARLY".to_string(),
            accounting_date: "2026-12-31".to_string(),
        },
    )
    .await
    .expect_err("locking January must freeze all earlier accounting dates");
    assert_eq!(backdated.code(), Code::FailedPrecondition);

    let february_journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "February entry".to_string(),
            lines: balanced_lines(),
            journal_name: "CHAINFEB".to_string(),
            accounting_date: "2027-02-15".to_string(),
        },
    )
    .await
    .expect("February journal must post");
    lock_journal(
        &pool,
        LockJournalRequest {
            profile_name,
            journal_id: february_journal.id,
        },
        accountant_id,
    )
    .await
    .expect("February journal must lock");
    lock_accounting_period(
        &pool,
        LockAccountingPeriodRequest {
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February period must lock after January");

    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: february.id,
        },
    )
    .await
    .expect("February balances must load");
    let cash = balances
        .balances
        .iter()
        .find(|balance| balance.account_code == "221")
        .expect("cash balance must exist");
    assert_eq!(cash.opening_balance, "1000");
    assert_eq!(cash.period_debit, "1000");
    assert_eq!(cash.period_credit, "0");
    assert_eq!(cash.closing_balance, "2000");
}

#[tokio::test]
#[serial_test::serial]
async fn posting_waits_for_concurrent_period_lock_and_observes_locked_state() {
    let (pool, profile_name) = setup_accounting_db().await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .bind(format!("period-race-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            period_end: "2027-01-31".to_string(),
            previous_period_id: None,
        },
    )
    .await
    .expect("period must configure");
    let schema_id = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM schemas WHERE name = $1",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("profile schema must exist");

    let mut period_tx = pool.begin().await.expect("period transaction must start");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("accounting-period:{schema_id}"))
        .execute(&mut *period_tx)
        .await
        .expect("period transaction must hold the exclusive coordination lock");

    let posting_pool = pool.clone();
    let posting_profile = profile_name.clone();
    let mut posting = tokio::spawn(async move {
        post_journal(
            &posting_pool,
            PostJournalRequest {
                profile_name: posting_profile,
                journal_id: None,
                currency: "EUR".to_string(),
                description: "racing journal".to_string(),
                lines: balanced_lines(),
                journal_name: "RACEJAN".to_string(),
                accounting_date: "2027-01-15".to_string(),
            },
        )
        .await
    });
    assert!(
        timeout(Duration::from_millis(100), &mut posting)
            .await
            .is_err(),
        "posting must wait while period locking holds the exclusive coordination lock"
    );

    sqlx::query(
        r#"UPDATE accounting_periods
           SET status = 'locked', locked_at = CURRENT_TIMESTAMP,
               locked_by_user_id = $2, updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(period.id)
    .bind(accountant_id)
    .execute(&mut *period_tx)
    .await
    .expect("period must become locked before releasing coordination");
    period_tx
        .commit()
        .await
        .expect("period transaction must commit");

    let rejected = timeout(Duration::from_secs(5), posting)
        .await
        .expect("posting must resume after period lock commits")
        .expect("posting task must complete")
        .expect_err("posting must observe the committed locked period");
    assert_eq!(rejected.code(), Code::FailedPrecondition);
}

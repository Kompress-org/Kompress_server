use crate::common::{setup_isolated_db, test_profile_name};
use common::proto::komp_ac::accounting::{
    AccountingPeriodType, CloseAccountingPeriodRequest, CloseJournalRequest,
    ConfigureAccountingPeriodRequest, EnsureAccountRequest, JournalLineInput, JournalSide,
    ListOpeningBalanceAccountsRequest, ListPeriodBalancesRequest, MapOpeningBalanceAccountRequest,
    OpeningBalanceStatus, PostJournalRequest,
};
use server::accounting::{
    SUPPORTED_ACCOUNTING_CURRENCY, close_accounting_period, close_journal,
    configure_accounting_period, ensure_account, list_opening_balance_accounts,
    list_period_balances, map_opening_balance_account, post_journal,
    provision_accounts_system_table, provision_journal_system_table,
};
use server::quantity_ledger::provision_quantity_ledger_system_table;
use sqlx::{Executor, PgPool};
use tonic::Code;
use uuid::Uuid;

async fn provision_profile(pool: &PgPool, profile_name: &str, create: bool) {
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
        r#"INSERT INTO schemas (name)
           VALUES ($1)
           ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
           RETURNING id"#,
    )
    .bind(profile_name)
    .fetch_one(&mut *tx)
    .await
    .expect("profile metadata must exist");
    provision_journal_system_table(
        &mut tx,
        schema_id,
        profile_name,
        Some(SUPPORTED_ACCOUNTING_CURRENCY),
    )
    .await
    .expect("journal accounting must be provisioned");
    provision_quantity_ledger_system_table(&mut tx, schema_id, profile_name)
        .await
        .expect("quantity ledger must be provisioned");
    provision_accounts_system_table(&mut tx, schema_id, profile_name)
        .await
        .expect("accounts must be provisioned");
    tx.commit().await.expect("profile provisioning must commit");
}

fn lines(debit: &str, credit: &str, amount: &str) -> Vec<JournalLineInput> {
    vec![
        JournalLineInput {
            side: JournalSide::Debit.into(),
            account_segments: vec![debit.to_string()],
            amount: amount.to_string(),
            description: debit.to_string(),
        },
        JournalLineInput {
            side: JournalSide::Credit.into(),
            account_segments: vec![credit.to_string()],
            amount: amount.to_string(),
            description: credit.to_string(),
        },
    ]
}

async fn post_closed(
    pool: &PgPool,
    profile_name: &str,
    journal_name: &str,
    accounting_date: &str,
    lines: Vec<JournalLineInput>,
    accountant_id: Uuid,
) {
    let journal = post_journal(
        pool,
        PostJournalRequest {
            use_custom_rate: false,
            profile_name: profile_name.to_string(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: journal_name.to_string(),
            lines,
            journal_name: journal_name.to_string(),
            accounting_date: accounting_date.to_string(),
        },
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
    let admin_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('opening-admin', 'admin', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("admin must be created");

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
    post_closed(
        &pool,
        &source_profile,
        "OPEN10000",
        "2026-01-15",
        lines("311", "602", "10000"),
        accountant_id,
    )
    .await;
    ensure_account(
        &pool,
        EnsureAccountRequest {
            profile_name: source_profile.clone(),
            segments: vec!["321".to_string()],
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
    post_closed(
        &pool,
        &target_profile,
        "PAY2000",
        "2027-01-20",
        lines("221", "311", "2000"),
        accountant_id,
    )
    .await;
    ensure_account(
        &pool,
        EnsureAccountRequest {
            profile_name: target_profile.clone(),
            segments: vec!["315".to_string()],
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("second target account must exist");
    ensure_account(
        &pool,
        EnsureAccountRequest {
            profile_name: target_profile.clone(),
            segments: vec!["315".to_string(), "CZK".to_string()],
            denomination_currency: "CZK".to_string(),
        },
    )
    .await
    .expect("foreign-currency target account must exist");

    let mapping_request = MapOpeningBalanceAccountRequest {
        target_period_id: target_period.id,
        source_account_segments: vec!["311".to_string()],
        target_account_segments: vec!["311".to_string()],
    };
    let january = map_opening_balance_account(&pool, mapping_request.clone(), admin_id)
        .await
        .expect("an active target account may be mapped");
    assert_eq!(january.opening_balance, "10000");
    assert_eq!(january.period_credit, "2000");
    assert_eq!(january.current_balance, "8000");
    assert_eq!(january.status, i32::from(OpeningBalanceStatus::Provisional));

    let duplicate = map_opening_balance_account(&pool, mapping_request, admin_id)
        .await
        .expect("the same mapping must be idempotent");
    assert_eq!(duplicate.target_account_segments, ["311"]);
    let denomination_mismatch = map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: target_period.id,
            source_account_segments: vec!["321".to_string()],
            target_account_segments: vec!["315".to_string(), "CZK".to_string()],
        },
        admin_id,
    )
    .await
    .expect_err("EUR source account must not map to a CZK target account");
    assert_eq!(denomination_mismatch.code(), Code::FailedPrecondition);
    assert!(
        denomination_mismatch
            .message()
            .contains("matching denomination currencies")
    );
    let target_conflict = map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: target_period.id,
            source_account_segments: vec!["321".to_string()],
            target_account_segments: vec!["311".to_string()],
        },
        admin_id,
    )
    .await
    .expect_err("one target account cannot have two sources");
    assert_eq!(target_conflict.code(), Code::AlreadyExists);
    let source_conflict = map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: target_period.id,
            source_account_segments: vec!["311".to_string()],
            target_account_segments: vec!["315".to_string()],
        },
        admin_id,
    )
    .await
    .expect_err("one source account cannot feed two targets");
    assert_eq!(source_conflict.code(), Code::AlreadyExists);

    post_closed(
        &pool,
        &source_profile,
        "LATE500",
        "2026-12-20",
        lines("311", "602", "500"),
        accountant_id,
    )
    .await;
    let march = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: target_period.id,
        },
    )
    .await
    .expect("provisional mappings must list")
    .mappings
    .pop()
    .expect("mapping must exist");
    assert_eq!(march.opening_balance, "10500");
    assert_eq!(march.current_balance, "8500");
    assert_eq!(march.status, i32::from(OpeningBalanceStatus::Provisional));

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: source_period.id,
        },
        accountant_id,
    )
    .await
    .expect("source year must close");
    let june = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: target_period.id,
        },
    )
    .await
    .expect("final mappings must list")
    .mappings
    .pop()
    .expect("mapping must exist");
    assert_eq!(june.opening_balance, "10500");
    assert_eq!(june.current_balance, "8500");
    assert_eq!(june.status, i32::from(OpeningBalanceStatus::Final));

    ensure_account(
        &pool,
        EnsureAccountRequest {
            profile_name: target_profile.clone(),
            segments: vec!["602".to_string()],
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("balancing target account must exist");
    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: target_period.id,
            source_account_segments: vec!["602".to_string()],
            target_account_segments: vec!["602".to_string()],
        },
        admin_id,
    )
    .await
    .expect("the balancing source account must map");

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: target_period.id,
        },
        accountant_id,
    )
    .await
    .expect("target year must close from mapped openings");
    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: target_period.id,
        },
    )
    .await
    .expect("target snapshot must list");
    let receivable = balances
        .balances
        .iter()
        .find(|balance| balance.account_segments == ["311"])
        .expect("mapped receivable must be present");
    assert_eq!(receivable.opening_balance, "10500");
    assert_eq!(receivable.period_credit, "2000");
    assert_eq!(receivable.closing_balance, "8500");
}

#[tokio::test]
#[serial_test::serial]
async fn mapped_opening_balance_transfers_between_months_in_the_same_profile() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('monthly-opening-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let admin_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('monthly-opening-admin', 'admin', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("admin must be created");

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
            profile_name: profile_name.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    post_closed(
        &pool,
        &profile_name,
        "JANOPEN",
        "2027-01-15",
        lines("311", "602", "10000"),
        accountant_id,
    )
    .await;
    ensure_account(
        &pool,
        EnsureAccountRequest {
            profile_name: profile_name.clone(),
            segments: vec!["315".to_string()],
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("target account must exist");

    let mapping = map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account_segments: vec!["311".to_string()],
            target_account_segments: vec!["315".to_string()],
        },
        admin_id,
    )
    .await
    .expect("same-profile months may map opening balances");
    assert_eq!(mapping.opening_balance, "10000");
    assert_eq!(mapping.status, i32::from(OpeningBalanceStatus::Provisional));

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January must close");
    post_closed(
        &pool,
        &profile_name,
        "FEBPAY",
        "2027-02-15",
        lines("221", "315", "2000"),
        accountant_id,
    )
    .await;
    let incomplete = close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect_err("February must not close while January has an unmapped balance");
    assert_eq!(incomplete.code(), Code::FailedPrecondition);
    assert!(incomplete.message().contains("unmapped nonzero balance"));

    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account_segments: vec!["602".to_string()],
            target_account_segments: vec!["602".to_string()],
        },
        admin_id,
    )
    .await
    .expect("the balancing January account must map");
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February must close once every January balance is mapped");

    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: february.id,
        },
    )
    .await
    .expect("February balances must load");
    let receivable = balances
        .balances
        .iter()
        .find(|balance| balance.account_segments == ["315"])
        .expect("mapped target account must be present");
    assert_eq!(receivable.opening_balance, "10000");
    assert_eq!(receivable.period_credit, "2000");
    assert_eq!(receivable.closing_balance, "8000");
}

#[tokio::test]
#[serial_test::serial]
async fn unmapped_source_balances_report_value_left_behind() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('unmapped-opening-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let admin_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('unmapped-opening-admin', 'admin', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("admin must be created");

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
            profile_name: profile_name.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    post_closed(
        &pool,
        &profile_name,
        "JANOPEN",
        "2027-01-15",
        vec![
            JournalLineInput {
                side: JournalSide::Debit.into(),
                account_segments: vec!["311".to_string(), "10".to_string()],
                amount: "10000".to_string(),
                description: "receivable".to_string(),
            },
            JournalLineInput {
                side: JournalSide::Credit.into(),
                account_segments: vec!["602".to_string()],
                amount: "10000".to_string(),
                description: "revenue".to_string(),
            },
        ],
        accountant_id,
    )
    .await;
    ensure_account(
        &pool,
        EnsureAccountRequest {
            profile_name: profile_name.clone(),
            segments: vec!["315".to_string()],
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("target account must exist");

    let inheriting = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("February must list while it still inherits by account path");
    assert!(
        inheriting.unmapped_source_balances.is_empty(),
        "inheriting every balance by path can leave nothing behind"
    );

    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account_segments: vec!["311".to_string()],
            target_account_segments: vec!["315".to_string()],
        },
        admin_id,
    )
    .await
    .expect("the receivable parent must map");

    let provisional = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("February must list once it carries balances by mapping");
    assert_eq!(
        provisional
            .unmapped_source_balances
            .iter()
            .map(|account| account.source_account_segments.clone())
            .collect::<Vec<_>>(),
        vec![vec!["602".to_string()]],
        "the mapped parent covers 311/10, so only revenue is left behind"
    );
    let revenue = &provisional.unmapped_source_balances[0];
    assert_eq!(revenue.unmapped_balance, "-10000");
    assert_eq!(revenue.currency, "EUR");
    assert_eq!(revenue.source_period_id, january.id);
    assert_eq!(revenue.status, i32::from(OpeningBalanceStatus::Provisional));

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January must close");
    let frozen = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("February must list against the frozen January snapshot");
    assert_eq!(frozen.unmapped_source_balances.len(), 1);
    assert_eq!(frozen.unmapped_source_balances[0].unmapped_balance, "-10000");
    assert_eq!(
        frozen.unmapped_source_balances[0].status,
        i32::from(OpeningBalanceStatus::Final),
    );

    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account_segments: vec!["602".to_string()],
            target_account_segments: vec!["602".to_string()],
        },
        admin_id,
    )
    .await
    .expect("revenue must map");
    let complete = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("February must list once every balance is carried");
    assert!(
        complete.unmapped_source_balances.is_empty(),
        "nothing is left behind once every source balance is mapped"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn unmapped_source_balances_include_value_posted_directly_to_a_parent() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('parent-opening-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let admin_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('parent-opening-admin', 'admin', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("admin must be created");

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
            profile_name: profile_name.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    post_closed(
        &pool,
        &profile_name,
        "JANPARENT",
        "2027-01-10",
        lines("311", "602", "3000"),
        accountant_id,
    )
    .await;
    post_closed(
        &pool,
        &profile_name,
        "JANCHILD",
        "2027-01-20",
        vec![
            JournalLineInput {
                side: JournalSide::Debit.into(),
                account_segments: vec!["311".to_string(), "10".to_string()],
                amount: "10000".to_string(),
                description: "child receivable".to_string(),
            },
            JournalLineInput {
                side: JournalSide::Credit.into(),
                account_segments: vec!["604".to_string()],
                amount: "10000".to_string(),
                description: "child revenue".to_string(),
            },
        ],
        accountant_id,
    )
    .await;
    ensure_account(
        &pool,
        EnsureAccountRequest {
            profile_name: profile_name.clone(),
            segments: vec!["315".to_string()],
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("target account must exist");
    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account_segments: vec!["311".to_string(), "10".to_string()],
            target_account_segments: vec!["315".to_string()],
        },
        admin_id,
    )
    .await
    .expect("the child account must map");

    let provisional = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("unmapped source balances must list");
    let parent = provisional
        .unmapped_source_balances
        .iter()
        .find(|account| account.source_account_segments == ["311"])
        .expect("the parent's direct balance must not be hidden by its child");
    assert_eq!(parent.unmapped_balance, "3000");
    assert_eq!(parent.status, i32::from(OpeningBalanceStatus::Provisional));

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January must close");
    let frozen = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("frozen unmapped source balances must list");
    let parent = frozen
        .unmapped_source_balances
        .iter()
        .find(|account| account.source_account_segments == ["311"])
        .expect("the frozen parent's direct balance must remain visible");
    assert_eq!(parent.unmapped_balance, "3000");
    assert_eq!(parent.status, i32::from(OpeningBalanceStatus::Final));
}

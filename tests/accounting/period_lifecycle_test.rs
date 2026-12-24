use crate::common::close_balance_only_fixture as close_accounting_period;
use crate::common::{
    create_account_fixture, money, provision_accounting, setup_isolated_db, test_profile_name,
};
use common::proto::kompress::accounting::{
    AccountingPeriodStatus, AccountingPeriodType, ApproveProfileRequest,
    CloseAccountingPeriodRequest, CloseJournalRequest, ConfigureAccountingPeriodRequest,
    ConfigureClosingPeriodRequest, GetTrialBalanceRequest, JournalLineInput, JournalSide,
    ListPeriodBalancesRequest, PostJournalRequest, ReopenAccountingPeriodRequest,
    ReopenJournalRequest,
};
use server::db::DatabaseContext;
use server::modules::accounting::{
    approve_profile, close_journal, configure_accounting_period, configure_closing_period,
    list_period_balances, post_journal, reopen_accounting_period, reopen_journal,
};
use server::modules::financial_reports_basic::get_trial_balance;
use std::time::Duration;
use tokio::time::timeout;
use tonic::Code;
use uuid::Uuid;

async fn setup_accounting_db() -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile_name).await;
    use common::proto::kompress::table_definition::{
        self as td, table_definition_server::TableDefinition,
    };
    let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
    let scope = Some(td::ModuleScope {
        target: Some(td::module_scope::Target::ProfileName(profile_name.clone())),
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
    for account in ["221", "311", "31110511", "604"] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: profile_name.clone(),
                account: account.to_string(),
                denomination_currency: "EUR".to_string(),
            },
        )
        .await
        .expect("period test account must be created through the account catalogue");
    }
    (pool, profile_name)
}

fn balanced_lines() -> Vec<JournalLineInput> {
    vec![
        JournalLineInput {
            side: JournalSide::Debit.into(),
            account: ["221".to_string()].join("/"),
            amount: money("1000", "EUR"),
            description: "cash".to_string(),
            conversion_options: None,
        },
        JournalLineInput {
            side: JournalSide::Credit.into(),
            account: ["311".to_string()].join("/"),
            amount: money("1000", "EUR"),
            description: "receivable".to_string(),
            conversion_options: None,
        },
    ]
}

#[tokio::test]
#[serial_test::serial]
async fn trial_balance_data_access_can_be_revoked_without_blocking_accounting_balances() {
    use common::proto::kompress::table_definition::{
        self as td, table_definition_server::TableDefinition,
    };
    let (pool, profile) = setup_accounting_db().await;
    let period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile.clone(),
            period_start: "2027-01-01".into(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .unwrap();
    get_trial_balance(
        &pool,
        GetTrialBalanceRequest {
            period_id: period.id,
        },
    )
    .await
    .unwrap();
    let scope = Some(td::ModuleScope {
        target: Some(td::module_scope::Target::ProfileName(profile)),
    });
    let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
    let configuration = service
        .get_module_configuration(crate::common::superadmin_request(
            td::GetModuleConfigurationRequest {
                scope: scope.clone(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    service
        .set_module_configuration(crate::common::superadmin_request(
            td::SetModuleConfigurationRequest {
                scope,
                enabled_modules: configuration.selected_modules,
                accounting_currency: String::new(),
                data_access_updates: vec![td::ModuleDataAccessUpdate {
                    requesting_module: "financial_reports_basic".into(),
                    export_id: Some(td::ModuleDataExportId {
                        providing_module: "accounting".into(),
                        name: "period_balances".into(),
                        version: 1,
                    }),
                    decision: td::ModuleDataAccessDecision::Revoke.into(),
                }],
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        get_trial_balance(
            &pool,
            GetTrialBalanceRequest {
                period_id: period.id
            }
        )
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: period.id,
            preview_revaluation: false,
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn closed_period_freezes_balances_and_blocks_dated_postings() {
    let (pool, profile_name) = setup_accounting_db().await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('period-closer', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");

    let annual = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            period_type: AccountingPeriodType::Year as i32,
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .expect("period must configure");
    let period = configure_closing_period(
        &pool,
        ConfigureClosingPeriodRequest {
            financial_year_id: annual.id,
            period_start: "2027-01-01".to_string(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("January closing period must configure");
    configure_closing_period(
        &pool,
        ConfigureClosingPeriodRequest {
            financial_year_id: annual.id,
            period_start: "2027-02-01".to_string(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February closing period must configure");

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
    assert!(journal.accounting_period_id > 0);

    assert_eq!(period.status, AccountingPeriodStatus::Open as i32);

    let draft_trial_balance = get_trial_balance(
        &pool,
        GetTrialBalanceRequest {
            period_id: period.id,
        },
    )
    .await
    .expect("open period trial balance must ignore open journals");
    assert_eq!(draft_trial_balance.rows.len(), 4);
    for row in &draft_trial_balance.rows {
        assert!(!row.is_summary);
        assert_eq!(row.depth, 0);
        assert_eq!(row.period_debit.as_ref().unwrap().amount, "0.00");
        assert_eq!(row.period_credit.as_ref().unwrap().amount, "0.00");
        assert_eq!(row.closing_debit.as_ref().unwrap().amount, "0.00");
        assert_eq!(row.closing_credit.as_ref().unwrap().amount, "0.00");
    }

    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("balanced journal must close");

    let provisional_trial_balance = get_trial_balance(
        &pool,
        GetTrialBalanceRequest {
            period_id: period.id,
        },
    )
    .await
    .expect("open period trial balance must calculate live");
    assert_eq!(
        provisional_trial_balance.period.as_ref().unwrap().status,
        AccountingPeriodStatus::Open as i32,
    );
    assert_eq!(provisional_trial_balance.rows.len(), 4);
    assert_eq!(
        provisional_trial_balance
            .totals
            .as_ref()
            .unwrap()
            .period_debit
            .as_ref()
            .unwrap()
            .amount,
        "1000.00",
    );
    assert_eq!(
        provisional_trial_balance
            .totals
            .as_ref()
            .unwrap()
            .period_credit
            .as_ref()
            .unwrap()
            .amount,
        "1000.00",
    );
    let provisional_snapshot_rows = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*)::BIGINT FROM period_balances WHERE period_id = $1",
    )
    .bind(period.id)
    .fetch_one(&pool)
    .await
    .expect("provisional balance storage must be inspectable");
    assert_eq!(provisional_snapshot_rows, 0);

    let closed = close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: period.id,
        },
        accountant_id,
    )
    .await
    .expect("period with closed journals must close");
    assert_eq!(closed.status, AccountingPeriodStatus::Closed as i32);
    assert!(!closed.closed_at.is_empty());

    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: period.id,
        },
    )
    .await
    .expect("closed balances must load");
    assert_eq!(balances.balances.len(), 5);
    let cash = balances
        .balances
        .iter()
        .find(|balance| balance.account == ["221"].join("/"))
        .expect("cash balance must exist");
    assert_eq!(cash.opening_balance.as_ref().unwrap().amount, "0.00");
    assert_eq!(cash.period_debit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(cash.period_credit.as_ref().unwrap().amount, "0.00");
    assert_eq!(cash.closing_balance.as_ref().unwrap().amount, "1000.00");

    let trial_balance = get_trial_balance(
        &pool,
        GetTrialBalanceRequest {
            period_id: period.id,
        },
    )
    .await
    .expect("closed period trial balance must load");
    assert_eq!(trial_balance.period.as_ref().unwrap().id, period.id);
    assert_eq!(trial_balance.currency, "EUR");
    assert_eq!(trial_balance.rows.len(), 5);
    let cash = trial_balance
        .rows
        .iter()
        .find(|row| row.account == "221")
        .expect("cash trial balance row must exist");
    assert_eq!(cash.opening_debit.as_ref().unwrap().amount, "0.00");
    assert_eq!(cash.period_debit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(cash.closing_debit.as_ref().unwrap().amount, "1000.00");
    let receivable = trial_balance
        .rows
        .iter()
        .find(|row| row.account == "311")
        .expect("receivable trial balance row must exist");
    assert_eq!(receivable.period_credit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(receivable.closing_credit.as_ref().unwrap().amount, "1000.00");
    let totals = trial_balance.totals.unwrap();
    assert_eq!(totals.period_debit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(totals.period_credit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(totals.closing_debit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(totals.closing_credit.as_ref().unwrap().amount, "1000.00");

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
    .expect_err("posting into a closed period must fail");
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
    .expect("posting outside the closed period must succeed");
    assert!(february.accounting_period_id > 0);
}

#[tokio::test]
#[serial_test::serial]
async fn open_successor_uses_provisional_predecessor_closing_as_its_opening() {
    let (pool, profile_name) = setup_accounting_db().await;
    let annual = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".into(),
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .unwrap();
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .bind(format!("open-chain-accountant-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");

    let january = configure_closing_period(
        &pool,
        ConfigureClosingPeriodRequest {
            financial_year_id: annual.id,
            period_start: "2027-01-01".to_string(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("January must configure");
    let february = configure_closing_period(
        &pool,
        ConfigureClosingPeriodRequest {
            financial_year_id: annual.id,
            period_start: "2027-02-01".to_string(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must configure while January is open");

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "January activity for a live successor".to_string(),
            lines: balanced_lines(),
            journal_name: "OPENJAN27".to_string(),
            accounting_date: "2027-01-15".to_string(),
        },
    )
    .await
    .expect("January journal must post");
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name,
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("January journal must close");

    let provisional = get_trial_balance(
        &pool,
        GetTrialBalanceRequest {
            period_id: february.id,
        },
    )
    .await
    .expect("an open successor must use its predecessor's provisional closing");
    let provisional_cash = provisional
        .rows
        .iter()
        .find(|row| row.account == "221")
        .expect("cash opening must be carried provisionally");
    assert_eq!(provisional_cash.opening_debit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(provisional_cash.period_debit.as_ref().unwrap().amount, "0.00");
    let provisional_receivable = provisional
        .rows
        .iter()
        .find(|row| row.account == "311")
        .expect("receivable opening must be carried provisionally");
    assert_eq!(provisional_receivable.opening_credit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(provisional_receivable.period_credit.as_ref().unwrap().amount, "0.00");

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
    let final_predecessor = get_trial_balance(
        &pool,
        GetTrialBalanceRequest {
            period_id: february.id,
        },
    )
    .await
    .expect("the successor must switch to its predecessor's frozen closing");
    let final_cash = final_predecessor
        .rows
        .iter()
        .find(|row| row.account == "221")
        .expect("cash frozen opening must remain present");
    let final_receivable = final_predecessor
        .rows
        .iter()
        .find(|row| row.account == "311")
        .expect("receivable frozen opening must remain present");
    assert_eq!(final_cash.opening_debit, provisional_cash.opening_debit);
    assert_eq!(
        final_receivable.opening_credit,
        provisional_receivable.opening_credit
    );

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February must close only after January is frozen");
    let frozen_february = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: february.id,
        },
    )
    .await
    .expect("February's final snapshot must load");
    let frozen_cash = frozen_february
        .balances
        .iter()
        .find(|balance| balance.account == "221")
        .expect("February's frozen cash opening must exist");
    let frozen_receivable = frozen_february
        .balances
        .iter()
        .find(|balance| balance.account == "311")
        .expect("February's frozen receivable opening must exist");
    assert_eq!(frozen_cash.opening_balance.as_ref().unwrap().amount, "1000.00");
    assert_eq!(frozen_receivable.opening_balance.as_ref().unwrap().amount, "-1000.00");

    pool.close().await;
}

#[tokio::test]
#[serial_test::serial]
async fn period_balances_store_direct_activity_only_for_defined_accounts() {
    let (pool, profile_name) = setup_accounting_db().await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('analytic-period-closer', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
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

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: String::new(),
            journal_name: "ANALYTIC".to_string(),
            accounting_date: "2027-01-15".to_string(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: "31110511".to_string(),
                    amount: money("120", "EUR"),
                    description: String::new(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: ["604".to_string()].join("/"),
                    amount: money("120", "EUR"),
                    description: String::new(),
                    conversion_options: None,
                },
            ],
        },
    )
    .await
    .expect("journal using an analytic account must post");
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("journal must close");
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: period.id,
        },
        accountant_id,
    )
    .await
    .expect("period must close");

    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: period.id,
        },
    )
    .await
    .expect("period balances must load");
    assert!(!balances.balances.iter().any(|balance| balance.account == "311105"));
    let parent = balances.balances.iter().find(|balance| balance.account == "311").unwrap();
    assert_eq!(parent.period_debit.as_ref().unwrap().amount, "0.00");
    assert_eq!(parent.closing_balance.as_ref().unwrap().amount, "0.00");
    for account_number in ["31110511"] {
        let balance = balances
            .balances
            .iter()
            .find(|balance| balance.account == account_number)
            .expect("the posted account balance must exist");
        assert_eq!(balance.period_debit.as_ref().unwrap().amount, "120.00");
        assert_eq!(balance.period_credit.as_ref().unwrap().amount, "0.00");
        assert_eq!(balance.closing_balance.as_ref().unwrap().amount, "120.00");
    }

    pool.close().await;
}

#[tokio::test]
#[serial_test::serial]
async fn closed_period_can_reopen_but_approved_period_is_final() {
    let (pool, profile_name) = setup_accounting_db().await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .bind(format!("period-approval-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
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

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "January entry".to_string(),
            lines: balanced_lines(),
            journal_name: "LIFECYCLE".to_string(),
            accounting_date: "2027-01-15".to_string(),
        },
    )
    .await
    .expect("journal must post");
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("journal must close");
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: period.id,
        },
        accountant_id,
    )
    .await
    .expect("period must close");

    let journal_rejected = reopen_journal(
        &pool,
        ReopenJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
    )
    .await
    .expect_err("journal must not reopen while its period is closed");
    assert_eq!(journal_rejected.code(), Code::FailedPrecondition);

    let reopened_period = reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: period.id,
            ..Default::default()
        },
        accountant_id,
    )
    .await
    .expect("closed period must reopen");
    assert_eq!(reopened_period.status, AccountingPeriodStatus::Open as i32);
    assert!(reopened_period.closed_at.is_empty());
    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: period.id,
        },
    )
    .await
    .expect("reopened period balances must be readable");
    assert!(balances.balances.is_empty());

    reopen_journal(
        &pool,
        ReopenJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
    )
    .await
    .expect("journal in an open period must reopen");
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("journal must close again");
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: period.id,
        },
        accountant_id,
    )
    .await
    .expect("period must close again");
    let approved = approve_profile(
        &pool,
        ApproveProfileRequest {
            profile_name: profile_name.clone(),
        },
        accountant_id,
    )
    .await
    .expect("profile with every period closed must approve");
    assert!(approved.approved);
    approved
        .approved_at
        .parse::<jiff::Timestamp>()
        .expect("approval timestamp must use Jiff's canonical timestamp representation");
    assert_eq!(approved.approved_by_user_id, accountant_id.to_string());

    let period_rejected = reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: period.id,
            ..Default::default()
        },
        accountant_id,
    )
    .await
    .expect_err("a period of an approved profile must never reopen");
    assert_eq!(period_rejected.code(), Code::FailedPrecondition);
    let journal_rejected = reopen_journal(
        &pool,
        ReopenJournalRequest {
            profile_name,
            journal_id: journal.id,
        },
    )
    .await
    .expect_err("journal in an approved period must not reopen");
    assert_eq!(journal_rejected.code(), Code::FailedPrecondition);
}

#[tokio::test]
#[serial_test::serial]
async fn successor_uses_closed_predecessor_and_freezes_all_earlier_dates() {
    let (pool, profile_name) = setup_accounting_db().await;
    let annual = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".into(),
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .unwrap();
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .bind(format!("period-chain-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");

    let january = configure_closing_period(
        &pool,
        ConfigureClosingPeriodRequest {
            financial_year_id: annual.id,
            period_start: "2027-01-01".to_string(),
            period_type: AccountingPeriodType::Month as i32,
            period_end: String::new(),
        },
    )
    .await
    .expect("January period must configure");
    let february = configure_closing_period(
        &pool,
        ConfigureClosingPeriodRequest {
            financial_year_id: annual.id,
            period_start: "2027-02-01".to_string(),
            period_type: AccountingPeriodType::Month as i32,
            period_end: String::new(),
        },
    )
    .await
    .expect("February period must configure");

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
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: january_journal.id,
        },
        accountant_id,
    )
    .await
    .expect("January journal must close");

    let premature = close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect_err("a successor must not close before its predecessor");
    assert_eq!(premature.code(), Code::FailedPrecondition);

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("January period must close");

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
    .expect_err("closing January must freeze all earlier accounting dates");
    assert_eq!(backdated.code(), Code::InvalidArgument);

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
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: february_journal.id,
        },
        accountant_id,
    )
    .await
    .expect("February journal must close");
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February period must close after January");

    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: february.id,
        },
    )
    .await
    .expect("February balances must load");
    let cash = balances
        .balances
        .iter()
        .find(|balance| balance.account == ["221"].join("/"))
        .expect("cash balance must exist");
    assert_eq!(cash.opening_balance.as_ref().unwrap().amount, "1000.00");
    assert_eq!(cash.period_debit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(cash.period_credit.as_ref().unwrap().amount, "0.00");
    assert_eq!(cash.closing_balance.as_ref().unwrap().amount, "2000.00");

    let reopen_earlier = reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: january.id,
            ..Default::default()
        },
        accountant_id,
    )
    .await
    .expect_err("an earlier period must not reopen while a later period is closed");
    assert_eq!(reopen_earlier.code(), Code::FailedPrecondition);

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: annual.id,
            revaluation_preview: String::new(),
        },
        accountant_id,
    )
    .await
    .unwrap();
    // Approval makes the entire financial year final.
    approve_profile(
        &pool,
        ApproveProfileRequest {
            profile_name: profile_name.clone(),
        },
        accountant_id,
    )
    .await
    .expect("a profile whose every period is closed must approve");

    let reopen_after_approval = reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: february.id,
            ..Default::default()
        },
        accountant_id,
    )
    .await
    .expect_err("no period may reopen once the profile is approved");
    assert_eq!(reopen_after_approval.code(), Code::FailedPrecondition);
}

#[tokio::test]
#[serial_test::serial]
async fn posting_waits_for_concurrent_period_close_and_observes_closed_state() {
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
            period_type: AccountingPeriodType::Month as i32,
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .expect("period must configure");
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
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
        "posting must wait while period closing holds the exclusive coordination lock"
    );

    sqlx::query(
        r#"UPDATE periods
           SET status = 'closed', closed_at = CURRENT_TIMESTAMP,
               closed_by = $2, updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(period.id)
    .bind(accountant_id)
    .execute(&mut *period_tx)
    .await
    .expect("period must become closed before releasing coordination");
    period_tx
        .commit()
        .await
        .expect("period transaction must commit");

    let rejected = timeout(Duration::from_secs(5), posting)
        .await
        .expect("posting must resume after period close commits")
        .expect("posting task must complete")
        .expect_err("posting must observe the committed closed period");
    assert_eq!(rejected.code(), Code::FailedPrecondition);
}

#[tokio::test]
#[serial_test::serial]
async fn posting_waits_for_concurrent_period_reopen_and_observes_open_state() {
    let (pool, profile_name) = setup_accounting_db().await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("period-reopen-race-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .expect("period must configure");
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: period.id,
        },
        accountant_id,
    )
    .await
    .expect("empty period must close");
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_one(&pool)
        .await
        .expect("profile schema must exist");

    let mut reopen_tx = pool.begin().await.expect("reopen transaction must start");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("accounting-period:{schema_id}"))
        .execute(&mut *reopen_tx)
        .await
        .expect("reopen transaction must hold period coordination");
    let posting_pool = pool.clone();
    let posting_profile = profile_name.clone();
    let mut posting = tokio::spawn(async move {
        post_journal(
            &posting_pool,
            PostJournalRequest {
                profile_name: posting_profile,
                journal_id: None,
                currency: "EUR".to_string(),
                description: "posting released by reopen".to_string(),
                lines: balanced_lines(),
                journal_name: "REOPENRACE".to_string(),
                accounting_date: "2027-01-15".to_string(),
            },
        )
        .await
    });
    assert!(
        timeout(Duration::from_millis(100), &mut posting)
            .await
            .is_err(),
        "posting must wait while period reopen owns the coordination lock"
    );

    sqlx::query(
        r#"UPDATE periods
           SET status = 'open', closed_at = NULL, closed_by = NULL,
               denomination_balances_frozen = FALSE, updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(period.id)
    .execute(&mut *reopen_tx)
    .await
    .expect("period must become open before releasing coordination");
    reopen_tx.commit().await.expect("reopen must commit");

    let posted = timeout(Duration::from_secs(5), posting)
        .await
        .expect("posting must resume after reopen")
        .expect("posting task must complete")
        .expect("posting must observe the committed open period");
    assert_eq!(posted.accounting_period_id, period.id);
}

#[tokio::test]
#[serial_test::serial]
async fn failed_period_snapshot_rolls_back_every_partial_balance_and_close_marker() {
    let (pool, profile_name) = setup_accounting_db().await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("atomic-period-close-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2027-01-01".to_string(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .expect("period must configure");

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "snapshot failure fixture".to_string(),
            lines: balanced_lines(),
            journal_name: "SNAPFAIL".to_string(),
            accounting_date: "2027-01-15".to_string(),
        },
    )
    .await
    .expect("journal must post");
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect("journal must close");

    sqlx::query("CREATE SEQUENCE period_snapshot_failure_counter")
        .execute(&pool)
        .await
        .expect("failure counter must be created");
    sqlx::query(
        r#"CREATE FUNCTION fail_second_period_snapshot_row()
           RETURNS TRIGGER LANGUAGE plpgsql AS $$
           BEGIN
             IF nextval('period_snapshot_failure_counter') >= 2 THEN
               RAISE EXCEPTION 'injected period snapshot failure';
             END IF;
             RETURN NEW;
           END;
           $$"#,
    )
    .execute(&pool)
    .await
    .expect("failure function must be created");
    sqlx::query(
        r#"CREATE TRIGGER fail_period_snapshot_for_atomicity_test
           BEFORE INSERT ON period_balances
           FOR EACH ROW EXECUTE FUNCTION fail_second_period_snapshot_row()"#,
    )
    .execute(&pool)
    .await
    .expect("failure trigger must be created");

    let failure = close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: period.id,
        },
        accountant_id,
    )
    .await
    .expect_err("injected second-row failure must abort period close");

    sqlx::query(
        "DROP TRIGGER fail_period_snapshot_for_atomicity_test ON period_balances",
    )
    .execute(&pool)
    .await
    .expect("failure trigger must be removed");
    sqlx::query("DROP FUNCTION fail_second_period_snapshot_row()")
        .execute(&pool)
        .await
        .expect("failure function must be removed");
    sqlx::query("DROP SEQUENCE period_snapshot_failure_counter")
        .execute(&pool)
        .await
        .expect("failure counter must be removed");

    assert_eq!(failure.code(), Code::Internal);
    let state = sqlx::query_as::<_, (String, Option<jiff_sqlx::Timestamp>, i64, i64)>(
        r#"SELECT period.status, period.closed_at,
                  (SELECT COUNT(*)::BIGINT FROM period_balances balance
                   WHERE balance.period_id = period.id),
                  (SELECT COUNT(*)::BIGINT FROM denomination_balances balance
                   WHERE balance.period_id = period.id)
           FROM periods period WHERE period.id = $1"#,
    )
    .bind(period.id)
    .fetch_one(&pool)
    .await
    .expect("failed period state must remain readable");
    assert_eq!(state.0, "open");
    assert!(state.1.is_none());
    assert_eq!(state.2, 0);
    assert_eq!(state.3, 0);
}

#[tokio::test]
#[serial_test::serial]
async fn internal_closes_preserve_the_annual_workspace_and_close_atomically() {
    use common::proto::kompress::accounting::ListAccountingPeriodsRequest;
    use server::modules::accounting::{list_accounting_periods, list_closing_periods};
    let (pool, profile) = setup_accounting_db().await;
    let actor: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, timezone, phone_country) VALUES ('internal-closer', 'accountant', 'UTC', 'SK') RETURNING id")
        .fetch_one(&pool).await.unwrap();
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
    for (parent, start) in [
        (annual.id, "2027-02-01"),
        (annual.id, "2027-04-01"),
        (annual.id, "2028-01-01"),
        (january.id, "2027-01-01"),
    ] {
        assert!(
            configure_closing_period(
                &pool,
                ConfigureClosingPeriodRequest {
                    financial_year_id: parent,
                    period_start: start.into(),
                    period_type: AccountingPeriodType::Partial.into(),
                    period_end: start.into(),
                }
            )
            .await
            .is_err()
        );
    }
    let repeated = configure_closing_period(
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
    assert_eq!(repeated.id, january.id);
    let workspace = list_accounting_periods(
        &pool,
        ListAccountingPeriodsRequest {
            profile_name: profile.clone(),
        },
    )
    .await
    .unwrap();
    assert_eq!(workspace.periods.len(), 1);
    assert_eq!(workspace.periods[0].id, annual.id);
    assert_eq!(
        list_closing_periods(&pool, annual.id)
            .await
            .unwrap()
            .periods
            .len(),
        2
    );
    assert_eq!(
        close_accounting_period(
            &pool,
            CloseAccountingPeriodRequest {
                period_id: february.id,
                revaluation_preview: String::new()
            },
            actor
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );

    let january_journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile.clone(),
            journal_id: None,
            currency: "EUR".into(),
            description: "January".into(),
            lines: balanced_lines(),
            journal_name: "INT-JAN".into(),
            accounting_date: "2027-01-15".into(),
        },
    )
    .await
    .unwrap();
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile.clone(),
            journal_id: january_journal.id,
        },
        actor,
    )
    .await
    .unwrap();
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
    assert_eq!(
        reopen_journal(
            &pool,
            ReopenJournalRequest {
                profile_name: profile.clone(),
                journal_id: january_journal.id
            }
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    let february_journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile.clone(),
            journal_id: None,
            currency: "EUR".into(),
            description: "February".into(),
            lines: balanced_lines(),
            journal_name: "INT-FEB".into(),
            accounting_date: "2027-02-15".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        close_accounting_period(
            &pool,
            CloseAccountingPeriodRequest {
                period_id: annual.id,
                revaluation_preview: String::new()
            },
            actor
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    let after_failure = list_closing_periods(&pool, annual.id).await.unwrap();
    assert_eq!(after_failure.periods.len(), 2);
    assert_eq!(
        after_failure.periods[0].status,
        AccountingPeriodStatus::Closed as i32
    );
    assert_eq!(
        after_failure.periods[1].status,
        AccountingPeriodStatus::Open as i32
    );

    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile.clone(),
            journal_id: february_journal.id,
        },
        actor,
    )
    .await
    .unwrap();
    sqlx::query("CREATE FUNCTION reject_final_internal_close() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected closing failure'; END $$")
        .execute(&pool).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER reject_final_internal_close BEFORE UPDATE ON periods FOR EACH ROW WHEN (NEW.financial_year_id = {} AND NEW.period_end = DATE '2027-12-31' AND NEW.status = 'closed') EXECUTE FUNCTION reject_final_internal_close()", annual.id
    ))).execute(&pool).await.unwrap();
    assert!(
        close_accounting_period(
            &pool,
            CloseAccountingPeriodRequest {
                period_id: annual.id,
                revaluation_preview: String::new()
            },
            actor
        )
        .await
        .is_err()
    );
    let rolled_back = list_closing_periods(&pool, annual.id)
        .await
        .unwrap()
        .periods;
    assert_eq!(rolled_back.len(), 2);
    assert_eq!(rolled_back[1].status, AccountingPeriodStatus::Open as i32);
    assert!(
        list_period_balances(
            &pool,
            ListPeriodBalancesRequest {
                period_id: february.id,
                preview_revaluation: false
            }
        )
        .await
        .unwrap()
        .balances
        .is_empty()
    );
    sqlx::query("DROP TRIGGER reject_final_internal_close ON periods")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DROP FUNCTION reject_final_internal_close()")
        .execute(&pool)
        .await
        .unwrap();
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: annual.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap();
    let children = list_closing_periods(&pool, annual.id)
        .await
        .unwrap()
        .periods;
    assert_eq!(children.len(), 3);
    assert_eq!(children[2].period_start, "2027-03-01");
    assert_eq!(children[2].period_end, "2027-12-31");
    assert!(
        children
            .iter()
            .all(|p| p.status == AccountingPeriodStatus::Closed as i32)
    );
    let annual_report = get_trial_balance(
        &pool,
        GetTrialBalanceRequest {
            period_id: annual.id,
        },
    )
    .await
    .unwrap();
    assert_eq!(annual_report.totals.unwrap().period_debit.as_ref().unwrap().amount, "2000.00");
    let february_balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: february.id,
            preview_revaluation: false,
        },
    )
    .await
    .unwrap();
    let cash = february_balances
        .balances
        .iter()
        .find(|b| b.account == "221")
        .unwrap();
    assert_eq!(cash.opening_balance.as_ref().unwrap().amount, "1000.00");
    assert_eq!(cash.period_debit.as_ref().unwrap().amount, "1000.00");
    assert_eq!(cash.closing_balance.as_ref().unwrap().amount, "2000.00");
    assert_eq!(
        reopen_accounting_period(
            &pool,
            ReopenAccountingPeriodRequest {
                period_id: january.id,
                ..Default::default()
            },
            actor
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: annual.id,
            ..Default::default()
        },
        actor,
    )
    .await
    .unwrap();
    assert!(
        list_closing_periods(&pool, annual.id)
            .await
            .unwrap()
            .periods
            .iter()
            .all(|p| p.status == AccountingPeriodStatus::Open as i32)
    );
    let snapshots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM period_balances WHERE period_id IN (SELECT id FROM periods WHERE financial_year_id = $1 OR id = $1)")
        .bind(annual.id).fetch_one(&pool).await.unwrap();
    assert_eq!(snapshots, 0);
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
    assert_eq!(
        reopen_accounting_period(
            &pool,
            ReopenAccountingPeriodRequest {
                period_id: january.id,
                ..Default::default()
            },
            actor
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: february.id,
            ..Default::default()
        },
        actor,
    )
    .await
    .unwrap();
    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: january.id,
            ..Default::default()
        },
        actor,
    )
    .await
    .unwrap();
    reopen_journal(
        &pool,
        ReopenJournalRequest {
            profile_name: profile,
            journal_id: january_journal.id,
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn journal_stores_the_configured_annual_period_for_different_posting_dates() {
    let (pool, profile) = setup_accounting_db().await;
    let period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile.clone(),
            period_start: "2017-01-01".into(),
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .unwrap();
    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile.clone(),
            journal_id: None,
            journal_name: "7107".into(),
            currency: "EUR".into(),
            description: String::new(),
            lines: balanced_lines(),
            accounting_date: "2017-12-06".into(),
        },
    )
    .await
    .unwrap();
    let appended = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile.clone(),
            journal_id: Some(journal.id),
            journal_name: String::new(),
            currency: String::new(),
            description: String::new(),
            lines: balanced_lines(),
            accounting_date: "2017-12-15".into(),
        },
    )
    .await
    .unwrap();
    assert_eq!(appended.id, journal.id);
    assert_eq!(appended.accounting_period_id, period.id);
    assert_eq!(appended.period_start, "2017-01-01");
    assert_eq!(appended.period_end, "2017-12-31");
    assert_eq!(appended.lines.len(), 4);
    let stored: i64 =
        sqlx::query_scalar("SELECT accounting_period_id FROM journal_books WHERE id = $1")
            .bind(journal.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stored, period.id);
    let has_date: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'journal_books' AND column_name = 'accounting_date')",
    ).fetch_one(&pool).await.unwrap();
    assert!(!has_date);
}

use std::collections::HashMap;

use common::proto::komp_ac::accounting::financial_reports_server::FinancialReports;
use common::proto::komp_ac::accounting::*;
use common::proto::komp_ac::table_definition::{
    self as td, table_definition_server::TableDefinition,
};
use common::proto::komp_ac::tables_data::PostTableDataRequest;
use common::proto::komp_ac::common::{CellValue as Value, cell_value::Kind};
use server::db::DatabaseContext;
use server::modules::accounting::{
    close_accounting_period, close_journal, configure_accounting_period, post_journal,
    reopen_accounting_period,
};
use server::modules::financial_reports_basic::grpc::FinancialReportsService;
use tonic::{Code, Request};
use uuid::Uuid;

use crate::common::{
    enable_profile_modules, money, setup_isolated_db, superadmin_request, test_profile_name,
};

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.into())),
    }
}

async fn grant(
    pool: &DatabaseContext,
    profile: &str,
    export: &str,
    decision: td::ModuleDataAccessDecision,
) {
    let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
    let scope = Some(td::ModuleScope {
        target: Some(td::module_scope::Target::ProfileName(profile.into())),
    });
    let current = service
        .get_module_configuration(superadmin_request(td::GetModuleConfigurationRequest {
            scope: scope.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    service
        .set_module_configuration(superadmin_request(td::SetModuleConfigurationRequest {
            scope,
            enabled_modules: current.selected_modules,
            accounting_currency: String::new(),
            data_access_updates: vec![td::ModuleDataAccessUpdate {
                requesting_module: "financial_reports_basic".into(),
                export_id: Some(td::ModuleDataExportId {
                    providing_module: "accounting".into(),
                    name: export.into(),
                    version: 1,
                }),
                decision: decision.into(),
            }],
        }))
        .await
        .unwrap();
}

async fn setup() -> (
    DatabaseContext,
    String,
    Uuid,
    AccountingPeriod,
    FinancialReportsService,
) {
    setup_with_period_type(AccountingPeriodType::Month).await
}

async fn setup_with_period_type(
    period_type: AccountingPeriodType,
) -> (
    DatabaseContext,
    String,
    Uuid,
    AccountingPeriod,
    FinancialReportsService,
) {
    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    enable_profile_modules(
        &pool,
        &profile,
        &["accounting", "exchange_rates", "financial_reports_basic"],
    )
    .await;
    server::table_definition::post_table_definition(
        &pool,
        td::PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "my_accounts".into(),
            accounting_currency: "EUR".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "account".into(),
                    field_type: "account".into(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Classification renamed".into(),
                    field_type: "account_statement_class".into(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "Expected side renamed".into(),
                    field_type: "account_balance_side".into(),
                    ..Default::default()
                },
            ],
            row_display_columns: vec!["account".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    for (account, class) in [("cash", "A"), ("sales", "V"), ("capital", "P")] {
        server::tables_data::post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: "my_accounts".into(),
                data: HashMap::from([
                    ("account".into(), text(account)),
                    ("Classification renamed".into(), text(class)),
                    ("Expected side renamed".into(), text("either")),
                ]),
            },
            &indexer,
        )
        .await
        .unwrap();
    }
    let result_account: i64 = sqlx::query_scalar("SELECT account.id FROM ledger_accounts account JOIN schemas profile ON profile.id = account.schema_id WHERE profile.name = $1 AND account.full_path = 'capital'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    server::tables_data::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "profit_loss_transfer_rules".into(),
            data: HashMap::from([("result_account".into(), crate::common::link_cell(result_account))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    // Rename the public ACCOUNT alias after insertion. Source readers must use
    // its registered physical column, not assume the alias is still "account".
    crate::common::set_single_column_alias(
        &pool,
        crate::common::SingleColumnAliasChange {
            profile_name: profile.clone(),
            table_name: "my_accounts".into(),
            old_column_name: "account".into(),
            new_column_name: "Account number renamed".into(),
        },
    )
    .await
    .unwrap();
    for export in [
        "period_balances",
        "report_account_metadata",
        "report_closing_activity",
    ] {
        grant(&pool, &profile, export, td::ModuleDataAccessDecision::Allow).await;
    }
    let actor: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, timezone, phone_country) VALUES ('reports-accountant', 'accountant', 'Europe/Bratislava', 'SK') RETURNING id")
        .fetch_one(&pool).await.unwrap();
    let period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile.clone(),
            period_start: "2027-01-01".into(),
            period_type: period_type.into(),
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .unwrap();
    if period_type == AccountingPeriodType::Year {
        server::modules::accounting::configure_closing_period(
            &pool,
            ConfigureClosingPeriodRequest {
                financial_year_id: period.id,
                period_start: "2027-01-01".into(),
                period_type: AccountingPeriodType::Month.into(),
                period_end: String::new(),
            },
        )
        .await
        .unwrap();
    }
    post(&pool, &profile, actor, "sale", "cash", "sales").await;
    let service = FinancialReportsService {
        db_pool: (*pool).clone(),
    };
    (pool, profile, actor, period, service)
}

async fn post(
    pool: &DatabaseContext,
    profile: &str,
    actor: Uuid,
    name: &str,
    debit: &str,
    credit: &str,
) -> i64 {
    let journal = post_journal(
        pool,
        PostJournalRequest {
            profile_name: profile.into(),
            journal_id: None,
            currency: "EUR".into(),
            description: name.into(),
            journal_name: name.into(),
            accounting_date: "2027-01-31".into(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: debit.into(),
                    amount: money("100", "EUR"),
                    description: String::new(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: credit.into(),
                    amount: money("100", "EUR"),
                    description: String::new(),
                    conversion_options: None,
                },
            ],
        },
    )
    .await
    .unwrap();
    close_journal(
        pool,
        CloseJournalRequest {
            profile_name: profile.into(),
            journal_id: journal.id,
        },
        actor,
    )
    .await
    .unwrap();
    journal.id
}

fn query(profile: &str, period: i64) -> FinancialReportRequest {
    FinancialReportRequest {
        profile_name: profile.into(),
        period_id: period,
        basis: FinancialReportBasis::Posted.into(),
        closing_journals: Vec::new(),
        first_period_id: 0,
    }
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_use_catalogue_fields_and_preserve_saved_sources_after_edits_and_reopen()
{
    let (pool, profile, actor, period, service) = setup().await;
    let request = query(&profile, period.id);
    let preview = service
        .preview_financial_reports(superadmin_request(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(preview.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, "100.00");
    assert_eq!(preview.balance_sheet.as_ref().unwrap().assets.as_ref().unwrap().amount, "100.00");
    assert_eq!(
        service
            .finalize_financial_reports(superadmin_request(request.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap();
    let saved = service
        .finalize_financial_reports(superadmin_request(request.clone()))
        .await
        .unwrap()
        .into_inner();
    let get = GetFinancialReportRequest {
        profile_name: profile.clone(),
        report_id: saved.id,
    };
    assert_eq!(
        service
            .get_financial_report(superadmin_request(get.clone()))
            .await
            .unwrap()
            .into_inner()
            .report,
        saved.report
    );
    let list = service
        .list_financial_reports(superadmin_request(ListFinancialReportsRequest {
            profile_name: profile.clone(),
            before_id: 0,
            limit: 1,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(list.reports.len(), 1);
    assert_eq!(list.reports[0].id, saved.id);
    assert_eq!(list.next_before_id, 0);
    let column = crate::common::resolve_db_column_name(
        &pool,
        &profile,
        "my_accounts",
        "Classification renamed",
    )
    .await;
    // Deliberately alter current source metadata. A historical result must not
    // reread classifications, even though a new preview sees the edit.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{}\".my_accounts SET \"{}\" = 'P' WHERE \"{}\" = 'V'",
        profile.replace('"', "\"\""),
        column.replace('"', "\"\""),
        column.replace('"', "\"\"")
    )))
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        service
            .preview_financial_reports(superadmin_request(request.clone()))
            .await
            .unwrap()
            .into_inner()
            .profit_and_loss
            .unwrap()
            .result
            .as_ref()
            .unwrap()
            .amount,
        "0.00"
    );
    assert_eq!(
        service
            .get_financial_report(superadmin_request(get.clone()))
            .await
            .unwrap()
            .into_inner()
            .report,
        saved.report
    );
    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: period.id,
        },
        actor,
    )
    .await
    .unwrap();
    let historical = service
        .get_financial_report(superadmin_request(get.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        historical.period_state,
        i32::from(FinancialReportPeriodState::ReopenedOrChanged)
    );
    assert_eq!(historical.report, saved.report);
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap();
    assert_eq!(
        service
            .get_financial_report(superadmin_request(get.clone()))
            .await
            .unwrap()
            .into_inner()
            .period_state,
        i32::from(FinancialReportPeriodState::ReopenedOrChanged)
    );
    grant(
        &pool,
        &profile,
        "report_account_metadata",
        td::ModuleDataAccessDecision::Revoke,
    )
    .await;
    assert_eq!(
        service
            .get_financial_report(superadmin_request(get))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        service
            .preview_financial_reports(superadmin_request(request))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    server::modules::financial_reports_basic::get_trial_balance(
        &pool,
        GetTrialBalanceRequest {
            period_id: period.id,
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_validate_closing_scope_and_require_user_and_module_permissions() {
    let (pool, profile, actor, period, service) = setup().await;
    let closing = post(&pool, &profile, actor, "closing", "sales", "capital").await;
    let mut request = query(&profile, period.id);
    assert_eq!(
        service
            .preview_financial_reports(superadmin_request(request.clone()))
            .await
            .unwrap()
            .into_inner()
            .profit_and_loss
            .unwrap()
            .result
            .as_ref()
            .unwrap()
            .amount,
        "0.00"
    );
    request.basis = FinancialReportBasis::BeforeTechnicalClosing.into();
    request.closing_journals = vec![technical_closing(closing)];
    let report = service
        .preview_financial_reports(superadmin_request(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(report.profit_and_loss.unwrap().result.as_ref().unwrap().amount, "100.00");
    assert_eq!(
        report.balance_sheet.as_ref().unwrap().untransferred_result.as_ref().unwrap().amount,
        "100.00"
    );
    assert_eq!(report.balance_sheet.unwrap().equity_and_liabilities.as_ref().unwrap().amount, "0.00");
    request.closing_journals = vec![technical_closing(i64::MAX)];
    assert_eq!(
        service
            .preview_financial_reports(superadmin_request(request.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    request.closing_journals = vec![technical_closing(closing)];
    grant(
        &pool,
        &profile,
        "report_closing_activity",
        td::ModuleDataAccessDecision::Revoke,
    )
    .await;
    assert_eq!(
        service
            .preview_financial_reports(superadmin_request(request.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        service
            .preview_financial_reports(Request::new(query(&profile, period.id)))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let other = format!("{profile}_other");
    enable_profile_modules(
        &pool,
        &other,
        &["accounting", "exchange_rates", "financial_reports_basic"],
    )
    .await;
    server::table_definition::post_table_definition(
        &pool,
        td::PostTableDefinitionRequest {
            profile_name: other.clone(),
            table_name: "other_accounts".into(),
            accounting_currency: "EUR".into(),
            columns: vec![td::ColumnDefinition {
                name: "account".into(),
                field_type: "account".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["account".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for export in [
        "period_balances",
        "report_account_metadata",
        "report_closing_activity",
    ] {
        grant(&pool, &other, export, td::ModuleDataAccessDecision::Allow).await;
    }
    let mut wrong_profile = query(&other, period.id);
    assert_eq!(
        service
            .preview_financial_reports(superadmin_request(wrong_profile.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let other_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: other.clone(),
            period_start: "2027-01-01".into(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
            previous_period_id: None,
        },
    )
    .await
    .unwrap();
    let cross_profile_closing = FinancialReportRequest {
        profile_name: other,
        period_id: other_period.id,
        basis: FinancialReportBasis::BeforeTechnicalClosing.into(),
        closing_journals: vec![technical_closing(closing)],
        first_period_id: 0,
    };
    assert_eq!(
        service
            .preview_financial_reports(superadmin_request(cross_profile_closing))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    // A role without grants cannot obtain financial data even when the module
    // itself has every required approval.
    wrong_profile.profile_name = profile.clone();
    let mut denied = superadmin_request(wrong_profile);
    denied
        .extensions_mut()
        .insert(server::auth::middleware::AuthenticatedUser {
            id: Uuid::nil(),
            role: "financial-report-test-no-grants".into(),
        });
    assert_eq!(
        service
            .preview_financial_reports(denied)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')",
    )
    .bind(format!("journal:{profile}"))
    .execute(&pool)
    .await
    .unwrap();
    server::auth::rbac::policy::reload(&pool).await.unwrap();
    let as_accountant = || {
        let mut request = superadmin_request(query(&profile, period.id));
        request
            .extensions_mut()
            .insert(server::auth::middleware::AuthenticatedUser {
                id: Uuid::nil(),
                role: "accountant".into(),
            });
        request
    };
    assert_eq!(
        service
            .preview_financial_reports(as_accountant())
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    sqlx::query(
        "INSERT INTO role_permissions (role, object, action) VALUES ('accountant', $1, 'read')",
    )
    .bind(format!("data:{profile}/my_accounts"))
    .execute(&pool)
    .await
    .unwrap();
    server::auth::rbac::policy::reload(&pool).await.unwrap();
    service
        .preview_financial_reports(as_accountant())
        .await
        .unwrap();
}

fn technical_closing(id: i64) -> TechnicalClosingJournal {
    TechnicalClosingJournal {
        journal_id: id,
        kind: TechnicalClosingKind::IncomeTransfer.into(),
        closing_account: "capital".into(),
    }
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_restore_complete_technical_closing() {
    let (pool, profile, actor, period, service) = setup().await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    server::tables_data::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "my_accounts".into(),
            data: HashMap::from([("Account number renamed".into(), text("closing_control"))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let income = post(&pool, &profile, actor, "income", "sales", "capital").await;
    let equity = post(
        &pool,
        &profile,
        actor,
        "equity",
        "capital",
        "closing_control",
    )
    .await;
    let assets = post(&pool, &profile, actor, "assets", "closing_control", "cash").await;
    let mut request = query(&profile, period.id);
    request.basis = FinancialReportBasis::BeforeTechnicalClosing.into();
    request.closing_journals = vec![technical_closing(income)];
    for id in [equity, assets] {
        request.closing_journals.push(TechnicalClosingJournal {
            journal_id: id,
            kind: TechnicalClosingKind::BalanceTransfer.into(),
            closing_account: "closing_control".into(),
        });
    }
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap();
    let saved = service
        .finalize_financial_reports(superadmin_request(request))
        .await
        .unwrap()
        .into_inner();
    let report = saved.report.unwrap();
    assert_eq!(report.balance_sheet.as_ref().unwrap().assets.as_ref().unwrap().amount, "100.00");
    assert_eq!(report.balance_sheet.as_ref().unwrap().difference.as_ref().unwrap().amount, "0.00");
    assert_eq!(report.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, "100.00");
    let totals = report
        .trial_balance
        .as_ref()
        .unwrap()
        .totals
        .as_ref()
        .unwrap();
    assert_eq!(totals.period_debit.as_ref().unwrap().amount, "100.00");
    assert_eq!(totals.period_credit.as_ref().unwrap().amount, "100.00");
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_reject_revaluation_and_reversal_journals_as_closing() {
    let (pool, profile, actor, period, service) = setup().await;
    let journal = post(&pool, &profile, actor, "closing", "sales", "capital").await;
    let mut request = query(&profile, period.id);
    request.basis = FinancialReportBasis::BeforeTechnicalClosing.into();
    request.closing_journals = vec![technical_closing(journal)];
    // Even a journal shaped like a technical transfer must remain when it belongs to revaluation.
    let run: i64 = sqlx::query_scalar("INSERT INTO accounting_revaluation_runs (period_id, schema_id, journal_id, evidence, created_by) SELECT $1, id, $3, '[]'::jsonb, $4 FROM schemas WHERE name = $2 RETURNING id")
        .bind(period.id).bind(&profile).bind(journal).bind(actor).fetch_one(&pool).await.unwrap();
    let error = service
        .preview_financial_reports(superadmin_request(request.clone()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("revaluation"));
    sqlx::query("UPDATE accounting_revaluation_runs SET journal_id = NULL, reversal_journal_id = $2 WHERE id = $1")
        .bind(run).bind(journal).execute(&pool).await.unwrap();
    assert!(
        service
            .preview_financial_reports(superadmin_request(request))
            .await
            .unwrap_err()
            .message()
            .contains("revaluation")
    );
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_use_one_connection_for_preview_finalize_get_and_list() {
    let (pool, profile, actor, period, _) = setup().await;
    let single = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(1))
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let service = FinancialReportsService {
        db_pool: single.clone(),
    };
    service
        .preview_financial_reports(superadmin_request(query(&profile, period.id)))
        .await
        .unwrap();
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap();
    let saved = service
        .finalize_financial_reports(superadmin_request(query(&profile, period.id)))
        .await
        .unwrap()
        .into_inner();
    service
        .get_financial_report(superadmin_request(GetFinancialReportRequest {
            profile_name: profile.clone(),
            report_id: saved.id,
        }))
        .await
        .unwrap();
    service
        .list_financial_reports(superadmin_request(ListFinancialReportsRequest {
            profile_name: profile,
            before_id: 0,
            limit: 10,
        }))
        .await
        .unwrap();
    single.close().await;
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_combine_months_and_track_every_saved_period_generation() {
    use server::modules::accounting::configure_closing_period;
    let (pool, profile, actor, annual, service) =
        setup_with_period_type(AccountingPeriodType::Year).await;
    let first = configure_closing_period(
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
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: first.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap();
    let last = configure_closing_period(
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
    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile.clone(),
            currency: "EUR".into(),
            journal_name: "febsale".into(),
            accounting_date: "2027-02-28".into(),
            lines: vec![
                JournalLineInput {
                    account: "cash".into(),
                    side: JournalSide::Debit.into(),
                    amount: money("250", "EUR"),
                    ..Default::default()
                },
                JournalLineInput {
                    account: "sales".into(),
                    side: JournalSide::Credit.into(),
                    amount: money("250", "EUR"),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile.clone(),
            journal_id: journal.id,
        },
        actor,
    )
    .await
    .unwrap();
    let annual_preview = service
        .preview_financial_reports(superadmin_request(query(&profile, annual.id)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        annual_preview.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount,
        "350.00"
    );
    assert_eq!(annual_preview.source.as_ref().unwrap().periods.len(), 1);
    let mut mixed = query(&profile, annual.id);
    mixed.first_period_id = first.id;
    assert!(
        service
            .preview_financial_reports(superadmin_request(mixed))
            .await
            .is_err()
    );
    let mut request = query(&profile, last.id);
    request.first_period_id = first.id;
    let preview = service
        .preview_financial_reports(superadmin_request(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(preview.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, "350.00");
    assert_eq!(preview.balance_sheet.as_ref().unwrap().assets.as_ref().unwrap().amount, "350.00");
    assert_eq!(preview.source.as_ref().unwrap().periods.len(), 2);
    assert_eq!(
        service
            .finalize_financial_reports(superadmin_request(request.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: last.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap();
    let saved = service
        .finalize_financial_reports(superadmin_request(request))
        .await
        .unwrap()
        .into_inner();
    let get = GetFinancialReportRequest {
        profile_name: profile.clone(),
        report_id: saved.id,
    };
    assert_eq!(
        service
            .get_financial_report(superadmin_request(get.clone()))
            .await
            .unwrap()
            .into_inner()
            .period_state,
        i32::from(FinancialReportPeriodState::SameClosedPeriod)
    );
    sqlx::query(
        "UPDATE accounting_periods SET closed_at = closed_at + INTERVAL '1 second' WHERE id = $1",
    )
    .bind(first.id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        service
            .get_financial_report(superadmin_request(get.clone()))
            .await
            .unwrap()
            .into_inner()
            .period_state,
        i32::from(FinancialReportPeriodState::ReopenedOrChanged)
    );
    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest { period_id: last.id },
        actor,
    )
    .await
    .unwrap();
    let historical = service
        .get_financial_report(superadmin_request(get))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        historical.period_state,
        i32::from(FinancialReportPeriodState::ReopenedOrChanged)
    );
    assert_eq!(historical.report, saved.report);
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_include_open_journals_only_when_requested() {
    let (pool, profile, actor, period, service) = setup().await;
    let draft = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile.clone(),
            journal_id: None,
            currency: "EUR".into(),
            description: "Unfinished sale".into(),
            journal_name: "draft-sale".into(),
            accounting_date: "2027-01-31".into(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: "cash".into(),
                amount: money("25", "EUR"),
                description: String::new(),
                conversion_options: None,
            }],
        },
    )
    .await
    .unwrap();
    let posted_request = query(&profile, period.id);
    let posted = service
        .preview_financial_reports(superadmin_request(posted_request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(posted.balance_sheet.as_ref().unwrap().assets.as_ref().unwrap().amount, "100.00");
    let mut draft_request = posted_request.clone();
    draft_request.basis = FinancialReportBasis::IncludeOpenJournals.into();
    let preview = service
        .preview_financial_reports(superadmin_request(draft_request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(preview.source.as_ref().unwrap().basis, draft_request.basis);
    let sheet = preview.balance_sheet.as_ref().unwrap();
    assert_eq!(sheet.assets.as_ref().unwrap().amount, "125.00");
    assert_eq!(sheet.difference.as_ref().unwrap().amount, "25.00");
    assert_eq!(preview.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, "100.00");
    let totals = preview
        .trial_balance
        .as_ref()
        .unwrap()
        .totals
        .as_ref()
        .unwrap();
    assert_eq!(totals.opening_debit.as_ref().unwrap().amount, "0.00");
    assert_eq!(totals.period_debit.as_ref().unwrap().amount, "125.00");
    assert_eq!(totals.period_credit.as_ref().unwrap().amount, "100.00");
    assert!(
        preview
            .issues
            .iter()
            .any(|issue| issue.kind == i32::from(FinancialReportIssueKind::UnbalancedMovement))
    );
    assert_eq!(
        service
            .finalize_financial_reports(superadmin_request(draft_request.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );

    post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile.clone(),
            journal_id: Some(draft.id),
            currency: "EUR".into(),
            description: String::new(),
            journal_name: String::new(),
            accounting_date: "2027-01-31".into(),
            lines: vec![JournalLineInput {
                side: JournalSide::Credit.into(),
                account: "sales".into(),
                amount: money("25", "EUR"),
                description: String::new(),
                conversion_options: None,
            }],
        },
    )
    .await
    .unwrap();
    let balanced = service
        .preview_financial_reports(superadmin_request(draft_request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(balanced.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, "125.00");
    assert_eq!(balanced.balance_sheet.as_ref().unwrap().difference.as_ref().unwrap().amount, "0.00");
    let posted = service
        .preview_financial_reports(superadmin_request(posted_request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(posted.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, "100.00");
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile.clone(),
            journal_id: draft.id,
        },
        actor,
    )
    .await
    .unwrap();
    let posted = service
        .preview_financial_reports(superadmin_request(posted_request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(posted.profit_and_loss, balanced.profit_and_loss);
    assert_eq!(posted.balance_sheet, balanced.balance_sheet);
    assert_eq!(posted.trial_balance, balanced.trial_balance);
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap();
    let frozen = service
        .preview_financial_reports(superadmin_request(draft_request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(frozen.balance_sheet, balanced.balance_sheet);
    assert_eq!(
        service
            .finalize_financial_reports(superadmin_request(draft_request))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    service
        .finalize_financial_reports(superadmin_request(posted_request))
        .await
        .unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn automatic_profit_loss_transfer_reverses_recalculates_and_preserves_saved_reports() {
    use common::proto::komp_ac::tables_data::{GetTableDataRequest, PutTableDataRequest};
    use server::tables_data::{get_table_data, put_table_data};
    let (pool, profile, actor, annual, service) =
        setup_with_period_type(AccountingPeriodType::Year).await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
    for (account, class) in [("custom-expense", "N"), ("new-result", "P")] {
        server::tables_data::post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: "my_accounts".into(),
                data: HashMap::from([
                    ("Account number renamed".into(), text(account)),
                    ("Classification renamed".into(), text(class)),
                ]),
            },
            &indexer,
        )
        .await
        .unwrap();
    }
    let close = CloseAccountingPeriodRequest {
        period_id: annual.id,
        revaluation_preview: String::new(),
    };
    let reopen = ReopenAccountingPeriodRequest {
        period_id: annual.id,
    };
    let request = query(&profile, annual.id);
    service
        .preview_financial_reports(superadmin_request(request.clone()))
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM accounting_profit_loss_transfer_runs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    close_accounting_period(&pool, close.clone(), actor)
        .await
        .unwrap();
    close_accounting_period(&pool, close.clone(), actor)
        .await
        .unwrap();
    let first: (i64, i64) = sqlx::query_as("SELECT id, journal_id FROM accounting_profit_loss_transfer_runs WHERE period_id = $1 AND reversed_at IS NULL")
        .bind(annual.id).fetch_one(&pool).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM accounting_profit_loss_transfer_runs WHERE period_id = $1"
        )
        .bind(annual.id)
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert!(
        server::modules::accounting::reopen_journal(
            &pool,
            ReopenJournalRequest {
                profile_name: profile.clone(),
                journal_id: first.1
            }
        )
        .await
        .is_err()
    );
    let saved = service
        .finalize_financial_reports(superadmin_request(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        saved
            .report
            .as_ref()
            .unwrap()
            .profit_and_loss
            .as_ref()
            .unwrap()
            .result
            .as_ref()
            .unwrap()
            .amount,
        "100.00"
    );
    assert_eq!(
        saved
            .report
            .as_ref()
            .unwrap()
            .source
            .as_ref()
            .unwrap()
            .closing_journals[0]
            .journal_id,
        first.1
    );
    let balance: rust_decimal::Decimal = sqlx::query_scalar("SELECT total FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = 'sales'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    assert!(balance.is_zero());
    reopen_accounting_period(&pool, reopen.clone(), actor)
        .await
        .unwrap();
    reopen_accounting_period(&pool, reopen.clone(), actor)
        .await
        .unwrap();
    let reversal: i64 = sqlx::query_scalar(
        "SELECT reversal_journal_id FROM accounting_profit_loss_transfer_runs WHERE id = $1",
    )
    .bind(first.0)
    .fetch_one(&pool)
    .await
    .unwrap();
    let nonzero: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM (SELECT account_ref FROM journal_lines WHERE journal_entry_id = ANY($1) AND NOT deleted GROUP BY account_ref HAVING SUM(CASE WHEN side = 'debit' THEN amount ELSE -amount END) <> 0) remaining")
        .bind(vec![first.1, reversal]).fetch_one(&pool).await.unwrap();
    assert_eq!(nonzero, 0);
    post(&pool, &profile, actor, "expense1", "custom-expense", "cash").await;
    post(&pool, &profile, actor, "expense2", "custom-expense", "cash").await;
    let rule_id: i64 = sqlx::query_scalar("SELECT id FROM profit_loss_transfer_rules WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND NOT deleted")
        .bind(&profile)
        .fetch_one(&pool).await.unwrap();
    let rule = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "profit_loss_transfer_rules".into(),
            id: rule_id,
        },
    )
    .await
    .unwrap();
    let destination: i64 = sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = 'new-result'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "profit_loss_transfer_rules".into(),
            id: rule_id,
            expected_revision: rule.row_version,
            data: HashMap::from([("result_account".into(), crate::common::link_cell(destination))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    close_accounting_period(&pool, close.clone(), actor)
        .await
        .unwrap();
    let fresh = service
        .preview_financial_reports(superadmin_request(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fresh.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, "-100.00");
    let second: (i64, serde_json::Value) = sqlx::query_as("SELECT journal_id, evidence FROM accounting_profit_loss_transfer_runs WHERE period_id = $1 AND reversed_at IS NULL")
        .bind(annual.id).fetch_one(&pool).await.unwrap();
    assert_ne!(second.0, first.1);
    assert_eq!(second.1["result_account"].as_i64(), Some(destination));
    let history = service
        .get_financial_report(superadmin_request(GetFinancialReportRequest {
            profile_name: profile.clone(),
            report_id: saved.id,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(history.report, saved.report);
    assert_eq!(
        history.period_state,
        i32::from(FinancialReportPeriodState::ReopenedOrChanged)
    );
    for (correction, result) in [("salezero", "0.00"), ("saleprofit", "100.00")] {
        reopen_accounting_period(&pool, reopen.clone(), actor)
            .await
            .unwrap();
        post(&pool, &profile, actor, correction, "cash", "sales").await;
        close_accounting_period(&pool, close.clone(), actor)
            .await
            .unwrap();
        let report = service
            .preview_financial_reports(superadmin_request(request.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(report.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, result);
        let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path IN ('sales', 'custom-expense') AND total <> 0")
            .bind(&profile).fetch_one(&pool).await.unwrap();
        assert_eq!(remaining, 0);
    }
    server::modules::accounting::approve_profile(
        &pool,
        ApproveProfileRequest {
            profile_name: profile.clone(),
        },
        actor,
    )
    .await
    .unwrap();
    assert!(
        reopen_accounting_period(&pool, reopen, actor)
            .await
            .is_err()
    );
}

#[tokio::test]
#[serial_test::serial]
async fn profit_loss_rules_use_alias_resolution_and_validate_the_linked_account() {
    use common::proto::komp_ac::tables_data::{DeleteTableDataRequest, GetTableDataRequest};
    let (pool, profile, actor, annual, _) =
        setup_with_period_type(AccountingPeriodType::Year).await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let id: i64 = sqlx::query_scalar("SELECT id FROM profit_loss_transfer_rules WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND NOT deleted")
        .bind(&profile)
        .fetch_one(&pool).await.unwrap();
    let local_storage: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = 'profit_loss_transfer_rules')")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    assert!(
        !local_storage,
        "Rules must use migration-owned shared storage"
    );
    let account_version: i64 = sqlx::query_scalar(
        "SELECT result_account_version FROM profit_loss_transfer_rules WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        account_version > 0,
        "Catalog writes must resolve the account link version"
    );
    let row = server::tables_data::get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "profit_loss_transfer_rules".into(),
            id,
        },
    )
    .await
    .unwrap();
    let result_account = row.resolved_links["result_account"].id;
    server::tables_data::delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile.clone(),
            table_name: "profit_loss_transfer_rules".into(),
            record_id: id,
            expected_revision: row.row_version,
        },
        &indexer,
        None,
    )
    .await
    .unwrap();
    let error = close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: annual.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap_err();
    assert!(error.message().contains("profit_loss_transfer_rules"));
    crate::common::set_single_column_alias(
        &pool,
        crate::common::SingleColumnAliasChange {
            profile_name: profile.clone(),
            table_name: "profit_loss_transfer_rules".into(),
            old_column_name: "result_account".into(),
            new_column_name: "Destination".into(),
        },
    )
    .await
    .unwrap();
    let request = |data| PostTableDataRequest {
        profile_name: profile.clone(),
        table_name: "profit_loss_transfer_rules".into(),
        data,
    };
    for data in [
        HashMap::from([("result_account".into(), crate::common::link_cell(result_account))]),
        HashMap::from([("unknown".into(), crate::common::link_cell(result_account))]),
        HashMap::from([
            ("Destination".into(), crate::common::link_cell(result_account)),
            (" destination ".into(), crate::common::link_cell(result_account)),
        ]),
    ] {
        assert!(
            server::tables_data::post_table_data(&pool, request(data), &indexer)
                .await
                .is_err()
        );
    }
    let sales: i64 = sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = 'sales'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    assert!(
        server::tables_data::post_table_data(
            &pool,
            request(HashMap::from([(
                "Destination".into(),
                crate::common::link_cell(sales)
            )])),
            &indexer
        )
        .await
        .is_err()
    );
    server::tables_data::post_table_data(
        &pool,
        request(HashMap::from([(
            "Destination".into(),
            crate::common::link_cell(result_account),
        )])),
        &indexer,
    )
    .await
    .unwrap();
    assert_eq!(
        server::tables_data::post_table_data(
            &pool,
            request(HashMap::from([(
                "Destination".into(),
                crate::common::link_cell(result_account)
            )])),
            &indexer
        )
        .await
        .unwrap_err()
        .code(),
        Code::AlreadyExists
    );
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
}

#[tokio::test]
#[serial_test::serial]
async fn annual_profit_loss_transfer_refreshes_internal_snapshots_and_rolls_back_atomically() {
    let (pool, profile, actor, annual, service) =
        setup_with_period_type(AccountingPeriodType::Year).await;
    let january = server::modules::accounting::configure_closing_period(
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
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM accounting_profit_loss_transfer_runs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    sqlx::query("CREATE FUNCTION reject_profit_loss_snapshot() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'snapshot failure'; END; $$").execute(&pool).await.unwrap();
    sqlx::query("CREATE TRIGGER reject_profit_loss_snapshot BEFORE INSERT ON accounting_period_balances FOR EACH ROW EXECUTE FUNCTION reject_profit_loss_snapshot()").execute(&pool).await.unwrap();
    let close = CloseAccountingPeriodRequest {
        period_id: annual.id,
        revaluation_preview: String::new(),
    };
    assert!(
        close_accounting_period(&pool, close.clone(), actor)
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM accounting_profit_loss_transfer_runs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    let source_balance: rust_decimal::Decimal = sqlx::query_scalar("SELECT total FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = 'sales'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    assert_eq!(source_balance, rust_decimal::Decimal::from(-100));
    sqlx::query("DROP TRIGGER reject_profit_loss_snapshot ON accounting_period_balances")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DROP FUNCTION reject_profit_loss_snapshot()")
        .execute(&pool)
        .await
        .unwrap();
    let (first, second) = tokio::join!(
        close_accounting_period(&pool, close.clone(), actor),
        close_accounting_period(&pool, close.clone(), actor)
    );
    assert!(first.is_ok() || second.is_ok());
    for result in [first, second] {
        if let Err(error) = result {
            assert_eq!(error.code(), Code::Aborted);
        }
    }
    close_accounting_period(&pool, close, actor).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM accounting_profit_loss_transfer_runs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    let last: i64 = sqlx::query_scalar("SELECT id FROM accounting_periods WHERE financial_year_id = $1 ORDER BY period_end DESC LIMIT 1")
        .bind(annual.id).fetch_one(&pool).await.unwrap();
    let cleared: String = sqlx::query_scalar("SELECT closing_balance::text FROM accounting_period_balances WHERE period_id = $1 AND account_segments = ARRAY['sales']")
        .bind(last).fetch_one(&pool).await.unwrap();
    assert_eq!(
        cleared.parse::<rust_decimal::Decimal>().unwrap(),
        rust_decimal::Decimal::ZERO
    );
    let report = service
        .preview_financial_reports(superadmin_request(query(&profile, annual.id)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(report.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, "100.00");
    let last_report = service
        .preview_financial_reports(superadmin_request(query(&profile, last)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(last_report.profit_and_loss.as_ref().unwrap().result.as_ref().unwrap().amount, "0.00");
}

#[tokio::test]
#[serial_test::serial]
async fn all_zero_profit_loss_balances_record_a_run_without_empty_journals() {
    let (pool, profile, actor, annual, _) =
        setup_with_period_type(AccountingPeriodType::Year).await;
    post(&pool, &profile, actor, "undo-sale", "sales", "cash").await;
    let close = CloseAccountingPeriodRequest {
        period_id: annual.id,
        revaluation_preview: String::new(),
    };
    close_accounting_period(&pool, close.clone(), actor)
        .await
        .unwrap();
    close_accounting_period(&pool, close, actor).await.unwrap();
    let run: (Option<i64>, serde_json::Value) = sqlx::query_as("SELECT journal_id, evidence FROM accounting_profit_loss_transfer_runs WHERE period_id = $1")
        .bind(annual.id).fetch_one(&pool).await.unwrap();
    assert!(run.0.is_none());
    assert_eq!(run.1["balances"], serde_json::json!([]));
    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: annual.id,
        },
        actor,
    )
    .await
    .unwrap();
    let reversed: bool = sqlx::query_scalar("SELECT reversed_at IS NOT NULL AND reversal_journal_id IS NULL FROM accounting_profit_loss_transfer_runs WHERE period_id = $1")
        .bind(annual.id).fetch_one(&pool).await.unwrap();
    assert!(reversed);
}

#[tokio::test]
#[serial_test::serial]
async fn transfer_policy_unlocks_asset_and_liability_closing_and_preserves_reversal_evidence() {
    use common::proto::komp_ac::tables_data::{GetTableDataRequest, PutTableDataRequest};
    let (pool, profile, accountant, annual, _) =
        setup_with_period_type(AccountingPeriodType::Year).await;
    let admin: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE role = 'superadmin' LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(64);
    server::tables_data::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "my_accounts".into(),
            data: HashMap::from([
                ("Account number renamed".into(), text("reserve")),
                ("Classification renamed".into(), text("P")),
                ("Expected side renamed".into(), text("either")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    post(&pool, &profile, accountant, "cap-entry", "cash", "reserve").await;
    let request = PostTableDataRequest {
        profile_name: profile.clone(),
        table_name: "accounting_transfer_settings".into(),
        data: HashMap::from([(
            "unrestricted_transfers".into(),
            Value {
                kind: Some(Kind::Boolean(false)),
            },
        )]),
    };
    let denied = server::tables_data::post_table_data_idempotent_for_timezone(
        &pool,
        request.clone(),
        accountant,
        Uuid::new_v4(),
        &indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .unwrap_err();
    assert_eq!(denied.code(), Code::PermissionDenied);
    let created = server::tables_data::post_table_data_idempotent_for_timezone(
        &pool,
        request,
        admin,
        Uuid::new_v4(),
        &indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .unwrap();
    server::auth::rbac::authorize_table_for_role(
        &pool,
        "superadmin",
        &profile,
        "accounting_transfer_settings",
        "update",
    )
    .await
    .unwrap();
    assert!(
        server::auth::rbac::authorize_table_for_role(
            &pool,
            "superadmin",
            &profile,
            "my_accounts",
            "update"
        )
        .await
        .is_err()
    );
    let loaded = server::tables_data::get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "accounting_transfer_settings".into(),
            id: created.inserted_id,
        },
    )
    .await
    .unwrap();
    let update = PutTableDataRequest {
        profile_name: profile.clone(),
        table_name: "accounting_transfer_settings".into(),
        id: created.inserted_id,
        expected_revision: loaded.data["row_revision"].parse::<i64>().unwrap(),
        data: HashMap::from([(
            "unrestricted_transfers".into(),
            Value {
                kind: Some(Kind::Boolean(true)),
            },
        )]),
    };
    assert_eq!(
        server::tables_data::put_table_data_for_actor_timezone(
            &pool,
            update.clone(),
            accountant,
            &indexer,
            "Europe/Bratislava",
            Some("SK"),
        )
        .await
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    server::tables_data::put_table_data_for_actor_timezone(
        &pool,
        update.clone(),
        admin,
        &indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .unwrap();
    let copied_profile = format!("{profile}_policy_copy");
    server::table_definition::copy_profile(
        &pool,
        td::CopyProfileRequest {
            source_profile_name: profile.clone(),
            target_profile_name: copied_profile.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let inherited: bool = sqlx::query_scalar("SELECT unrestricted_transfers FROM accounting_transfer_settings WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)")
        .bind(&copied_profile).fetch_one(&pool).await.unwrap();
    assert!(inherited);
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: annual.id,
            revaluation_preview: String::new(),
        },
        accountant,
    )
    .await
    .unwrap();
    let cash_before_selection: rust_decimal::Decimal = sqlx::query_scalar("SELECT total FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = 'cash'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    assert_eq!(
        cash_before_selection,
        rust_decimal::Decimal::from(200),
        "Unlocking must not select A/P accounts automatically"
    );
    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: annual.id,
        },
        accountant,
    )
    .await
    .unwrap();
    crate::common::set_single_column_alias(
        &pool,
        crate::common::SingleColumnAliasChange {
            profile_name: profile.clone(),
            table_name: "accounting_closing_accounts".into(),
            old_column_name: "account".into(),
            new_column_name: "1".into(),
        },
    )
    .await
    .unwrap();
    for data in [
        HashMap::from([("account".into(), crate::common::link_cell(1))]),
        HashMap::from([("unknown".into(), crate::common::link_cell(1))]),
        HashMap::from([("1".into(), crate::common::link_cell(1)), (" 1 ".into(), crate::common::link_cell(1))]),
    ] {
        assert!(
            server::tables_data::post_table_data(
                &pool,
                PostTableDataRequest {
                    profile_name: profile.clone(),
                    table_name: "accounting_closing_accounts".into(),
                    data,
                },
                &indexer
            )
            .await
            .is_err()
        );
    }
    for account in ["cash", "reserve"] {
        let account: i64 = sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = $2")
            .bind(&profile).bind(account).fetch_one(&pool).await.unwrap();
        server::tables_data::post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: "accounting_closing_accounts".into(),
                data: HashMap::from([("1".into(), crate::common::link_cell(account))]),
            },
            &indexer,
        )
        .await
        .unwrap();
    }
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: annual.id,
            revaluation_preview: String::new(),
        },
        accountant,
    )
    .await
    .unwrap();
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND total <> 0")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    assert_eq!(
        remaining, 0,
        "The unlocked asset and liability balances must close together with revenue"
    );
    let snapshot: serde_json::Value = sqlx::query_scalar("SELECT policy_snapshot FROM accounting_profit_loss_transfer_runs WHERE period_id = $1 AND reversed_at IS NULL")
        .bind(annual.id).fetch_one(&pool).await.unwrap();
    assert_eq!(
        snapshot,
        serde_json::json!({"unrestricted_transfers": true})
    );
    let audit: Vec<(serde_json::Value, Uuid)> = sqlx::query_as("SELECT policy, changed_by FROM accounting_transfer_policy_history WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) ORDER BY id")
        .bind(&profile).fetch_all(&pool).await.unwrap();
    assert_eq!(audit.len(), 2);
    assert!(audit.iter().all(|(_, actor)| *actor == admin));
    assert_eq!(audit[0].0["unrestricted_transfers"], false);
    assert_eq!(audit[1].0["unrestricted_transfers"], true);
    let loaded = server::tables_data::get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "accounting_transfer_settings".into(),
            id: created.inserted_id,
        },
    )
    .await
    .unwrap();
    let error = server::tables_data::put_table_data_for_actor_timezone(
        &pool,
        PutTableDataRequest {
            expected_revision: loaded.data["row_revision"].parse::<i64>().unwrap(),
            ..update
        },
        admin,
        &indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "Reopen the profile's closed periods before changing its accounting transfer policy"
    );
    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: annual.id,
        },
        accountant,
    )
    .await
    .unwrap();
    let cash: rust_decimal::Decimal = sqlx::query_scalar("SELECT total FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = 'cash'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    assert_eq!(cash, rust_decimal::Decimal::from(200));
    let loaded = server::tables_data::get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile.clone(),
            table_name: "accounting_transfer_settings".into(),
            id: created.inserted_id,
        },
    )
    .await
    .unwrap();
    server::tables_data::put_table_data_for_actor_timezone(
        &pool,
        PutTableDataRequest {
            profile_name: profile.clone(),
            table_name: "accounting_transfer_settings".into(),
            id: created.inserted_id,
            expected_revision: loaded.data["row_revision"].parse::<i64>().unwrap(),
            data: HashMap::from([(
                "unrestricted_transfers".into(),
                Value {
                    kind: Some(Kind::Boolean(false)),
                },
            )]),
        },
        admin,
        &indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .unwrap();
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: annual.id,
            revaluation_preview: String::new(),
        },
        accountant,
    )
    .await
    .unwrap();
    let cash: rust_decimal::Decimal = sqlx::query_scalar("SELECT total FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = 'cash'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    assert_eq!(
        cash,
        rust_decimal::Decimal::from(200),
        "Off must restore the previous setup even when additional selections exist"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn transfer_policy_defaults_to_off_and_ignores_old_permission_flags() {
    let (pool, profile, actor, annual, _) =
        setup_with_period_type(AccountingPeriodType::Year).await;
    sqlx::query("INSERT INTO accounting_transfer_policy (schema_id, close_assets, automatic_closing) SELECT id, TRUE, FALSE FROM schemas WHERE name = $1")
        .bind(&profile).execute(&pool).await.unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let cash: i64 = sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = 'cash'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    let error = server::tables_data::post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "accounting_closing_accounts".into(),
            data: HashMap::from([("account".into(), crate::common::link_cell(cash))]),
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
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
    let cash: rust_decimal::Decimal = sqlx::query_scalar("SELECT total FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND full_path = 'cash'")
        .bind(&profile).fetch_one(&pool).await.unwrap();
    assert_eq!(cash, rust_decimal::Decimal::from(100));
    let snapshot: serde_json::Value = sqlx::query_scalar("SELECT policy_snapshot FROM accounting_profit_loss_transfer_runs WHERE period_id = $1 AND reversed_at IS NULL")
        .bind(annual.id).fetch_one(&pool).await.unwrap();
    assert_eq!(
        snapshot,
        serde_json::json!({"unrestricted_transfers": false})
    );
}

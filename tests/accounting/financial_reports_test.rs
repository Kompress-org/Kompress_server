use std::collections::HashMap;

use common::proto::komp_ac::accounting::financial_reports_server::FinancialReports;
use common::proto::komp_ac::accounting::*;
use common::proto::komp_ac::table_definition::{
    self as td, table_definition_server::TableDefinition,
};
use common::proto::komp_ac::tables_data::PostTableDataRequest;
use prost_types::{Value, value::Kind};
use server::db::DatabaseContext;
use server::modules::accounting::{
    close_accounting_period, close_journal, configure_accounting_period, post_journal,
    reopen_accounting_period,
};
use server::modules::financial_reports_basic::grpc::FinancialReportsService;
use tonic::{Code, Request};
use uuid::Uuid;

use crate::common::{
    enable_profile_modules, setup_isolated_db, superadmin_request, test_profile_name,
};

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::StringValue(value.into())),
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

async fn setup_with_period_type(period_type: AccountingPeriodType) -> (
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
                    amount: "100".into(),
                    description: String::new(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: credit.into(),
                    amount: "100".into(),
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
    assert_eq!(preview.profit_and_loss.as_ref().unwrap().result, "100");
    assert_eq!(preview.balance_sheet.as_ref().unwrap().assets, "100");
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
            .result,
        "0"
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
            .result,
        "0"
    );
    request.basis = FinancialReportBasis::BeforeTechnicalClosing.into();
    request.closing_journals = vec![technical_closing(closing)];
    let report = service
        .preview_financial_reports(superadmin_request(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(report.profit_and_loss.unwrap().result, "100");
    assert_eq!(
        report.balance_sheet.as_ref().unwrap().untransferred_result,
        "100"
    );
    assert_eq!(report.balance_sheet.unwrap().equity_and_liabilities, "0");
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
    TechnicalClosingJournal { journal_id: id, kind: TechnicalClosingKind::IncomeTransfer.into(), closing_account: "capital".into() }
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_restore_complete_technical_closing() {
    let (pool, profile, actor, period, service) = setup().await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel(16);
    server::tables_data::post_table_data(&pool, PostTableDataRequest {
        profile_name: profile.clone(), table_name: "my_accounts".into(),
        data: HashMap::from([("Account number renamed".into(), text("closing_control"))]),
    }, &indexer).await.unwrap();
    let income = post(&pool, &profile, actor, "income", "sales", "capital").await;
    let equity = post(&pool, &profile, actor, "equity", "capital", "closing_control").await;
    let assets = post(&pool, &profile, actor, "assets", "closing_control", "cash").await;
    let mut request = query(&profile, period.id);
    request.basis = FinancialReportBasis::BeforeTechnicalClosing.into();
    request.closing_journals = vec![technical_closing(income)];
    for id in [equity, assets] {
        request.closing_journals.push(TechnicalClosingJournal {
            journal_id: id, kind: TechnicalClosingKind::BalanceTransfer.into(), closing_account: "closing_control".into(),
        });
    }
    close_accounting_period(&pool, CloseAccountingPeriodRequest { period_id: period.id, revaluation_preview: String::new() }, actor).await.unwrap();
    let saved = service.finalize_financial_reports(superadmin_request(request)).await.unwrap().into_inner();
    let report = saved.report.unwrap();
    assert_eq!(report.balance_sheet.as_ref().unwrap().assets, "100");
    assert_eq!(report.balance_sheet.as_ref().unwrap().difference, "0");
    assert_eq!(report.profit_and_loss.as_ref().unwrap().result, "100");
    let totals = report.trial_balance.as_ref().unwrap().totals.as_ref().unwrap();
    assert_eq!(totals.period_debit, "100");
    assert_eq!(totals.period_credit, "100");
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
    let error = service.preview_financial_reports(superadmin_request(request.clone())).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("revaluation"));
    sqlx::query("UPDATE accounting_revaluation_runs SET journal_id = NULL, reversal_journal_id = $2 WHERE id = $1")
        .bind(run).bind(journal).execute(&pool).await.unwrap();
    assert!(service.preview_financial_reports(superadmin_request(request)).await.unwrap_err().message().contains("revaluation"));
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_use_one_connection_for_preview_finalize_get_and_list() {
    let (pool, profile, actor, period, _) = setup().await;
    let single = sqlx::postgres::PgPoolOptions::new().max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(1))
        .connect_with((*pool.connect_options()).clone()).await.unwrap();
    let service = FinancialReportsService { db_pool: single.clone() };
    service.preview_financial_reports(superadmin_request(query(&profile, period.id))).await.unwrap();
    close_accounting_period(&pool, CloseAccountingPeriodRequest { period_id: period.id, revaluation_preview: String::new() }, actor).await.unwrap();
    let saved = service.finalize_financial_reports(superadmin_request(query(&profile, period.id))).await.unwrap().into_inner();
    service.get_financial_report(superadmin_request(GetFinancialReportRequest { profile_name: profile.clone(), report_id: saved.id })).await.unwrap();
    service.list_financial_reports(superadmin_request(ListFinancialReportsRequest { profile_name: profile, before_id: 0, limit: 10 })).await.unwrap();
    single.close().await;
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_combine_months_and_track_every_saved_period_generation() {
    use server::modules::accounting::configure_closing_period;
    let (pool, profile, actor, annual, service) = setup_with_period_type(AccountingPeriodType::Year).await;
    let first = configure_closing_period(&pool, ConfigureClosingPeriodRequest {
        financial_year_id: annual.id, period_start: "2027-01-01".into(), period_type: AccountingPeriodType::Month.into(), period_end: String::new(),
    }).await.unwrap();
    close_accounting_period(&pool, CloseAccountingPeriodRequest { period_id: first.id, revaluation_preview: String::new() }, actor).await.unwrap();
    let last = configure_closing_period(&pool, ConfigureClosingPeriodRequest {
        financial_year_id: annual.id, period_start: "2027-02-01".into(), period_type: AccountingPeriodType::Month.into(), period_end: String::new(),
    }).await.unwrap();
    let journal = post_journal(&pool, PostJournalRequest {
        profile_name: profile.clone(), currency: "EUR".into(), journal_name: "febsale".into(), accounting_date: "2027-02-28".into(),
        lines: vec![
            JournalLineInput { account: "cash".into(), side: JournalSide::Debit.into(), amount: "250".into(), ..Default::default() },
            JournalLineInput { account: "sales".into(), side: JournalSide::Credit.into(), amount: "250".into(), ..Default::default() },
        ], ..Default::default()
    }).await.unwrap();
    close_journal(&pool, CloseJournalRequest { profile_name: profile.clone(), journal_id: journal.id }, actor).await.unwrap();
    let annual_preview = service.preview_financial_reports(superadmin_request(query(&profile, annual.id))).await.unwrap().into_inner();
    assert_eq!(annual_preview.profit_and_loss.as_ref().unwrap().result, "350");
    assert_eq!(annual_preview.source.as_ref().unwrap().periods.len(), 1);
    let mut mixed = query(&profile, annual.id);
    mixed.first_period_id = first.id;
    assert!(service.preview_financial_reports(superadmin_request(mixed)).await.is_err());
    let mut request = query(&profile, last.id);
    request.first_period_id = first.id;
    let preview = service.preview_financial_reports(superadmin_request(request.clone())).await.unwrap().into_inner();
    assert_eq!(preview.profit_and_loss.as_ref().unwrap().result, "350");
    assert_eq!(preview.balance_sheet.as_ref().unwrap().assets, "350");
    assert_eq!(preview.source.as_ref().unwrap().periods.len(), 2);
    assert_eq!(service.finalize_financial_reports(superadmin_request(request.clone())).await.unwrap_err().code(), Code::FailedPrecondition);
    close_accounting_period(&pool, CloseAccountingPeriodRequest { period_id: last.id, revaluation_preview: String::new() }, actor).await.unwrap();
    let saved = service.finalize_financial_reports(superadmin_request(request)).await.unwrap().into_inner();
    let get = GetFinancialReportRequest { profile_name: profile.clone(), report_id: saved.id };
    assert_eq!(service.get_financial_report(superadmin_request(get.clone())).await.unwrap().into_inner().period_state,
        i32::from(FinancialReportPeriodState::SameClosedPeriod));
    sqlx::query("UPDATE accounting_periods SET closed_at = closed_at + INTERVAL '1 second' WHERE id = $1")
        .bind(first.id).execute(&pool).await.unwrap();
    assert_eq!(service.get_financial_report(superadmin_request(get.clone())).await.unwrap().into_inner().period_state,
        i32::from(FinancialReportPeriodState::ReopenedOrChanged));
    reopen_accounting_period(&pool, ReopenAccountingPeriodRequest { period_id: last.id }, actor).await.unwrap();
    let historical = service.get_financial_report(superadmin_request(get)).await.unwrap().into_inner();
    assert_eq!(historical.period_state, i32::from(FinancialReportPeriodState::ReopenedOrChanged));
    assert_eq!(historical.report, saved.report);
}

#[tokio::test]
#[serial_test::serial]
async fn financial_reports_include_open_journals_only_when_requested() {
    let (pool, profile, actor, period, service) = setup().await;
    let draft = post_journal(&pool, PostJournalRequest {
        profile_name: profile.clone(), journal_id: None, currency: "EUR".into(),
        description: "Unfinished sale".into(), journal_name: "draft-sale".into(),
        accounting_date: "2027-01-31".into(),
        lines: vec![JournalLineInput {
            side: JournalSide::Debit.into(), account: "cash".into(), amount: "25".into(),
            description: String::new(), conversion_options: None,
        }],
    }).await.unwrap();
    let posted_request = query(&profile, period.id);
    let posted = service.preview_financial_reports(superadmin_request(posted_request.clone()))
        .await.unwrap().into_inner();
    assert_eq!(posted.balance_sheet.as_ref().unwrap().assets, "100");
    let mut draft_request = posted_request.clone();
    draft_request.basis = FinancialReportBasis::IncludeOpenJournals.into();
    let preview = service.preview_financial_reports(superadmin_request(draft_request.clone()))
        .await.unwrap().into_inner();
    assert_eq!(preview.source.as_ref().unwrap().basis, draft_request.basis);
    let sheet = preview.balance_sheet.as_ref().unwrap();
    assert_eq!(sheet.assets, "125");
    assert_eq!(sheet.difference, "25");
    assert_eq!(preview.profit_and_loss.as_ref().unwrap().result, "100");
    let totals = preview.trial_balance.as_ref().unwrap().totals.as_ref().unwrap();
    assert_eq!(totals.opening_debit, "0");
    assert_eq!(totals.period_debit, "125");
    assert_eq!(totals.period_credit, "100");
    assert!(preview.issues.iter().any(|issue| issue.kind == i32::from(FinancialReportIssueKind::UnbalancedMovement)));
    assert_eq!(service.finalize_financial_reports(superadmin_request(draft_request.clone()))
        .await.unwrap_err().code(), Code::FailedPrecondition);

    post_journal(&pool, PostJournalRequest {
        profile_name: profile.clone(), journal_id: Some(draft.id), currency: "EUR".into(),
        description: String::new(), journal_name: String::new(), accounting_date: "2027-01-31".into(),
        lines: vec![JournalLineInput {
            side: JournalSide::Credit.into(), account: "sales".into(), amount: "25".into(),
            description: String::new(), conversion_options: None,
        }],
    }).await.unwrap();
    let balanced = service.preview_financial_reports(superadmin_request(draft_request.clone()))
        .await.unwrap().into_inner();
    assert_eq!(balanced.profit_and_loss.as_ref().unwrap().result, "125");
    assert_eq!(balanced.balance_sheet.as_ref().unwrap().difference, "0");
    let posted = service.preview_financial_reports(superadmin_request(posted_request.clone()))
        .await.unwrap().into_inner();
    assert_eq!(posted.profit_and_loss.as_ref().unwrap().result, "100");
    close_journal(&pool, CloseJournalRequest { profile_name: profile.clone(), journal_id: draft.id }, actor)
        .await.unwrap();
    let posted = service.preview_financial_reports(superadmin_request(posted_request.clone()))
        .await.unwrap().into_inner();
    assert_eq!(posted.profit_and_loss, balanced.profit_and_loss);
    assert_eq!(posted.balance_sheet, balanced.balance_sheet);
    assert_eq!(posted.trial_balance, balanced.trial_balance);
    close_accounting_period(&pool, CloseAccountingPeriodRequest {
        period_id: period.id, revaluation_preview: String::new(),
    }, actor).await.unwrap();
    let frozen = service.preview_financial_reports(superadmin_request(draft_request.clone()))
        .await.unwrap().into_inner();
    assert_eq!(frozen.balance_sheet, balanced.balance_sheet);
    assert_eq!(service.finalize_financial_reports(superadmin_request(draft_request))
        .await.unwrap_err().code(), Code::FailedPrecondition);
    service.finalize_financial_reports(superadmin_request(posted_request)).await.unwrap();
}

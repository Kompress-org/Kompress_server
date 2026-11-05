use crate::common::{
    AccountFixture, close_balance_only_fixture, create_account_fixture, enable_profile_modules,
    money, provision_accounting, setup_isolated_db, test_profile_name,
};
use common::proto::komp_ac::accounting::*;
use common::proto::komp_ac::common::{CellValue, cell_value::Kind};
use common::proto::komp_ac::tables_data::{PostTableDataRequest, PutTableDataRequest};
use futures::FutureExt;
use rust_decimal::Decimal;
use server::db::DatabaseContext;
use server::modules::accounting::{
    close_journal, configure_accounting_period, list_period_balances, post_journal_for_actor,
    reopen_accounting_period, reopen_journal,
};
use server::modules::carry_accounts::list_carry_accounts;
use std::collections::HashMap;
use tonic::Code;
use uuid::Uuid;

fn text(value: &str) -> CellValue {
    CellValue {
        kind: Some(Kind::Text(value.into())),
    }
}
fn integer(value: i64) -> CellValue {
    CellValue {
        kind: Some(Kind::Integer(value)),
    }
}

struct Fixture {
    db: DatabaseContext,
    old: String,
    new: String,
    source: i64,
    target: i64,
    actor: Uuid,
    settings: i64,
}

impl Fixture {
    async fn new(module: Option<&str>, liability: bool, missing: bool) -> Self {
        let db = setup_isolated_db().await;
        let old = test_profile_name(&db).await;
        let new = format!("{old}_next");
        provision_accounting(&db, &old).await;
        provision_accounting(&db, &new).await;
        if let Some(module) = module {
            enable_profile_modules(&db, &new, &[module]).await;
        }
        enable_reports(&db, &old).await;
        let actor: Uuid = sqlx::query_scalar(
            "INSERT INTO users (username, role, timezone, phone_country)
             VALUES ('carry-accountant', 'accountant', 'Europe/Bratislava', 'SK') RETURNING id",
        ).fetch_one(&db).await.unwrap();
        let source = configure_accounting_period(&db, ConfigureAccountingPeriodRequest {
            profile_name: old.clone(), period_start: "2026-01-01".into(),
            period_type: AccountingPeriodType::Year.into(), ..Default::default()
        }).await.unwrap().id;
        let target = configure_accounting_period(&db, ConfigureAccountingPeriodRequest {
            profile_name: new.clone(), period_start: "2027-01-01".into(),
            period_type: AccountingPeriodType::Year.into(), previous_period_id: Some(source),
            ..Default::default()
        }).await.unwrap().id;
        create_accounts(&db, &old, &["123", "311", "311101", "311102", "321", "702", "703"]).await;
        create_accounts(&db, &new, &["123", "311", "311101", "321", "315", "315101", "315102", "701"]).await;
        if !missing { create_accounts(&db, &new, &["311102"]).await; }
        let mut fixture = Self { db, old, new, source, target, actor, settings: 0 };
        if module.is_some() {
            let closing = fixture.account(&fixture.old, "702").await;
            let opening = fixture.account(&fixture.new, "701").await;
            fixture.settings = fixture.post("carry_account_settings", vec![
                ("target_period_id", integer(target)), ("closing_account", integer(closing)),
                ("opening_account", integer(opening)), ("root_level", integer(3)),
            ]).await;
        }
        let counter = if liability { "321" } else { "702" };
        let lines = [("123", 1000_i64), ("311101", 200), ("311102", 300), (counter, -1500)]
            .into_iter().map(|(number, amount)| JournalLineInput {
                account: number.into(), side: if amount > 0 { JournalSide::Debit.into() } else { JournalSide::Credit.into() },
                amount: money(&amount.abs().to_string(), "EUR"), ..Default::default()
            }).collect();
        post_closed(&fixture.db, &fixture.old, lines, actor).await;
        fixture
    }
    async fn account(&self, profile: &str, number: &str) -> i64 {
        server::modules::accounting::resolve_external_account_id(&self.db, profile, number)
            .await
            .unwrap()
    }
    async fn post(&self, table: &str, values: Vec<(&str, CellValue)>) -> i64 {
        let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
        server::tables_data::post_table_data_idempotent_for_timezone(
            &self.db,
            PostTableDataRequest {
                profile_name: self.new.clone(),
                table_name: table.into(),
                data: values
                    .into_iter()
                    .map(|(key, value)| (key.into(), value))
                    .collect(),
            },
            self.actor,
            Uuid::new_v4(),
            &indexer,
            "Europe/Bratislava",
            Some("SK"),
        )
        .await
        .unwrap()
        .inserted_id
    }
    async fn update(
        &self,
        table: &str,
        id: i64,
        values: Vec<(&str, CellValue)>,
    ) -> Result<(), tonic::Status> {
        let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {table} WHERE id = $1"
        )))
        .bind(id)
        .fetch_one(&self.db)
        .await
        .unwrap();
        let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
        server::tables_data::put_table_data_confirmed_for_actor_timezone(
            &self.db,
            PutTableDataRequest {
                profile_name: self.new.clone(),
                table_name: table.into(),
                id,
                expected_revision: revision,
                data: values
                    .into_iter()
                    .map(|(key, value)| (key.into(), value))
                    .collect(),
            },
            self.actor,
            &indexer,
            "Europe/Bratislava",
            Some("SK"),
            vec![self.new.clone()],
        )
        .await
        .map(|_| ())
    }
    async fn close(&self) {
        close_balance_only_fixture(
            &self.db,
            CloseAccountingPeriodRequest {
                period_id: self.source,
                ..Default::default()
            },
            self.actor,
        )
        .await
        .unwrap();
    }
    async fn reopen(&self) {
        reopen_accounting_period(
            &self.db,
            ReopenAccountingPeriodRequest {
                period_id: self.source,
            },
            self.actor,
        )
        .await
        .unwrap();
    }
    async fn report(&self) -> ListCarryAccountsResponse {
        list_carry_accounts(
            &self.db,
            ListCarryAccountsRequest {
                target_period_id: self.target,
            },
        )
        .await
        .unwrap()
    }
    async fn balances(&self, period: i64) -> HashMap<String, PeriodBalance> {
        if period == self.target {
            close_balance_only_fixture(
                &self.db,
                CloseAccountingPeriodRequest {
                    period_id: period,
                    ..Default::default()
                },
                self.actor,
            )
            .await
            .unwrap();
        }
        list_period_balances(
            &self.db,
            ListPeriodBalancesRequest {
                period_id: period,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .balances
        .into_iter()
        .map(|balance| (balance.account.clone(), balance))
        .collect()
    }
    async fn raw(&self, profile: &str, number: &str) -> Decimal {
        let id = self.account(profile, number).await;
        sqlx::query_scalar("SELECT COALESCE(SUM(CASE line.side WHEN 'debit' THEN line.amount ELSE -line.amount END), 0) FROM journal_lines line JOIN journal_books journal ON journal.id = line.journal_book_id WHERE line.account_ref = $1 AND NOT line.deleted AND journal.closed_at IS NOT NULL")
            .bind(id).fetch_one(&self.db).await.unwrap()
    }
    async fn finish(self) {
        crate::common::close_isolated_db_and_wait(&self.db).await;
    }
}
async fn create_accounts(db: &DatabaseContext, profile: &str, accounts: &[&str]) {
    for account in accounts {
        create_account_fixture(db, AccountFixture {
            profile_name: profile.into(), account: (*account).into(), denomination_currency: "EUR".into(),
        }).await.unwrap();
    }
}

async fn post_closed(db: &DatabaseContext, profile: &str, lines: Vec<JournalLineInput>, actor: Uuid) {
    let journal = post_journal_for_actor(db, PostJournalRequest {
        profile_name: profile.into(), currency: "EUR".into(), journal_name: "SEED".into(),
        accounting_date: "2026-06-01".into(), lines, ..Default::default()
    }, actor).await.unwrap();
    close_journal(db, CloseJournalRequest { profile_name: profile.into(), journal_id: journal.id }, actor).await.unwrap();
}

async fn enable_reports(db: &DatabaseContext, profile: &str) {
    use common::proto::komp_ac::table_definition::{self as td, table_definition_server::TableDefinition};
    let service = server::table_definition::grpc::TableDefinitionService::new(db.clone());
    let scope = Some(td::ModuleScope { target: Some(td::module_scope::Target::ProfileName(profile.into())) });
    let mut selected = service.get_module_configuration(crate::common::superadmin_request(
        td::GetModuleConfigurationRequest { scope: scope.clone() },
    )).await.unwrap().into_inner().selected_modules;
    selected.push("financial_reports_basic".into());
    service.set_module_configuration(crate::common::superadmin_request(td::SetModuleConfigurationRequest {
        scope, enabled_modules: selected, accounting_currency: String::new(),
        data_access_updates: vec![td::ModuleDataAccessUpdate {
            requesting_module: "financial_reports_basic".into(),
            export_id: Some(td::ModuleDataExportId { providing_module: "accounting".into(), name: "period_balances".into(), version: 1 }),
            decision: td::ModuleDataAccessDecision::Allow.into(),
        }],
    })).await.unwrap();
}

fn amount(value: &Option<common::proto::komp_ac::common::Money>) -> Decimal {
    value.as_ref().unwrap().amount.parse().unwrap()
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_basic_opens_roots_and_classifies_opening() {
    let f = Fixture::new(Some("carry_basic"), false, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        f.close().await;
        let report = f.report().await;
        assert_eq!(report.visible_rows.len(), 2);
        assert_eq!(report.closing_journal_ids.len(), 2);
        assert_eq!(report.opening_journal_ids.len(), 2);
        for number in ["123", "311101", "311102"] {
            assert_eq!(f.raw(&f.old, number).await, Decimal::ZERO);
        }
        // The seed supplies the matching credit on the closing account; its two
        // generated debit rows carry 1000 + 500.
        assert_eq!(
            report
                .visible_rows
                .iter()
                .map(|row| amount(&row.amount))
                .sum::<Decimal>(),
            Decimal::from(1500)
        );
        let balances = f.balances(f.target).await;
        for (number, expected) in [("123", 1000), ("311", 500)] {
            assert_eq!(
                amount(&balances[number].opening_balance),
                Decimal::from(expected)
            );
            assert_eq!(amount(&balances[number].period_debit), Decimal::ZERO);
            assert_eq!(amount(&balances[number].period_credit), Decimal::ZERO);
        }
        assert!(
            report
                .issues
                .iter()
                .all(|issue| issue.kind == CarryAccountsIssueKind::OpeningAccountBalance as i32)
        );
    })
    .catch_unwind()
    .await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_exact_opens_direct_subaccounts() {
    let f = Fixture::new(Some("carry_exact"), false, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        f.close().await;
        let balances = f.balances(f.target).await;
        for (number, expected) in [
            ("123", 1000_i64),
            ("311101", 200),
            ("311102", 300),
            ("311", 0),
        ] {
            assert_eq!(
                amount(&balances[number].opening_balance),
                Decimal::from(expected)
            );
        }
    })
    .catch_unwind()
    .await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_liability_balances_control_accounts_without_issues() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        f.close().await;
        assert_eq!(f.raw(&f.old, "702").await, Decimal::ZERO);
        assert_eq!(f.raw(&f.new, "701").await, Decimal::ZERO);
        assert_eq!(f.raw(&f.new, "321").await, Decimal::from(-1500));
        assert!(f.report().await.issues.is_empty());
    })
    .catch_unwind()
    .await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_rule_renumbers_exact_accounts() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        f.post(
            "carry_account_rules",
            vec![
                ("settings_id", integer(f.settings)),
                ("source_root", text("311")),
                ("target_root", text("315")),
            ],
        )
        .await;
        f.close().await;
        assert_eq!(f.raw(&f.new, "315101").await, Decimal::from(200));
        assert_eq!(f.raw(&f.new, "315102").await, Decimal::from(300));
        assert_eq!(f.raw(&f.new, "311101").await, Decimal::ZERO);
    })
    .catch_unwind()
    .await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_missing_target_skips_whole_root() {
    let f = Fixture::new(Some("carry_exact"), true, true).await;
    let result = std::panic::AssertUnwindSafe(async {
        f.close().await;
        let report = f.report().await;
        assert!(report.issues.iter().any(|issue| issue.kind
            == CarryAccountsIssueKind::MissingTarget as i32
            && issue.account == "311102"));
        assert_eq!(report.opening_journal_ids.len(), 2);
        assert_eq!(f.raw(&f.new, "311101").await, Decimal::ZERO);
        assert_eq!(f.raw(&f.new, "123").await, Decimal::from(1000));
    })
    .catch_unwind()
    .await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_reopen_reverses_and_reclose_posts_once() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
    f.close().await;
    f.reopen().await;
    assert_eq!(f.raw(&f.new, "123").await, Decimal::ZERO);
    assert_eq!(f.raw(&f.new, "311101").await, Decimal::ZERO);
    assert_eq!(f.raw(&f.old, "311101").await, Decimal::from(200));
    f.close().await;
    f.close().await;
    assert_eq!(f.report().await.opening_journal_ids.len(), 3);
    assert_eq!(f.raw(&f.new, "311101").await, Decimal::from(200));
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM carry_account_runs WHERE target_period_id = $1 AND reversed_at IS NULL").bind(f.target).fetch_one(&f.db).await.unwrap();
    assert_eq!(runs, 1);
    }).catch_unwind().await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_generated_journals_and_reversals_refuse_manual_edit() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
    f.close().await;
    let report = f.report().await;
    for (profile, journal) in [
        (&f.new, report.opening_journal_ids[0]),
        (&f.old, report.closing_journal_ids[0]),
    ] {
        let error = reopen_journal(
            &f.db,
            ReopenJournalRequest {
                profile_name: profile.clone(),
                journal_id: journal,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert!(error.message().contains("Generated year carry"));
    }
    f.reopen().await;
    let journal: i64 = sqlx::query_scalar("SELECT row.opening_reversal_id FROM carry_account_rows row JOIN carry_account_runs run ON run.id = row.run_id WHERE run.target_period_id = $1 AND row.opening_reversal_id IS NOT NULL LIMIT 1").bind(f.target).fetch_one(&f.db).await.unwrap();
    assert_eq!(
        reopen_journal(
            &f.db,
            ReopenJournalRequest {
                profile_name: f.new.clone(),
                journal_id: journal
            }
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    }).catch_unwind().await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_snapshot_keeps_real_ending_balances() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        f.close().await;
        let balances = f.balances(f.source).await;
        assert_eq!(
            amount(&balances["123"].closing_balance),
            Decimal::from(1000)
        );
        assert_eq!(
            amount(&balances["311101"].closing_balance),
            Decimal::from(200)
        );
        assert_eq!(
            amount(&balances["321"].closing_balance),
            Decimal::from(-1500)
        );
        assert_eq!(amount(&balances["702"].closing_balance), Decimal::ZERO);
        let report = server::modules::financial_reports_basic::get_trial_balance(
            &f.db,
            GetTrialBalanceRequest {
                period_id: f.source,
            },
        )
        .await
        .unwrap();
        let receivable = report
            .rows
            .iter()
            .find(|row| row.account == "311101")
            .unwrap();
        assert_eq!(amount(&receivable.closing_debit), Decimal::from(200));
    })
    .catch_unwind()
    .await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_unselected_does_not_touch_storage() {
    let f = Fixture::new(None, true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        // Table names are unavailable throughout close and reopen when unselected.
        for table in [
            "carry_account_settings",
            "carry_account_rules",
            "carry_account_runs",
            "carry_account_rows",
        ] {
            let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                .bind(table).fetch_one(&f.db).await.unwrap();
            assert!(!exists, "Unselected carry storage must not be provisioned: {table}");
        }
        f.close().await;
        f.reopen().await;
        assert_eq!(
            list_carry_accounts(
                &f.db,
                ListCarryAccountsRequest {
                    target_period_id: f.target
                }
            )
            .await
            .unwrap_err()
            .code(),
            Code::FailedPrecondition
        );
        assert_eq!(f.raw(&f.new, "123").await, Decimal::ZERO);
    })
    .catch_unwind()
    .await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_closed_source_rule_and_settings_changes_repost_only_affected_journals() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        f.close().await;
        let before = f.report().await;
        f.post(
            "carry_account_rules",
            vec![
                ("settings_id", integer(f.settings)),
                ("source_root", text("311")),
                ("target_root", text("315")),
            ],
        )
        .await;
        let after = f.report().await;
        assert_eq!(before.closing_journal_ids, after.closing_journal_ids);
        assert_eq!(f.raw(&f.new, "311101").await, Decimal::ZERO);
        assert_eq!(f.raw(&f.new, "315101").await, Decimal::from(200));
        let closing = f.account(&f.old, "703").await;
        f.update(
            "carry_account_settings",
            f.settings,
            vec![("closing_account", integer(closing))],
        )
        .await
        .unwrap();
        assert_ne!(
            before.closing_journal_ids,
            f.report().await.closing_journal_ids
        );
        assert_eq!(f.raw(&f.new, "315101").await, Decimal::from(200));
        f.reopen().await;
        assert_eq!(f.raw(&f.new, "315101").await, Decimal::ZERO);
    })
    .catch_unwind()
    .await;
    f.finish().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

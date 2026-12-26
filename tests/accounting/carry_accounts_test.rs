use crate::common::{
    AccountFixture, close_balance_only_fixture, create_account_fixture, enable_profile_modules,
    money, provision_accounting, setup_isolated_db, test_profile_name,
};
use common::proto::kompress::accounting::*;
use common::proto::kompress::common::{CellValue, cell_value::Kind};
use common::proto::kompress::tables_data::{PostTableDataRequest, PutTableDataRequest};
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
        Self::configured(module, liability, missing, true).await
    }
    async fn configured(module: Option<&str>, liability: bool, missing: bool, rules: bool) -> Self {
        Self::configured_chain(module, liability, missing, rules, false).await
    }
    async fn configured_chain(module: Option<&str>, liability: bool, missing: bool, rules: bool, chain: bool) -> Self {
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
        let predecessor = if chain {
            let previous = format!("{old}_previous");
            provision_accounting(&db, &previous).await;
            create_accounts(&db, &previous, &["702"]).await;
            let period = configure_accounting_period(&db, ConfigureAccountingPeriodRequest {
                profile_name: previous, period_start: "2025-01-01".into(), period_type: AccountingPeriodType::Year.into(), ..Default::default()
            }).await.unwrap().id;
            close_balance_only_fixture(&db, CloseAccountingPeriodRequest { period_id: period, ..Default::default() }, actor).await.unwrap();
            Some(period)
        } else { None };
        let source = configure_accounting_period(&db, ConfigureAccountingPeriodRequest {
            profile_name: old.clone(), period_start: "2026-01-01".into(), previous_period_id: predecessor,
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
        if module.is_some() && rules {
            for number in ["123", "311", "321", "702"] {
                fixture.post("carry_account_closing_rules", vec![
                    ("settings_id", integer(fixture.settings)), ("account_number", text(number)),
                    ("action", text("include")),
                ]).await;
            }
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
    async fn select(&self, field: &str, value: &str, action: &str) -> i64 {
        self.post("carry_account_closing_rules", vec![
            ("settings_id", integer(self.settings)), (field, text(value)), ("action", text(action)),
        ]).await
    }
    async fn classify(&self, values: &[(&str, &str)]) {
        use common::proto::kompress::table_definition::{AddTableColumnsRequest, ColumnDefinition};
        let table: i64 = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND table_name = 'chart_of_accounts'")
            .bind(&self.old).fetch_one(&self.db).await.unwrap();
        let class: Option<String> = sqlx::query_scalar("SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND LOWER(field_type) = 'account_statement_class'")
            .bind(table).fetch_optional(&self.db).await.unwrap();
        if class.is_none() {
            server::table_definition::add_table_columns(&self.db, AddTableColumnsRequest {
                profile_name: self.old.clone(), table_name: "chart_of_accounts".into(),
                columns: vec![ColumnDefinition { name: "Selection class".into(), field_type: "account_statement_class".into(), ..Default::default() }],
                ..Default::default()
            }).await.unwrap();
        }
        let column: String = sqlx::query_scalar("SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND LOWER(field_type) = 'account_statement_class'")
            .bind(table).fetch_one(&self.db).await.unwrap();
        let account_column: String = sqlx::query_scalar("SELECT physical_name FROM table_definition_columns WHERE id = (SELECT account_column_id FROM profile_account_definitions WHERE table_definition_id = $1)")
            .bind(table).fetch_one(&self.db).await.unwrap();
        for (number, class) in values {
            let id = self.account(&self.old, number).await;
            sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE \"{}\".chart_of_accounts SET \"{}\" = $1 WHERE \"{}\" = $2", self.old, column, account_column)))
                .bind(class).bind(id).execute(&self.db).await.unwrap();
        }
    }
    async fn account(&self, profile: &str, number: &str) -> i64 {
        server::modules::accounting::resolve_external_account_id(&self.db, profile, number)
            .await
            .unwrap()
    }
    async fn post(&self, table: &str, values: Vec<(&str, CellValue)>) -> i64 {
        self.post_profile(&self.new, table, values).await
    }
    async fn post_profile(&self, profile: &str, table: &str, values: Vec<(&str, CellValue)>) -> i64 {
        let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
        server::tables_data::post_table_data_idempotent_for_timezone(
            &self.db,
            PostTableDataRequest {
                profile_name: profile.into(),
                table_name: table.into(),
                data: values
                    .into_iter()
                    .map(|(key, value)| (key.into(), value.into()))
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
                    .map(|(key, value)| (key.into(), value.into()))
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
                ..Default::default()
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
        profile_name: profile.into(), currency: "EUR".into(), journal_name: format!("S{}", &Uuid::new_v4().simple().to_string()[..9]),
        accounting_date: "2026-06-01".into(), lines, ..Default::default()
    }, actor).await.unwrap();
    close_journal(db, CloseJournalRequest { profile_name: profile.into(), journal_id: journal.id }, actor).await.unwrap();
}

async fn enable_reports(db: &DatabaseContext, profile: &str) {
    use common::proto::kompress::table_definition::{self as td, table_definition_server::TableDefinition};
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

fn amount(value: &Option<common::proto::kompress::common::Money>) -> Decimal {
    value.as_ref().unwrap().amount.parse().unwrap()
}

#[tokio::test]
#[serial_test::serial]
async fn carry_openings_keep_both_sides_across_multiple_accounts() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    f.close().await;
    let balances = f.balances(f.target).await;
    f.finish().await;
    for (number, expected) in [("123", 1000), ("311101", 200), ("311102", 300), ("321", -1500)] {
        assert_eq!(amount(&balances[number].opening_balance), Decimal::from(expected));
        assert_eq!(amount(&balances[number].period_debit), Decimal::ZERO);
        assert_eq!(amount(&balances[number].period_credit), Decimal::ZERO);
    }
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

impl Fixture {
    async fn off_balance(&self, lines: &[(&str, i64)]) {
        create_accounts(&self.db, &self.old, &["751", "799"]).await;
        create_accounts(&self.db, &self.new, &["751", "799"]).await;
        let lines = lines.iter().map(|(number, amount)| JournalLineInput {
            account: (*number).into(),
            side: if *amount > 0 { JournalSide::Debit.into() } else { JournalSide::Credit.into() },
            amount: money(&amount.abs().to_string(), "EUR"),
            ..Default::default()
        }).collect();
        post_closed(&self.db, &self.old, lines, self.actor).await;
    }
}

#[tokio::test]
#[serial_test::serial]
async fn carry_accounts_carry_direct_skips_control_accounts() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        f.off_balance(&[("751", 100), ("799", -100)]).await;
        for number in ["751", "799"] {
            f.select("account_number", number, "carry_direct").await;
        }
        let report = f.report().await;
        let group = report.visible_rows.iter().find(|row| row.direct).unwrap();
        assert_eq!(amount(&group.amount), Decimal::ZERO);
        assert_eq!(report.internal_rows.iter().filter(|row| row.direct).count(), 2);
        f.close().await;
        assert_eq!(f.raw(&f.old, "751").await, Decimal::ZERO);
        assert_eq!(f.raw(&f.new, "751").await, Decimal::from(100));
        assert_eq!(f.raw(&f.new, "799").await, Decimal::from(-100));
        assert_eq!(f.raw(&f.old, "702").await, Decimal::ZERO);
        assert_eq!(f.raw(&f.new, "701").await, Decimal::ZERO);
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
async fn carry_accounts_unbalanced_carry_direct_carries_nothing() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        f.off_balance(&[("751", 100), ("799", -100)]).await;
        f.select("account_number", "751", "carry_direct").await;
        let report = f.report().await;
        let issue = report.issues.iter().find(|issue| issue.kind == CarryAccountsIssueKind::DirectUnbalanced as i32).unwrap();
        assert_eq!(amount(&issue.amount), Decimal::from(100));
        f.close().await;
        assert_eq!(f.raw(&f.old, "751").await, Decimal::from(100));
        assert_eq!(f.raw(&f.new, "751").await, Decimal::ZERO);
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
async fn carry_accounts_sub_account_rule_beats_root_rule() {
    let f = Fixture::new(Some("carry_exact"), true, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        for (source, target) in [("311", "315"), ("311102", "311101")] {
            f.post(
                "carry_account_rules",
                vec![
                    ("settings_id", integer(f.settings)),
                    ("source_root", text(source)),
                    ("target_root", text(target)),
                ],
            )
            .await;
        }
        let report = f.report().await;
        let target = |account| report.internal_rows.iter().find(|row| row.account == account).unwrap().target_account.clone();
        assert_eq!((target("311101"), target("311102")), ("315101".into(), "311101".into()));
        f.close().await;
        assert_eq!(f.raw(&f.new, "315101").await, Decimal::from(200));
        assert_eq!(f.raw(&f.new, "311101").await, Decimal::from(300));
        assert_eq!(f.raw(&f.new, "315102").await, Decimal::ZERO);
        assert_eq!(f.raw(&f.new, "701").await, Decimal::ZERO);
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
async fn carry_accounts_report_previews_rows_before_close() {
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
        let report = f.report().await;
        let row = report.internal_rows.iter().find(|row| row.account == "311101").unwrap();
        assert_eq!(row.target_account, "315101");
        assert_eq!(amount(&row.amount), Decimal::from(200));
        assert_eq!(amount(&row.opening_amount), Decimal::from(200));
        assert_eq!((row.closing_journal_id, row.opening_journal_id), (0, 0));
        let total = report.visible_rows.iter().find(|row| row.root == "311").unwrap();
        assert_eq!(total.target_account, "315");
        assert_eq!(amount(&total.amount), Decimal::from(500));
        assert!(report.closing_journal_ids.is_empty() && report.opening_journal_ids.is_empty());
        assert_eq!(f.raw(&f.old, "311101").await, Decimal::from(200));
        assert_eq!(f.raw(&f.new, "315101").await, Decimal::ZERO);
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
async fn carry_accounts_basic_report_shows_root_as_target() {
    let f = Fixture::new(Some("carry_basic"), false, false).await;
    let result = std::panic::AssertUnwindSafe(async {
        let before = f.report().await;
        f.close().await;
        let after = f.report().await;
        for report in [before, after] {
            for account in ["311101", "311102"] {
                let row = report.internal_rows.iter().find(|row| row.account == account).unwrap();
                assert_eq!(row.target_account, "311");
            }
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

macro_rules! selection_test {
    ($name:ident, $f:ident, $body:block) => { selection_test!($name, $f, $body, false); };
    ($name:ident, $f:ident, $body:block, $chain:expr) => {
        #[tokio::test]
        #[serial_test::serial]
        async fn $name() {
            let $f = Fixture::configured_chain(Some("carry_exact"), true, false, false, $chain).await;
            let result = std::panic::AssertUnwindSafe(async $body).catch_unwind().await;
            $f.finish().await;
            if let Err(panic) = result { std::panic::resume_unwind(panic); }
        }
    };
}

selection_test!(carry_accounts_no_selection_rules_close_nothing, f, {
    let live = f.report().await;
    assert_eq!(live.accounts.len(), 4);
    assert!(live.accounts.iter().all(|a| a.status == CarryAccountsSelectionStatus::NotCovered as i32));
    assert_eq!(live.not_covered_count, 4);
    assert!(live.issues.iter().any(|i| i.kind == CarryAccountsIssueKind::NoRules as i32));
    f.close().await;
    let closed = f.report().await;
    assert!(closed.closing_journal_ids.is_empty());
    assert!(closed.opening_journal_ids.is_empty());
    assert_eq!(closed.accounts, live.accounts);
    assert_eq!(f.raw(&f.old, "311101").await, Decimal::from(200));
});

selection_test!(carry_accounts_types_and_explicit_result_selection, f, {
    f.classify(&[("123", "A"), ("311", "A"), ("321", "P"), ("703", "P")]).await;
    f.select("account_type", "A", "include").await;
    f.select("account_type", "P", "include").await;
    f.select("account_number", "703", "include").await;
    let live = f.report().await;
    assert!(live.accounts.iter().all(|a| a.status == CarryAccountsSelectionStatus::Closed as i32));
    assert_eq!(amount(&live.closing_account_balance), Decimal::ZERO);
    f.close().await;
    assert_eq!(f.raw(&f.old, "702").await, Decimal::ZERO);
});

selection_test!(carry_accounts_number_exception_beats_type, f, {
    create_accounts(&f.db, &f.old, &["395"]).await;
    create_accounts(&f.db, &f.new, &["395"]).await;
    post_closed(&f.db, &f.old, vec![
        JournalLineInput { account: "395".into(), side: JournalSide::Debit.into(), amount: money("50", "EUR"), ..Default::default() },
        JournalLineInput { account: "321".into(), side: JournalSide::Credit.into(), amount: money("50", "EUR"), ..Default::default() },
    ], f.actor).await;
    f.classify(&[("123", "A"), ("311", "A"), ("395", "A"), ("321", "P")]).await;
    f.select("account_type", "A", "include").await;
    let exception = f.select("account_number", "395", "leave_out").await;
    let report = f.report().await;
    let row = report.accounts.iter().find(|a| a.account == "395").unwrap();
    assert_eq!(row.status, CarryAccountsSelectionStatus::LeftOut as i32);
    assert_eq!(row.deciding_rule_id, exception);
    assert!(report.accounts.iter().filter(|a| a.account.starts_with("311")).all(|a| a.status == CarryAccountsSelectionStatus::Closed as i32));
    f.close().await;
    assert_eq!(f.raw(&f.old, "395").await, Decimal::from(50));
});

selection_test!(carry_accounts_forgotten_accounts_have_summary_and_control_balance, f, {
    f.select("account_number", "123", "include").await;
    f.select("account_number", "311", "include").await;
    let report = f.report().await;
    assert_eq!(report.not_covered_count, 1);
    assert_eq!(amount(&report.not_covered_total), Decimal::from(-1500));
    assert_eq!(amount(&report.closing_account_balance), Decimal::from(1500));
    assert!(report.issues.iter().any(|i| i.kind == CarryAccountsIssueKind::ClosingAccountBalance as i32));
});

selection_test!(carry_accounts_partial_roots_require_explicit_flag, f, {
    let rule = f.select("account_number", "311", "include").await;
    let rejected = f.update("carry_account_closing_rules", rule, vec![("account_number", text("311102"))]).await.unwrap_err();
    assert_eq!(rejected.code(), Code::FailedPrecondition);
    assert_eq!(rejected.message(), "Leaving out a sub-account is not enabled");
    f.update("carry_account_settings", f.settings, vec![("allow_partial_roots", CellValue { kind: Some(Kind::Boolean(true)) })]).await.unwrap();
    f.select("account_number", "311102", "leave_out").await;
    let report = f.report().await;
    assert_eq!(report.partial_roots.len(), 1);
    assert_eq!(amount(&report.partial_roots[0].closed), Decimal::from(200));
    assert_eq!(amount(&report.partial_roots[0].kept), Decimal::from(300));
    let rejected = f.update("carry_account_settings", f.settings, vec![("allow_partial_roots", CellValue { kind: Some(Kind::Boolean(false)) })]).await.unwrap_err();
    assert_eq!(rejected.code(), Code::FailedPrecondition);
    assert_eq!(rejected.message(), "Remove the sub-account rules first");
    f.close().await;
    assert_eq!(f.raw(&f.old, "311101").await, Decimal::ZERO);
    assert_eq!(f.raw(&f.old, "311102").await, Decimal::from(300));
    let closed = f.report().await;
    assert_eq!(amount(&closed.visible_rows.iter().find(|r| r.root == "311").unwrap().amount), Decimal::from(200));
});

selection_test!(carry_accounts_conflicts_leave_accounts_out, f, {
    f.select("account_number", "311", "include").await;
    let exclude = f.select("account_number", "311", "leave_out").await;
    let report = f.report().await;
    for row in report.accounts.iter().filter(|a| a.account.starts_with("311")) {
        assert_eq!(row.status, CarryAccountsSelectionStatus::Conflict as i32);
        assert_eq!(row.deciding_rule_id, exclude);
    }
    assert!(report.issues.iter().any(|i| i.kind == CarryAccountsIssueKind::Conflict as i32));
    f.close().await;
    assert_eq!(f.raw(&f.old, "311101").await, Decimal::from(200));
});

selection_test!(carry_accounts_selection_change_reposts_closing_and_opening, f, {
    let rule = f.select("account_number", "311", "include").await;
    f.close().await;
    let before = f.report().await;
    f.update("carry_account_closing_rules", rule, vec![("action", text("leave_out"))]).await.unwrap();
    let after = f.report().await;
    assert!(!before.closing_journal_ids.is_empty());
    assert!(after.closing_journal_ids.is_empty());
    assert!(after.opening_journal_ids.is_empty());
    assert_eq!(f.raw(&f.old, "311101").await, Decimal::from(200));
    assert_eq!(f.raw(&f.new, "311101").await, Decimal::ZERO);
    f.update("carry_account_closing_rules", rule, vec![("action", text("include"))]).await.unwrap();
    assert_ne!(f.report().await.closing_journal_ids, before.closing_journal_ids);
    assert_eq!(f.raw(&f.old, "311101").await, Decimal::ZERO);
});

selection_test!(carry_accounts_selection_preview_is_frozen, f, {
    f.select("account_number", "311", "include").await;
    let live = f.report().await;
    f.close().await;
    let closed = f.report().await;
    assert_eq!(closed.accounts, live.accounts);
    assert_eq!(closed.not_covered_count, live.not_covered_count);
    assert_eq!(closed.not_covered_total, live.not_covered_total);
    assert_eq!(closed.closing_account_balance, live.closing_account_balance);
    assert_eq!(closed.partial_roots, live.partial_roots);
});

selection_test!(carry_accounts_copy_previous_closing_rules, f, {
    let previous = format!("{}_previous", f.old);
    enable_profile_modules(&f.db, &f.old, &["carry_exact"]).await;
    create_accounts(&f.db, &f.old, &["701"]).await;
    let closing = f.account(&previous, "702").await;
    let opening = f.account(&f.old, "701").await;
    let settings = f.post_profile(&f.old, "carry_account_settings", vec![
        ("target_period_id", integer(f.source)), ("closing_account", integer(closing)), ("opening_account", integer(opening)),
        ("root_level", integer(3)), ("allow_partial_roots", CellValue { kind: Some(Kind::Boolean(true)) }),
    ]).await;
    for (field, value, action) in [("account_type", "A", "include"), ("account_number", "311102", "leave_out")] {
        f.post_profile(&f.old, "carry_account_closing_rules", vec![
            ("settings_id", integer(settings)), (field, text(value)), ("action", text(action)),
        ]).await;
    }
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let request = CopyCarryAccountsClosingRulesRequest { target_period_id: f.target };
    let copied = server::modules::carry_accounts::copy_closing_rules(&f.db, request, f.actor, &indexer).await.unwrap();
    assert_eq!(copied.copied_rules, 2);
    let settings = f.report().await.settings.unwrap();
    assert!(settings.allow_partial_roots);
    assert_eq!(settings.closing_rules.len(), 2);
    let rejected = server::modules::carry_accounts::copy_closing_rules(&f.db, CopyCarryAccountsClosingRulesRequest { target_period_id: f.target }, f.actor, &indexer).await.unwrap_err();
    assert_eq!(rejected.code(), Code::FailedPrecondition);
}, true);

selection_test!(carry_accounts_profit_loss_preview_uses_transfer_selection, f, {
    create_accounts(&f.db, &f.old, &["501"]).await;
    create_accounts(&f.db, &f.new, &["703"]).await;
    f.classify(&[("123", "A"), ("311", "A"), ("321", "P"), ("501", "N"), ("703", "P")]).await;
    let result = f.account(&f.old, "703").await;
    f.post_profile(&f.old, "pl_rules", vec![("result_account", crate::common::link_cell(result))]).await;
    post_closed(&f.db, &f.old, vec![
        JournalLineInput { account: "501".into(), side: JournalSide::Debit.into(), amount: money("50", "EUR"), ..Default::default() },
        JournalLineInput { account: "321".into(), side: JournalSide::Credit.into(), amount: money("50", "EUR"), ..Default::default() },
    ], f.actor).await;
    f.select("account_type", "A", "include").await;
    f.select("account_type", "P", "include").await;
    f.select("account_number", "703", "include").await;
    let live = f.report().await;
    let pl = live.accounts.iter().find(|a| a.account == "501").unwrap();
    assert_eq!(pl.status, CarryAccountsSelectionStatus::ProfitLoss as i32);
    assert_eq!(amount(&pl.balance), Decimal::from(50));
    assert_eq!(amount(&live.closing_account_balance), Decimal::ZERO);
    f.close().await;
    assert_eq!(f.report().await.accounts, live.accounts);
    assert_eq!(f.raw(&f.old, "702").await, Decimal::ZERO);
    assert_eq!(f.raw(&f.new, "703").await, Decimal::from(50));
});

use crate::common::close_balance_only_fixture as close_accounting_period;
use server::db::DatabaseContext;
use crate::common::{create_account_fixture, provision_accounting, setup_isolated_db, test_profile_name};
use common::proto::komp_ac::accounting::{
    AccountingPeriodType, CloseAccountingPeriodRequest, CloseJournalRequest, CorrectJournalRequest,
    ConfigureAccountingPeriodRequest, GenerateAccountingTransferRequest,
    JournalLineCorrection, JournalLineInput, JournalSide, ListOpeningBalanceAccountsRequest,
    ListPeriodBalancesRequest, MapOpeningBalanceAccountRequest, OpeningBalanceStatus,
    PostJournalRequest, ReopenAccountingPeriodRequest, UnmapOpeningBalanceAccountRequest,
};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use server::modules::accounting::{
    close_journal, configure_accounting_period,
    correct_journal, generate_accounting_transfer, list_opening_balance_accounts,
    list_period_balances, map_opening_balance_account, post_journal_for_actor,
    reopen_accounting_period, unmap_opening_balance_account,
};
use server::table_definition::post_table_definition;
use sqlx::Executor;
use tonic::Code;
use uuid::Uuid;

async fn provision_profile(pool: &DatabaseContext, profile_name: &str, create: bool) {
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
        r#"INSERT INTO schemas (name, accounting_currency)
           VALUES ($1, 'EUR')
           ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
           RETURNING id"#,
    )
    .bind(profile_name)
    .fetch_one(&mut *tx)
    .await
    .expect("profile metadata must exist");
    sqlx::query(
        r#"INSERT INTO profile_enabled_rate_sources (schema_id, source_id)
           VALUES ($1, 'ecb') ON CONFLICT DO NOTHING"#,
    )
    .bind(schema_id)
    .execute(&mut *tx)
    .await
    .expect("profile rate source must exist");
    sqlx::query(
        r#"INSERT INTO profile_foreign_currency_sources
           (schema_id, foreign_currency, source_id)
           VALUES ($1, 'CZK', 'ecb'), ($1, 'USD', 'ecb') ON CONFLICT DO NOTHING"#,
    )
    .bind(schema_id)
    .execute(&mut *tx)
    .await
    .expect("profile currency sources must exist");
    sqlx::query(
        r#"INSERT INTO profile_foreign_currency_source_defaults
           (schema_id, foreign_currency, source_id)
           SELECT schema_id, foreign_currency, source_id
           FROM profile_foreign_currency_sources binding
           WHERE schema_id = $1 AND NOT EXISTS (
             SELECT 1 FROM profile_foreign_currency_source_defaults defaults
             WHERE defaults.schema_id = binding.schema_id
               AND defaults.foreign_currency = binding.foreign_currency)"#,
    )
    .bind(schema_id)
    .execute(&mut *tx)
    .await
    .expect("profile default sources must exist");
    sqlx::query(
        r#"INSERT INTO exchange_rate_coverage (
               source_id, accounting_currency, foreign_currency, status,
               verified_from_date, verified_through_date, completed_at)
           VALUES ('ecb', 'EUR', 'CZK', 'complete', DATE '1999-01-04', DATE '9999-12-31', CURRENT_TIMESTAMP),
                  ('ecb', 'EUR', 'USD', 'complete', DATE '1999-01-04', DATE '9999-12-31', CURRENT_TIMESTAMP)
           ON CONFLICT DO NOTHING"#,
    )
    .execute(&mut *tx)
    .await
    .expect("profile rate coverage must exist");
    tx.commit().await.expect("profile provisioning must commit");
    provision_accounting(pool, profile_name).await;
}

async fn set_manual_revaluation(pool: &DatabaseContext, profile_name: &str, accounts: &[&str]) {
    use common::proto::komp_ac::tables_data::PostTableDataRequest;
    use prost_types::{Value, value::Kind};

    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    for account in accounts {
        let account_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            r#"SELECT id
               FROM (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}'))
               WHERE full_path = $1"#,
            profile_name.replace('"', "\"\""),
        )))
        .bind(account)
        .fetch_one(pool)
        .await
        .expect("account requiring a revaluation decision must exist");
        server::tables_data::post_table_data(
            pool,
            PostTableDataRequest {
                profile_name: profile_name.to_string(),
                table_name: "currency_revaluation_rules".to_string(),
                data: [("account", account_id.to_string()), ("mode", "manual".to_string())]
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), Value { kind: Some(Kind::StringValue(value)) }))
                    .collect(),
            },
            &indexer,
        )
        .await
        .expect("balance carry-forward fixture must select manual revaluation");
    }
}

fn lines(debit: &str, credit: &str, amount: &str) -> Vec<JournalLineInput> {
    vec![
        JournalLineInput {
            side: JournalSide::Debit.into(),
            account: [debit.to_string()].join("/"),
            amount: amount.to_string(),
            description: debit.to_string(),
            conversion_options: None,
        },
        JournalLineInput {
            side: JournalSide::Credit.into(),
            account: [credit.to_string()].join("/"),
            amount: amount.to_string(),
            description: credit.to_string(),
            conversion_options: None,
        },
    ]
}

async fn create_accounts(
    pool: &DatabaseContext,
    profile_name: &str,
    currency: &str,
    accounts: &[&str],
) {
    for account in accounts {
        create_account_fixture(
            pool,
            crate::common::AccountFixture {
                profile_name: profile_name.to_string(),
                account: (*account).to_string(),
                denomination_currency: currency.to_string(),
            },
        )
        .await
        .expect("journal account must be defined through the dynamic ACCOUNT table");
    }
}

async fn post_closed(
    pool: &DatabaseContext,
    profile_name: &str,
    journal_name: &str,
    accounting_date: &str,
    lines: Vec<JournalLineInput>,
    accountant_id: Uuid,
) {
    post_closed_in_currency(
        pool,
        profile_name,
        journal_name,
        accounting_date,
        "EUR",
        lines,
        accountant_id,
    )
    .await;
}

async fn post_closed_in_currency(
    pool: &DatabaseContext,
    profile_name: &str,
    journal_name: &str,
    accounting_date: &str,
    currency: &str,
    lines: Vec<JournalLineInput>,
    accountant_id: Uuid,
) {
    let journal = post_journal_for_actor(
        pool,
        PostJournalRequest {
            profile_name: profile_name.to_string(),
            journal_id: None,
            currency: currency.to_string(),
            description: journal_name.to_string(),
            lines,
            journal_name: journal_name.to_string(),
            accounting_date: accounting_date.to_string(),
        },
        accountant_id,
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

async fn post_closed_journal(
    pool: &DatabaseContext,
    profile_name: &str,
    journal_name: &str,
    accounting_date: &str,
    lines: Vec<JournalLineInput>,
    accountant_id: Uuid,
) -> common::proto::komp_ac::accounting::Journal {
    let journal = post_journal_for_actor(
        pool,
        PostJournalRequest {
            profile_name: profile_name.to_string(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: journal_name.to_string(),
            lines,
            journal_name: journal_name.to_string(),
            accounting_date: accounting_date.to_string(),
        },
        accountant_id,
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
    .expect("journal must close")
}

async fn import_ecb_rate(pool: &DatabaseContext, rate_date: Date, currency: &str, units_per_eur: Decimal) {
    let payload_hash = "b".repeat(64);
    let batch_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO exchange_rate_import_batches (source_id, requested_from, requested_through, endpoint)
           VALUES ('ecb', $1, $1, 'opening-balance-test')
           RETURNING id"#,
    )
    .bind(rate_date.to_sqlx())
    .fetch_one(pool)
    .await
    .expect("ECB import batch must be created");
    sqlx::query(
        r#"INSERT INTO official_direct_rate_observations (
               source_id, rate_date, accounting_currency, accounting_units,
               foreign_currency, foreign_units, source_record_key,
               source_payload_hash, observation_hash, import_batch_id
           ) VALUES ('ecb', $1, 'EUR', 1, $2, $3, $1::TEXT || ':' || $2, $4, $5, $6)"#,
    )
    .bind(rate_date.to_sqlx())
    .bind(currency)
    .bind(units_per_eur)
    .bind(&payload_hash)
    .bind(format!("{:064x}", batch_id))
    .bind(batch_id)
    .execute(pool)
    .await
    .expect("ECB observation must be created");
    sqlx::query(
        r#"UPDATE exchange_rate_import_batches
           SET status = 'succeeded', completed_at = CURRENT_TIMESTAMP,
               verified_through_date = requested_through,
               source_payload_hash = $2, observation_count = 1,
               inserted_observation_count = 1
           WHERE id = $1"#,
    )
    .bind(batch_id)
    .bind(payload_hash)
    .execute(pool)
    .await
    .expect("ECB import batch must be completed");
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
    create_accounts(&pool, &source_profile, "EUR", &["311", "602"]).await;
    post_closed(
        &pool,
        &source_profile,
        "OPEN10000",
        "2026-01-15",
        lines("311", "602", "10000"),
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: source_profile.clone(),
            account: ["321".to_string()].join("/"),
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
    create_accounts(&pool, &target_profile, "EUR", &["221", "311"]).await;
    post_closed(
        &pool,
        &target_profile,
        "PAY2000",
        "2027-01-20",
        lines("221", "311", "2000"),
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["315".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("second target account must exist");
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["315".to_string(), "CZK".to_string()].join("/"),
            denomination_currency: "CZK".to_string(),
        },
    )
    .await
    .expect("foreign-currency target account must exist");

    let mapping_request = MapOpeningBalanceAccountRequest {
        target_period_id: target_period.id,
        source_account: ["311".to_string()].join("/"),
        target_account: ["311".to_string()].join("/"),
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
    assert_eq!(duplicate.target_account, "311");
    let denomination_mismatch = map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: target_period.id,
            source_account: ["321".to_string()].join("/"),
            target_account: ["315".to_string(), "CZK".to_string()].join("/"),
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
            source_account: ["321".to_string()].join("/"),
            target_account: ["311".to_string()].join("/"),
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
            source_account: ["311".to_string()].join("/"),
            target_account: ["315".to_string()].join("/"),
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
            revaluation_preview: String::new(),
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

    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["602".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("balancing target account must exist");
    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: target_period.id,
            source_account: ["602".to_string()].join("/"),
            target_account: ["602".to_string()].join("/"),
        },
        admin_id,
    )
    .await
    .expect("the balancing source account must map");

    set_manual_revaluation(&pool, &target_profile, &["315/CZK"]).await;
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: target_period.id,
        },
        accountant_id,
    )
    .await
    .expect("target year must close from mapped openings");
    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: target_period.id,
        },
    )
    .await
    .expect("target snapshot must list");
    let receivable = balances
        .balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("mapped receivable must be present");
    assert_eq!(receivable.opening_balance, "10500");
    assert_eq!(receivable.period_credit, "2000");
    assert_eq!(receivable.closing_balance, "8500");
}

#[tokio::test]
#[serial_test::serial]
async fn internal_closing_periods_carry_balances_by_account_path() {
    use common::proto::komp_ac::accounting::{ConfigureClosingPeriodRequest, GetTrialBalanceRequest};
    use common::proto::komp_ac::table_definition::{self as td, table_definition_server::TableDefinition};
    use server::modules::accounting::configure_closing_period;
    use server::modules::financial_reports_basic::get_trial_balance;

    let pool = setup_isolated_db().await;
    let profile = test_profile_name(&pool).await;
    provision_profile(&pool, &profile, false).await;
    let service = server::table_definition::grpc::TableDefinitionService::new(pool.clone());
    let scope = Some(td::ModuleScope { target: Some(td::module_scope::Target::ProfileName(profile.clone())) });
    let current = service.get_module_configuration(crate::common::superadmin_request(td::GetModuleConfigurationRequest {
        scope: scope.clone(),
    })).await.unwrap().into_inner();
    let mut selected = current.selected_modules;
    selected.push("financial_reports_basic".into());
    service.set_module_configuration(crate::common::superadmin_request(td::SetModuleConfigurationRequest {
        scope, enabled_modules: selected, accounting_currency: String::new(),
        data_access_updates: vec![td::ModuleDataAccessUpdate {
            requesting_module: "financial_reports_basic".into(), export_id: Some(td::ModuleDataExportId {
                providing_module: "accounting".into(), name: "period_balances".into(), version: 1,
            }),
            decision: td::ModuleDataAccessDecision::Allow.into(),
        }],
    })).await.unwrap();
    let actor = sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool).await.unwrap();
    let annual = configure_accounting_period(&pool, ConfigureAccountingPeriodRequest {
        profile_name: profile.clone(), period_start: "2027-01-01".into(),
        period_type: AccountingPeriodType::Year.into(), period_end: String::new(), previous_period_id: None,
    }).await.unwrap();
    let january = configure_closing_period(&pool, ConfigureClosingPeriodRequest {
        financial_year_id: annual.id, period_start: "2027-01-01".into(),
        period_type: AccountingPeriodType::Month.into(), period_end: String::new(),
    }).await.unwrap();
    let february = configure_closing_period(&pool, ConfigureClosingPeriodRequest {
        financial_year_id: annual.id, period_start: "2027-02-01".into(),
        period_type: AccountingPeriodType::Month.into(), period_end: String::new(),
    }).await.unwrap();
    create_accounts(&pool, &profile, "EUR", &["311", "602"]).await;
    post_closed(&pool, &profile, "AUTOCARRY", "2027-01-15", lines("311", "602", "10000"), actor).await;
    let openings = list_opening_balance_accounts(&pool, ListOpeningBalanceAccountsRequest {
        target_period_id: february.id,
    }).await.unwrap();
    assert!(openings.mappings.is_empty());
    assert!(openings.unmapped_source_balances.is_empty());
    assert!(openings.unmapped_source_denomination_balances.is_empty());
    let error = map_opening_balance_account(&pool, MapOpeningBalanceAccountRequest {
        target_period_id: february.id, source_account: "311".into(), target_account: "311".into(),
    }, actor).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    for source_closed in [false, true] {
        if source_closed {
            close_accounting_period(&pool, CloseAccountingPeriodRequest {
                period_id: january.id, revaluation_preview: String::new(),
            }, actor).await.unwrap();
        }
        let snapshots = list_period_balances(&pool, ListPeriodBalancesRequest {
            period_id: february.id, preview_revaluation: false,
        }).await.unwrap();
        assert!(snapshots.balances.is_empty(), "open February must have no frozen balances");
        let report = get_trial_balance(&pool, GetTrialBalanceRequest {
            period_id: february.id,
        }).await.unwrap();
        for (account, debit, credit) in [("311", "10000", "0"), ("602", "0", "10000")] {
            let balance = report.rows.iter().find(|balance| balance.account == account)
                .expect("live February report must include the carried account");
            assert_eq!(balance.opening_debit, debit);
            assert_eq!(balance.opening_credit, credit);
            assert_eq!(balance.period_debit, "0");
            assert_eq!(balance.period_credit, "0");
            assert_eq!(balance.closing_debit, debit);
            assert_eq!(balance.closing_credit, credit);
        }
    }
    close_accounting_period(&pool, CloseAccountingPeriodRequest {
        period_id: february.id, revaluation_preview: String::new(),
    }, actor).await.unwrap();
    let balances = list_period_balances(&pool, ListPeriodBalancesRequest {
        period_id: february.id, preview_revaluation: false,
    }).await.unwrap();
    for (account, expected) in [("311", "10000"), ("602", "-10000")] {
        let balance = balances.balances.iter().find(|balance| balance.account == account)
            .expect("closed February snapshot must include the carried account");
        assert_eq!(balance.opening_balance, expected);
        assert_eq!(balance.period_debit, "0");
        assert_eq!(balance.period_credit, "0");
        assert_eq!(balance.closing_balance, expected);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn mapped_opening_balance_transfers_between_months_in_different_profiles() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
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
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    create_accounts(&pool, &profile_name, "EUR", &["311", "602"]).await;
    create_accounts(&pool, &target_profile, "EUR", &["602"]).await;
    post_closed(
        &pool,
        &profile_name,
        "JANOPEN",
        "2027-01-15",
        lines("311", "602", "10000"),
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["315".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("target account must exist");

    let mapping = map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account: ["311".to_string()].join("/"),
            target_account: ["315".to_string()].join("/"),
        },
        admin_id,
    )
    .await
    .expect("successor profile may map opening balances");
    assert_eq!(mapping.opening_balance, "10000");
    assert_eq!(mapping.status, i32::from(OpeningBalanceStatus::Provisional));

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
    create_accounts(&pool, &target_profile, "EUR", &["221"]).await;
    post_closed(
        &pool,
        &target_profile,
        "FEBPAY",
        "2027-02-15",
        lines("221", "315", "2000"),
        accountant_id,
    )
    .await;
    let incomplete = close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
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
            source_account: ["602".to_string()].join("/"),
            target_account: ["602".to_string()].join("/"),
        },
        admin_id,
    )
    .await
    .expect("the balancing January account must map");
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February must close once every January balance is mapped");

    let balances = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: february.id,
        },
    )
    .await
    .expect("February balances must load");
    let receivable = balances
        .balances
        .iter()
        .find(|balance| balance.account == ["315"].join("/"))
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
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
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
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    create_accounts(&pool, &profile_name, "EUR", &["311/10", "602"]).await;
    create_accounts(&pool, &target_profile, "EUR", &["602"]).await;
    post_closed(
        &pool,
        &profile_name,
        "JANOPEN",
        "2027-01-15",
        vec![
            JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string(), "10".to_string()].join("/"),
                amount: "10000".to_string(),
                description: "receivable".to_string(),
                conversion_options: None,
            },
            JournalLineInput {
                side: JournalSide::Credit.into(),
                account: ["602".to_string()].join("/"),
                amount: "10000".to_string(),
                description: "revenue".to_string(),
                conversion_options: None,
            },
        ],
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["315".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("target account must exist");

    let unmapped = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("February must list before any balance is mapped");
    assert_eq!(
        unmapped.unmapped_source_balances.iter()
            .map(|account| account.source_account.as_str()).collect::<Vec<_>>(),
        ["311/10", "602"],
        "different profiles require explicit mappings for every source balance"
    );

    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account: ["311".to_string()].join("/"),
            target_account: ["315".to_string()].join("/"),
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
            .map(|account| account.source_account.clone())
            .collect::<Vec<_>>(),
        vec!["602".to_string()],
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
            revaluation_preview: String::new(),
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
    assert_eq!(
        frozen.unmapped_source_balances[0].unmapped_balance,
        "-10000"
    );
    assert_eq!(
        frozen.unmapped_source_balances[0].status,
        i32::from(OpeningBalanceStatus::Final),
    );

    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account: ["602".to_string()].join("/"),
            target_account: ["602".to_string()].join("/"),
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
async fn foreign_denomination_balance_is_frozen_and_carried_without_conversion() {
    let pool = setup_isolated_db().await;
    let source_profile = test_profile_name(&pool).await;
    let target_profile = format!("{source_profile}_foreign_next");
    provision_profile(&pool, &source_profile, false).await;
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('foreign-carry-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let admin_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('foreign-carry-admin', 'admin', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("admin must be created");
    import_ecb_rate(
        &pool,
        Date::new(2027, 1, 14).expect("valid rate date"),
        "CZK",
        Decimal::new(26, 0),
    )
    .await;

    let source_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: source_profile.clone(),
            period_start: "2027-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("source year must configure");
    create_accounts(&pool, &source_profile, "CZK", &["311", "602"]).await;
    post_closed_in_currency(
        &pool,
        &source_profile,
        "CZKOPEN",
        "2027-01-15",
        "CZK",
        lines("311", "602", "26000"),
        accountant_id,
    )
    .await;
    set_manual_revaluation(&pool, &source_profile, &["311", "602"]).await;
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: source_period.id,
        },
        accountant_id,
    )
    .await
    .expect("source year must close");

    let source_snapshot = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: source_period.id,
        },
    )
    .await
    .expect("source snapshot must list");
    let source_receivable = source_snapshot
        .denomination_balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("source CZK quantity must be frozen");
    assert_eq!(source_receivable.denomination_currency, "CZK");
    assert_eq!(source_receivable.closing_quantity, "26000");

    for account in ["311", "602"] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: target_profile.clone(),
                account: [account.to_string()].join("/"),
                denomination_currency: "CZK".to_string(),
            },
        )
        .await
        .expect("target CZK account must exist");
    }
    let target_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2028-01-01".to_string(),
            previous_period_id: Some(source_period.id),
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("target year must configure");
    for account in ["311", "602"] {
        map_opening_balance_account(
            &pool,
            MapOpeningBalanceAccountRequest {
                target_period_id: target_period.id,
                source_account: [account.to_string()].join("/"),
                target_account: [account.to_string()].join("/"),
            },
            admin_id,
        )
        .await
        .expect("matching CZK accounts must map");
    }
    set_manual_revaluation(&pool, &target_profile, &["311", "602"]).await;
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: target_period.id,
        },
        accountant_id,
    )
    .await
    .expect("target year must close with both balance dimensions covered");

    let target_snapshot = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: target_period.id,
        },
    )
    .await
    .expect("target snapshot must list");
    let target_receivable = target_snapshot
        .denomination_balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("target CZK quantity must be carried");
    assert_eq!(target_receivable.opening_quantity, "26000");
    assert_eq!(target_receivable.closing_quantity, "26000");
    let target_book_receivable = target_snapshot
        .balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("target EUR carrying amount must be carried");
    assert_eq!(target_book_receivable.opening_balance, "1000");
    assert_eq!(target_book_receivable.closing_balance, "1000");
}

#[tokio::test]
#[serial_test::serial]
async fn accounting_transfer_table_materializes_and_carries_both_balance_dimensions() {
    let pool = setup_isolated_db().await;
    let source_profile = test_profile_name(&pool).await;
    let target_profile = format!("{source_profile}_transfer_next");
    provision_profile(&pool, &source_profile, false).await;
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('table-transfer-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    import_ecb_rate(
        &pool,
        Date::new(2029, 1, 12).expect("valid rate date"),
        "CZK",
        Decimal::new(25, 0),
    )
    .await;

    let source_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: source_profile.clone(),
            period_start: "2029-01-01".to_string(),
            previous_period_id: None,
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("source period must configure");
    create_accounts(&pool, &source_profile, "CZK", &["311"]).await;
    create_accounts(&pool, &source_profile, "EUR", &["602", "valuation_adjustment", "valuation_result"]).await;
    let journal = post_journal_for_actor(
        &pool,
        PostJournalRequest {
            profile_name: source_profile.clone(),
            journal_id: None,
            currency: "CZK".to_string(),
            description: "Foreign asset with EUR counterpart".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: "311".to_string(),
                amount: "25000".to_string(),
                description: "Foreign asset".to_string(),
                conversion_options: None,
            }],
            journal_name: "TRANSFER".to_string(),
            accounting_date: "2029-01-15".to_string(),
        },
        accountant_id,
    )
    .await
    .expect("foreign debit must post");
    post_journal_for_actor(
        &pool,
        PostJournalRequest {
            profile_name: source_profile.clone(),
            journal_id: Some(journal.id),
            currency: "EUR".to_string(),
            description: String::new(),
            lines: vec![JournalLineInput {
                side: JournalSide::Credit.into(),
                account: "602".to_string(),
                amount: "1000".to_string(),
                description: "EUR counterpart".to_string(),
                conversion_options: None,
            }],
            journal_name: String::new(),
            accounting_date: "2029-01-15".to_string(),
        },
        accountant_id,
    )
    .await
    .expect("EUR counterpart must balance the converted debit");
    close_journal(
        &pool,
        CloseJournalRequest { profile_name: source_profile.clone(), journal_id: journal.id },
        accountant_id,
    )
    .await
    .expect("mixed-currency journal must balance in EUR");
    post_closed(
        &pool, &source_profile, "VALUATION", "2029-12-31",
        lines("valuation_adjustment", "valuation_result", "40"),
        accountant_id,
    )
    .await;
    set_manual_revaluation(&pool, &source_profile, &["311"]).await;
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: source_period.id,
        },
        accountant_id,
    )
    .await
    .expect("source period must close");

    for (account, currency) in [("311", "CZK"), ("602", "EUR"), ("valuation_adjustment", "EUR"), ("valuation_result", "EUR")] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: target_profile.clone(),
                account: [account.to_string()].join("/"),
                denomination_currency: currency.to_string(),
            },
        )
        .await
        .expect("target account must exist");
    }
    let target_period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2030-01-01".to_string(),
            previous_period_id: Some(source_period.id),
            period_type: AccountingPeriodType::Year.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("target period must configure");
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            table_name: "period_transfers".to_string(),
            columns: vec![ColumnDefinition {
                linked_value: None,
                required: false,
                name: "accounting_transfer".to_string(),
                field_type: "accounting_transfer".to_string(),
                rounding: MoneyRounding::None.into(),
                quantity_ledger: false,
                boolean_ledger: 0,
                currency: String::new(),
            }],
            profile_name: target_profile.clone(),
            ..Default::default()
        },
    )
    .await
    .expect("transfer table must be created");

    let generated = generate_accounting_transfer(
        &pool,
        GenerateAccountingTransferRequest {
            profile_name: target_profile.clone(),
            table_name: "period_transfers".to_string(),
            source_period_id: source_period.id,
            target_period_id: target_period.id,
        },
    )
    .await
    .expect("frozen balances must materialize into the transfer table");
    assert_eq!(generated.generated_row_count, 4);

    set_manual_revaluation(&pool, &target_profile, &["311"]).await;
    let internal = server::modules::accounting::configure_closing_period(&pool,
        common::proto::komp_ac::accounting::ConfigureClosingPeriodRequest {
            financial_year_id: target_period.id, period_start: "2030-01-01".into(),
            period_type: AccountingPeriodType::Month.into(), period_end: String::new(),
        },
    ).await.unwrap();
    let (account_column, book_column): (String, String) = sqlx::query_as(
        "SELECT target_account_physical_column, target_book_balance_physical_column FROM table_accounting_transfer_definitions WHERE table_definition_id = $1",
    ).bind(generated.table_definition_id).fetch_one(&pool).await.unwrap();
    let update_book = format!(
        r#"UPDATE "{}".period_transfers SET "{}" = $1 WHERE "{}" = $2"#,
        target_profile.replace('"', "\"\""), book_column.replace('"', "\"\""), account_column.replace('"', "\"\""),
    );
    let transferred_account = serde_json::to_string(&["311"]).unwrap();
    let changed = sqlx::query(sqlx::AssertSqlSafe(update_book.clone())).bind(Decimal::new(999, 0)).bind(&transferred_account)
        .execute(&pool).await.unwrap();
    assert_eq!(changed.rows_affected(), 1);
    let error = close_accounting_period(&pool, CloseAccountingPeriodRequest {
        period_id: internal.id, revaluation_preview: String::new(),
    }, accountant_id).await.expect_err("unbalanced EUR openings must still be rejected");
    assert_eq!(error.code(), Code::FailedPrecondition);
    sqlx::query(sqlx::AssertSqlSafe(update_book)).bind(Decimal::new(1000, 0)).bind(&transferred_account)
        .execute(&pool).await.unwrap();

    close_accounting_period(&pool, CloseAccountingPeriodRequest {
        period_id: internal.id, revaluation_preview: String::new(),
    }, accountant_id).await.unwrap();
    let internal_snapshot = list_period_balances(&pool, ListPeriodBalancesRequest {
        period_id: internal.id, preview_revaluation: false,
    }).await.unwrap();
    assert_eq!(internal_snapshot.balances.iter().find(|row| row.account == "311").unwrap().opening_balance, "1000");
    assert_eq!(internal_snapshot.denomination_balances.iter().find(|row| row.account == "311").unwrap().opening_quantity, "25000");
    assert_eq!(reopen_accounting_period(&pool, ReopenAccountingPeriodRequest { period_id: source_period.id }, accountant_id).await.unwrap_err().code(), Code::FailedPrecondition);

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: target_period.id,
        },
        accountant_id,
    )
    .await
    .expect("materialized target connectors must carry both dimensions");

    let target_snapshot = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            preview_revaluation: false,
            period_id: target_period.id,
        },
    )
    .await
    .expect("target snapshot must list");
    let book = target_snapshot
        .balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("book opening must be carried");
    assert_eq!(book.opening_balance, "1000");
    assert_eq!(book.closing_balance, "1000");
    let denomination = target_snapshot
        .denomination_balances
        .iter()
        .find(|balance| balance.account == ["311"].join("/"))
        .expect("denomination opening must be carried");
    assert_eq!(denomination.opening_quantity, "25000");
    assert_eq!(denomination.denomination_currency, "CZK");
    assert_eq!(denomination.closing_quantity, "25000");
    for (account, expected) in [("602", "-1000"), ("valuation_adjustment", "40"), ("valuation_result", "-40")] {
        let balance = target_snapshot.balances.iter().find(|row| row.account == account).unwrap();
        assert_eq!(balance.opening_balance, expected);
        assert_eq!(balance.closing_balance, expected);
        let quantity = target_snapshot.denomination_balances.iter().find(|row| row.account == account).unwrap();
        assert_eq!(quantity.denomination_currency, "EUR");
        assert_eq!(quantity.opening_quantity, expected);
        assert_eq!(quantity.closing_quantity, expected);
    }
}

#[tokio::test]
#[serial_test::serial]
async fn unmapped_source_balances_include_value_posted_directly_to_a_parent() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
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
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must follow January");
    create_accounts(&pool, &profile_name, "EUR", &["311", "602"]).await;
    post_closed(
        &pool,
        &profile_name,
        "JANPARENT",
        "2027-01-10",
        lines("311", "602", "3000"),
        accountant_id,
    )
    .await;
    create_accounts(&pool, &profile_name, "EUR", &["311/10", "604"]).await;
    post_closed(
        &pool,
        &profile_name,
        "JANCHILD",
        "2027-01-20",
        vec![
            JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string(), "10".to_string()].join("/"),
                amount: "10000".to_string(),
                description: "child receivable".to_string(),
                conversion_options: None,
            },
            JournalLineInput {
                side: JournalSide::Credit.into(),
                account: ["604".to_string()].join("/"),
                amount: "10000".to_string(),
                description: "child revenue".to_string(),
                conversion_options: None,
            },
        ],
        accountant_id,
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: target_profile.clone(),
            account: ["315".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("target account must exist");
    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account: ["311".to_string(), "10".to_string()].join("/"),
            target_account: ["315".to_string()].join("/"),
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
        .find(|account| account.source_account == ["311"].join("/"))
        .expect("the parent's direct balance must not be hidden by its child");
    assert_eq!(parent.unmapped_balance, "3000");
    assert_eq!(parent.status, i32::from(OpeningBalanceStatus::Provisional));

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
        .find(|account| account.source_account == ["311"].join("/"))
        .expect("the frozen parent's direct balance must remain visible");
    assert_eq!(parent.unmapped_balance, "3000");
    assert_eq!(parent.status, i32::from(OpeningBalanceStatus::Final));
}

#[tokio::test]
#[serial_test::serial]
async fn predecessor_correction_updates_successor_opening_then_freezes_on_close() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("predecessor-correction-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must exist");
    let admin_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'admin', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("predecessor-map-admin-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("mapping administrator must exist");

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
    .expect("January must configure");
    let february = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must configure");
    create_accounts(&pool, &profile_name, "EUR", &["311", "602"]).await;
    create_accounts(&pool, &target_profile, "EUR", &["311", "602"]).await;
    let journal = post_closed_journal(
        &pool,
        &profile_name,
        "JAN-CORR",
        "2027-01-15",
        lines("311", "602", "100"),
        accountant_id,
    )
    .await;

    for account in ["311", "602"] {
        map_opening_balance_account(
            &pool,
            MapOpeningBalanceAccountRequest {
                target_period_id: february.id,
                source_account: account.to_string(),
                target_account: account.to_string(),
            },
            admin_id,
        )
        .await
        .expect("successor opening account must map");
    }
    let before = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("provisional openings must list");
    assert_eq!(
        before
            .mappings
            .iter()
            .find(|mapping| mapping.target_account == "311")
            .expect("receivable mapping must exist")
            .opening_balance,
        "100"
    );

    let replacement = |line: &common::proto::komp_ac::accounting::JournalLine| {
        JournalLineCorrection {
            journal_line_id: line.id,
            replacement: Some(JournalLineInput {
                side: line.side,
                account: line.account.clone(),
                amount: "150".to_string(),
                description: "corrected predecessor amount".to_string(),
                conversion_options: None,
            }),
            currency: "EUR".to_string(),
            correction_reason: "Source document corrected before period close".to_string(),
        }
    };
    correct_journal(
        &pool,
        CorrectJournalRequest {
            tax_point_date: "2027-01-15".into(),
            profile_name: profile_name.clone(),
            journal_id: journal.id,
            corrections: journal.lines.iter().map(replacement).collect(),
        },
        accountant_id,
    )
    .await
    .expect("balanced predecessor journal correction must succeed");

    let corrected = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("corrected provisional openings must list");
    let corrected_receivable = corrected
        .mappings
        .iter()
        .find(|mapping| mapping.target_account == "311")
        .expect("receivable mapping must remain");
    assert_eq!(corrected_receivable.opening_balance, "150");
    assert_eq!(
        corrected_receivable.status,
        i32::from(OpeningBalanceStatus::Provisional)
    );

    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: january.id,
        },
        accountant_id,
    )
    .await
    .expect("corrected predecessor must close");
    let frozen = list_opening_balance_accounts(
        &pool,
        ListOpeningBalanceAccountsRequest {
            target_period_id: february.id,
        },
    )
    .await
    .expect("frozen openings must list");
    let frozen_receivable = frozen
        .mappings
        .iter()
        .find(|mapping| mapping.target_account == "311")
        .expect("frozen receivable mapping must remain");
    assert_eq!(frozen_receivable.opening_balance, "150");
    assert_eq!(
        frozen_receivable.status,
        i32::from(OpeningBalanceStatus::Final)
    );
}

#[tokio::test]
#[serial_test::serial]
async fn repeated_reopen_remap_and_reclose_rebuilds_without_duplicate_openings() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_profile(&pool, &profile_name, false).await;
    let target_profile = format!("{profile_name}_next");
    provision_profile(&pool, &target_profile, true).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("reclose-accountant-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("accountant must exist");
    let admin_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'admin', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("remap-admin-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("mapping administrator must exist");
    for account in ["311", "315", "316", "602"] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: profile_name.clone(),
                account: account.to_string(),
                denomination_currency: "EUR".to_string(),
            },
        )
        .await
        .expect("remapping account must exist");
    }

    create_accounts(&pool, &target_profile, "EUR", &["311", "315", "316", "602"]).await;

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
    .expect("January must configure");
    let february = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: target_profile.clone(),
            period_start: "2027-02-01".to_string(),
            previous_period_id: Some(january.id),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .expect("February must configure");
    post_closed_journal(
        &pool,
        &profile_name,
        "JAN-REMAP",
        "2027-01-15",
        lines("311", "602", "100"),
        accountant_id,
    )
    .await;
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
    for (source, target) in [("311", "315"), ("602", "602")] {
        map_opening_balance_account(
            &pool,
            MapOpeningBalanceAccountRequest {
                target_period_id: february.id,
                source_account: source.to_string(),
                target_account: target.to_string(),
            },
            admin_id,
        )
        .await
        .expect("initial opening mapping must succeed");
    }
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February must close with initial mappings");

    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("February must reopen for remapping");
    assert!(
        unmap_opening_balance_account(
            &pool,
            UnmapOpeningBalanceAccountRequest {
                target_period_id: february.id,
                target_account: "315".to_string(),
            },
        )
        .await
        .expect("old mapping must unmap")
        .removed
    );
    map_opening_balance_account(
        &pool,
        MapOpeningBalanceAccountRequest {
            target_period_id: february.id,
            source_account: "311".to_string(),
            target_account: "316".to_string(),
        },
        admin_id,
    )
    .await
    .expect("replacement mapping must succeed");

    for _ in 0..2 {
        close_accounting_period(
            &pool,
            CloseAccountingPeriodRequest {
                revaluation_preview: String::new(),
                period_id: february.id,
            },
            accountant_id,
        )
        .await
        .expect("February close must be repeatable");
        reopen_accounting_period(
            &pool,
            ReopenAccountingPeriodRequest {
                period_id: february.id,
            },
            accountant_id,
        )
        .await
        .expect("February reopen must invalidate the generated snapshot");
    }
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            revaluation_preview: String::new(),
            period_id: february.id,
        },
        accountant_id,
    )
    .await
    .expect("final February close must regenerate once");

    let nonzero_openings = sqlx::query_as::<_, (Vec<String>, Decimal)>(
        r#"SELECT account_segments, opening_balance
           FROM accounting_period_balances
           WHERE period_id = $1 AND opening_balance <> 0
           ORDER BY account_segments"#,
    )
    .bind(february.id)
    .fetch_all(&pool)
    .await
    .expect("regenerated opening rows must be readable");
    assert_eq!(
        nonzero_openings,
        vec![
            (vec!["316".to_string()], Decimal::new(100, 0)),
            (vec!["602".to_string()], Decimal::new(-100, 0)),
        ]
    );
    let mapping_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*)::BIGINT FROM accounting_period_account_mappings WHERE target_period_id = $1",
    )
    .bind(february.id)
    .fetch_one(&pool)
    .await
    .expect("opening mappings must be countable");
    assert_eq!(mapping_count, 2);
}

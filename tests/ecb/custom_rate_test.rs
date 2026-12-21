//! Hand-entered exchange rates. Entering a rate makes it available; a posting uses it
//! only by asking for it, so two accounting cases on the same day can be converted
//! differently and on purpose. Asking for nothing always means the ECB reference rate.

use common::cell_input::value_writes;
use common::proto::kompress::accounting::{JournalLineInput, JournalSide, PostJournalRequest};
use common::proto::kompress::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource, ListConversionEvidenceRequest,
    PreviewDirectConversionRequest,
};
use common::proto::kompress::tables_data::{
    DeleteTableDataRequest, PostTableDataRequest, PostTableDataResponse, PutTableDataRequest,
};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use server::currency_conversion::{
    self, ConversionContext, ConversionRequest, ConversionTarget, RecordReference,
};
use server::db::DatabaseContext;
use server::modules::accounting::post_journal_for_actor;
use server::modules::exchange_rates::list_conversion_evidence;
use server::modules::exchange_rates::preview_direct_conversion;
use server::modules::exchange_rates::{
    ACTIVE_RATE_INDEX, CurrencyCode, DirectConversion, DirectConversionContext, ExchangeRateError,
    convert_official, convert_with_custom_rate as convert_to_eur_with_custom_rate,
};
use server::search::IndexCommand;
use server::tables_data::{delete_table_data, post_table_data, put_table_data};
use sqlx::Row;
use std::collections::HashMap;
use tonic::Status;
use uuid::Uuid;

use crate::common::{
    create_account_fixture, money, provision_accounting, setup_isolated_db, test_profile_name,
};

const FRIDAY: (i16, i8, i8) = (2026, 7, 3);
const MONDAY: (i16, i8, i8) = (2026, 7, 6);
const TUESDAY: (i16, i8, i8) = (2026, 7, 7);

fn date((year, month, day): (i16, i8, i8)) -> Date {
    jiff::civil::date(year, month, day)
}

fn usd(amount: Decimal) -> server::column_types::IsoMoney {
    server::column_types::IsoMoney::from_decimal(amount, rusty_money::iso::USD)
}

fn ordinary(transaction_date: Date) -> DirectConversionContext {
    DirectConversionContext::OrdinaryTransaction { transaction_date }
}

async fn convert_to_eur(
    pool: &DatabaseContext,
    money: server::column_types::IsoMoney,
    context: DirectConversionContext,
) -> Result<DirectConversion, ExchangeRateError> {
    convert_official(
        pool,
        "ecb",
        CurrencyCode::from_user_input("EUR").unwrap(),
        money,
        context,
    )
    .await
}

/// A profile whose administrator explicitly created the custom-rate table.
async fn setup_profile_with_custom_rates() -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_accounting(&pool, &profile_name).await;
    (pool, profile_name)
}

#[tokio::test]
#[serial_test::serial]
async fn configured_closing_revaluation_reverses_and_recalculates_after_late_payment() {
    use common::proto::kompress::accounting::{
        AccountingPeriodType, ApproveProfileRequest, CloseAccountingPeriodRequest,
        CloseJournalRequest, ConfigureAccountingPeriodRequest, ListPeriodBalancesRequest,
        ReopenAccountingPeriodRequest, ReopenJournalRequest,
    };
    use server::modules::accounting::{
        approve_profile, close_accounting_period, close_journal, configure_accounting_period,
        list_period_balances, reopen_accounting_period, reopen_journal,
    };

    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    for account in ["299", "663", "563"] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: profile_name.clone(),
                account: account.into(),
                denomination_currency: "EUR".into(),
            },
        )
        .await
        .unwrap();
    }
    let (indexer, _receiver) = tokio::sync::mpsc::channel::<IndexCommand>(32);
    for account in ["2212", "4112"] {
        let data = HashMap::from([
            ("account".into(), string_value(account)),
            ("Account currency".into(), string_value("CZK")),
        ]);
        post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "chart_of_accounts".into(),
                data: value_writes(data),
            },
            &indexer,
        )
        .await
        .unwrap();
    }
    server::table_definition::add_table_columns(
        &pool,
        common::proto::kompress::table_definition::AddTableColumnsRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
            columns: vec![common::proto::kompress::table_definition::ColumnDefinition {
                name: "Statement class".into(),
                field_type: "account_statement_class".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (account_column, class_column): (String, String) = sqlx::query_as("SELECT account.physical_name, class.physical_name FROM profile_account_definitions catalogue JOIN schemas profile ON profile.id = catalogue.schema_id JOIN table_definition_columns account ON account.id = catalogue.account_column_id JOIN table_definition_columns class ON class.table_definition_id = catalogue.table_definition_id AND LOWER(class.field_type) = 'account_statement_class' WHERE profile.name = $1")
        .bind(&profile_name).fetch_one(&pool).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE \"{profile_name}\".chart_of_accounts source SET \"{class_column}\" = CASE account.number WHEN '663' THEN 'V' WHEN '563' THEN 'N' ELSE 'A' END FROM ledger_accounts account WHERE account.id = source.\"{account_column}\"")))
        .execute(&pool).await.unwrap();
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
            data: value_writes([
                ("account".into(), string_value("431")),
                ("Statement class".into(), string_value("P")),
            ]),
        },
        &indexer,
    )
    .await
    .unwrap();
    let result: i64 = sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1) AND number = '431'")
        .bind(&profile_name).fetch_one(&pool).await.unwrap();
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "pl_rules".into(),
            data: value_writes([("result_account".into(), crate::common::link_cell(result))]),
        },
        &indexer,
    )
    .await
    .unwrap();
    enter_custom_rate(
        &pool,
        &profile_name,
        date((2026, 12, 29)),
        "CZK",
        dec!(20),
        "transaction rate",
    )
    .await;
    enter_custom_rate(
        &pool,
        &profile_name,
        date((2026, 12, 31)),
        "CZK",
        dec!(25),
        "closing rate",
    )
    .await;
    let period = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile_name.clone(),
            period_start: "2026-01-01".into(),
            period_type: AccountingPeriodType::Year.into(),
            previous_period_id: None,
            period_end: String::new(),
        },
    )
    .await
    .unwrap();
    let unresolved = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: period.id,
            preview_revaluation: true,
        },
    )
    .await
    .unwrap_err();
    assert!(unresolved.message().contains("2212"));
    assert!(unresolved.message().contains("4112"));
    let accounts: Vec<(String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT number, id FROM (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}'))", profile_name,
    ))).fetch_all(&pool).await.unwrap();
    let account_id = |name: &str| {
        accounts
            .iter()
            .find(|(number, _)| number == name)
            .unwrap()
            .1
    };
    let automatic = HashMap::from([
        ("account".into(), crate::common::link_cell(account_id("2212"))),
        ("mode".into(), string_value("automatic")),
        (
            "adjustment_account".into(),
            crate::common::link_cell(account_id("299")),
        ),
        ("gain_account".into(), crate::common::link_cell(account_id("663"))),
        ("loss_account".into(), crate::common::link_cell(account_id("563"))),
        ("policy".into(), string_value("saved_custom")),
    ]);
    let mut incomplete = automatic.clone();
    incomplete.remove("gain_account");
    assert!(
        post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "fx_rules".into(),
                data: value_writes(incomplete)
            },
            &indexer
        )
        .await
        .is_err()
    );
    let rule = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "fx_rules".into(),
            data: value_writes(automatic.clone()),
        },
        &indexer,
    )
    .await
    .unwrap();
    assert!(
        post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "fx_rules".into(),
                data: value_writes(automatic)
            },
            &indexer
        )
        .await
        .is_err()
    );
    let manual = HashMap::from([
        ("account".into(), crate::common::link_cell(account_id("4112"))),
        ("mode".into(), string_value("manual")),
    ]);
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "fx_rules".into(),
            data: value_writes(manual),
        },
        &indexer,
    )
    .await
    .unwrap();
    let deletion = server::tables_data::delete_table_data(
        &pool,
        common::proto::kompress::tables_data::DeleteTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "fx_rules".into(),
            record_id: rule.inserted_id,
            expected_revision: rule.row_revision,
        },
        &indexer,
        None,
    )
    .await
    .unwrap_err();
    assert!(deletion.message().contains("cannot be deleted"));
    let posting = |name: &str, debit: &str, credit: &str, amount: &str| PostJournalRequest {
        profile_name: profile_name.clone(),
        journal_id: None,
        currency: "CZK".into(),
        description: String::new(),
        journal_name: name.into(),
        accounting_date: "2026-12-30".into(),
        lines: [(debit, JournalSide::Debit), (credit, JournalSide::Credit)]
            .into_iter()
            .map(|(account, side)| JournalLineInput {
                side: side.into(),
                account: account.into(),
                amount: money(amount, "CZK"),
                description: String::new(),
                conversion_options: Some(
                    server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
                        date_rule: ExchangeRateDateRule::PreviousPublication.into(),
                        source: ExchangeRateSource::SavedCustom.into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ),
            })
            .collect(),
    };
    let receipt = post_journal_for_actor(
        &pool,
        posting("RECEIPT", "2212", "4112", "5000"),
        actor,
    )
    .await
    .unwrap();
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: receipt.id,
        },
        actor,
    )
    .await
    .unwrap();
    let preview = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: period.id,
            preview_revaluation: true,
        },
    )
    .await
    .unwrap()
    .revaluation_preview;
    let values: serde_json::Value = serde_json::from_str(&preview).unwrap();
    assert_eq!(
        values[0]["difference"]
            .as_str()
            .unwrap()
            .parse::<Decimal>()
            .unwrap(),
        dec!(-50)
    );

    let missing_preview = close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            revaluation_preview: String::new(),
        },
        actor,
    )
    .await
    .unwrap_err();
    assert_eq!(missing_preview.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM fx_runs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    sqlx::query("CREATE FUNCTION reject_revaluation_snapshot() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'snapshot failure'; END; $$")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE TRIGGER reject_revaluation_snapshot BEFORE INSERT ON period_balances FOR EACH ROW EXECUTE FUNCTION reject_revaluation_snapshot()")
        .execute(&pool).await.unwrap();
    assert!(
        close_accounting_period(
            &pool,
            CloseAccountingPeriodRequest {
                period_id: period.id,
                revaluation_preview: preview.clone()
            },
            actor
        )
        .await
        .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM fx_runs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    sqlx::query("DROP TRIGGER reject_revaluation_snapshot ON period_balances")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DROP FUNCTION reject_revaluation_snapshot()")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        list_period_balances(
            &pool,
            ListPeriodBalancesRequest {
                period_id: period.id,
                preview_revaluation: true
            }
        )
        .await
        .unwrap()
        .revaluation_preview,
        preview
    );
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            revaluation_preview: preview.clone(),
        },
        actor,
    )
    .await
    .unwrap();
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            revaluation_preview: preview.clone(),
        },
        actor,
    )
    .await
    .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM fx_runs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    let journal_id: i64 = sqlx::query_scalar("SELECT journal_id FROM fx_runs WHERE period_id = $1 AND reversed_at IS NULL")
        .bind(period.id).fetch_one(&pool).await.unwrap();
    let frozen = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: period.id,
            preview_revaluation: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        frozen
            .denomination_balances
            .iter()
            .find(|row| row.account == "2212")
            .unwrap()
            .closing_quantity
            .as_ref()
            .unwrap()
            .amount,
        "5000.00"
    );
    let adjustment: Decimal = frozen
        .balances
        .iter()
        .find(|row| row.account == "299")
        .unwrap()
        .closing_balance
        .as_ref()
        .unwrap()
        .amount
        .parse()
        .unwrap();
    assert_eq!(adjustment, dec!(-50));
    assert_eq!(
        frozen
            .balances
            .iter()
            .find(|row| row.account == "563")
            .unwrap()
            .closing_balance
            .as_ref()
            .unwrap()
            .amount,
        "0.00"
    );
    assert_eq!(
        frozen
            .balances
            .iter()
            .find(|row| row.account == "431")
            .unwrap()
            .closing_balance
            .as_ref()
            .unwrap()
            .amount,
        "50.00"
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
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM fx_runs WHERE reversed_at IS NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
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
    let reversal: i64 = sqlx::query_scalar(
        "SELECT reversal_journal_id FROM fx_runs WHERE period_id = $1",
    )
    .bind(period.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_ne!(journal_id, reversal);
    assert!(
        reopen_journal(
            &pool,
            ReopenJournalRequest {
                profile_name: profile_name.clone(),
                journal_id
            }
        )
        .await
        .is_err()
    );
    assert!(
        reopen_journal(
            &pool,
            ReopenJournalRequest {
                profile_name: profile_name.clone(),
                journal_id: reversal
            }
        )
        .await
        .is_err()
    );

    let payment = post_journal_for_actor(
        &pool,
        posting("LATE-PAY", "4112", "2212", "1000"),
        actor,
    )
    .await
    .unwrap();
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: payment.id,
        },
        actor,
    )
    .await
    .unwrap();
    assert!(
        close_accounting_period(
            &pool,
            CloseAccountingPeriodRequest {
                period_id: period.id,
                revaluation_preview: preview
            },
            actor
        )
        .await
        .is_err()
    );
    let refreshed = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: period.id,
            preview_revaluation: true,
        },
    )
    .await
    .unwrap()
    .revaluation_preview;
    let values: serde_json::Value = serde_json::from_str(&refreshed).unwrap();
    assert_eq!(
        values[0]["difference"]
            .as_str()
            .unwrap()
            .parse::<Decimal>()
            .unwrap(),
        dec!(-40)
    );
    close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: period.id,
            revaluation_preview: refreshed,
        },
        actor,
    )
    .await
    .unwrap();
    let frozen = list_period_balances(
        &pool,
        ListPeriodBalancesRequest {
            period_id: period.id,
            preview_revaluation: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        frozen
            .denomination_balances
            .iter()
            .find(|row| row.account == "2212")
            .unwrap()
            .closing_quantity
            .as_ref()
            .unwrap()
            .amount,
        "4000.00"
    );
    let net: Decimal = frozen
        .balances
        .iter()
        .filter(|row| ["2212", "299"].contains(&row.account.as_str()))
        .map(|row| row.closing_balance.as_ref().unwrap().amount.parse::<Decimal>().unwrap())
        .sum();
    assert_eq!(net, dec!(160));
    approve_profile(
        &pool,
        ApproveProfileRequest {
            profile_name: profile_name.clone(),
        },
        actor,
    )
    .await
    .unwrap();
    assert!(
        reopen_accounting_period(
            &pool,
            ReopenAccountingPeriodRequest {
                period_id: period.id
            },
            actor
        )
        .await
        .is_err()
    );
    pool.close().await;
}

#[tokio::test]
async fn migration_backed_custom_rate_columns_drive_profile_scoped_lookup() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let metadata = sqlx::query_as::<_, (String, Vec<String>)>(
        r#"SELECT definition.table_kind,
                  array_agg(column_definition.physical_name ORDER BY column_definition.ordinal)
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           JOIN table_definition_columns column_definition
             ON column_definition.table_definition_id = definition.id
           WHERE profile.name = $1 AND definition.table_name = 'custom_rates'
           GROUP BY definition.table_kind"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_ne!(metadata.0, "dynamic");
    assert_eq!(
        metadata.1,
        vec![
            "rate_date",
            "accounting_currency",
            "accounting_units",
            "foreign_currency",
            "foreign_units",
            "note"
        ]
    );

    let table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = 'custom_rates'",
    ).bind(&profile_name).fetch_one(&pool).await.unwrap();
    let source = server::catalog::shared::table_source::load(&*pool, table_id)
        .await
        .unwrap();
    let storage = source.storage.as_ref().unwrap();
    assert_ne!(storage.schema, profile_name);
    assert_eq!(storage.relation, "custom_rates");
    assert_eq!(
        storage.row_scope,
        server::catalog::module_tables::table_spec::RowScope::Profile {
            column: "schema_id".into()
        }
    );
    assert_eq!(
        storage.history,
        server::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions
    );
    assert_eq!(
        storage.row_writes,
        server::catalog::module_tables::table_spec::RowWritePolicy::Catalog
    );
    let local_storage: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename = 'custom_rates')",
    ).bind(&profile_name).fetch_one(&pool).await.unwrap();
    assert!(!local_storage);
    let second_profile = format!("{profile_name}_other");
    provision_accounting(&pool, &second_profile).await;
    crate::common::configure_rate_sources_fixture(&pool, &second_profile).await;
    let other_rate = enter_custom_rate(
        &pool,
        &second_profile,
        date(FRIDAY),
        "USD",
        dec!(2),
        "Other profile",
    )
    .await;
    let other_conversion = convert_to_eur_with_custom_rate(
        &pool,
        &second_profile,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap();
    assert_eq!(
        *other_conversion.converted_money().amount(),
        dec!(50)
    );
    let queued: Vec<String> = sqlx::query_scalar(
        "SELECT profile_name FROM search_index_outbox WHERE table_name = 'custom_rates' AND row_id = $1",
    ).bind(other_rate.inserted_id).fetch_all(&pool).await.unwrap();
    assert_eq!(queued, vec![second_profile]);
    let visible: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {} rates WHERE NOT deleted",
        source.read_sql()
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(visible, 0);

    enter_custom_rate(
        &pool,
        &profile_name,
        date(FRIDAY),
        "USD",
        dec!(4),
        "administrator supplied",
    )
    .await;
    let conversion = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap();

    assert_eq!(*conversion.converted_money().amount(), dec!(25));
    assert_eq!(conversion.determination_method(), "saved_custom");
}

fn decimal_value(value: impl Into<String>) -> Value {
    Value { kind: Some(Kind::Decimal(value.into())) }
}

fn temporal_value(value: impl Into<String>) -> Value {
    Value { kind: Some(Kind::Temporal(value.into())) }
}

fn string_value(value: impl Into<String>) -> Value {
    Value {
        kind: Some(Kind::Text(value.into())),
    }
}

#[tokio::test]
async fn disabled_module_keeps_custom_rates_readable_but_rejects_writes() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let rate = post_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "saved")
        .await
        .unwrap();
    sqlx::query("DELETE FROM profile_modules WHERE module_id = 'exchange_rates'")
        .execute(&pool)
        .await
        .unwrap();
    let stored = server::tables_data::get_table_data(
        &pool,
        common::proto::kompress::tables_data::GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "custom_rates".into(),
            id: rate.inserted_id,
        },
    )
    .await
    .unwrap();
    assert_eq!(stored.data["note"], "saved");
    let error = post_custom_rate(&pool, &profile_name, date(MONDAY), "USD", dec!(5), "new")
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("exchange_rates"));
    let (indexer, _receiver) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    let error = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "custom_rates".into(),
            id: rate.inserted_id,
            data: value_writes([("note".into(), string_value("changed"))]),
            expected_revision: rate.row_revision,
        },
        &indexer,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("exchange_rates"));
    let error = delete_table_data(
        &pool,
        DeleteTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "custom_rates".into(),
            record_id: rate.inserted_id,
            expected_revision: rate.row_revision,
        },
        &indexer,
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("exchange_rates"));
    let error = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ExchangeRateError::ModuleDisabled));
    let error = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        server::column_types::IsoMoney::from_decimal(dec!(100), rusty_money::iso::EUR),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ExchangeRateError::ModuleDisabled));
    let error = server::modules::exchange_rates::ecb::ecb_pipeline_status(&pool, 10)
        .await
        .unwrap_err();
    assert!(matches!(error, ExchangeRateError::ModuleDisabled));
}

async fn post_custom_rate(
    pool: &DatabaseContext,
    profile_name: &str,
    rate_date: Date,
    currency: &str,
    units_per_eur: Decimal,
    note: &str,
) -> Result<PostTableDataResponse, Status> {
    let mut data = HashMap::from([
        ("rate_date".to_string(), temporal_value(rate_date.to_string())),
        ("accounting_currency".to_string(), string_value("EUR")),
        ("accounting_units".to_string(), decimal_value("1")),
        ("foreign_currency".to_string(), string_value(currency)),
        (
            "foreign_units".to_string(),
            decimal_value(units_per_eur.to_string()),
        ),
    ]);
    if !note.is_empty() {
        data.insert("note".to_string(), string_value(note));
    }
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    post_table_data(
        pool,
        PostTableDataRequest {
            profile_name: profile_name.to_string(),
            table_name: "custom_rates".to_string(),
            data: value_writes(data),
        },
        &indexer_tx,
    )
    .await
}

async fn enter_custom_rate(
    pool: &DatabaseContext,
    profile_name: &str,
    rate_date: Date,
    currency: &str,
    units_per_eur: Decimal,
    note: &str,
) -> PostTableDataResponse {
    post_custom_rate(pool, profile_name, rate_date, currency, units_per_eur, note)
        .await
        .unwrap()
}

async fn update_custom_rate(
    pool: &DatabaseContext,
    profile_name: &str,
    rate_id: i64,
    expected_revision: i64,
    units_per_eur: Decimal,
    note: &str,
) -> i64 {
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    put_table_data(
        pool,
        PutTableDataRequest {
            profile_name: profile_name.to_string(),
            table_name: "custom_rates".to_string(),
            id: rate_id,
            data: value_writes([
                (
                    "foreign_units".to_string(),
                    decimal_value(units_per_eur.to_string()),
                ),
                ("note".to_string(), string_value(note)),
            ]),
            expected_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap()
    .row_revision
}

async fn delete_custom_rate(
    pool: &DatabaseContext,
    profile_name: &str,
    rate_id: i64,
    expected_revision: i64,
) {
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    let response = delete_table_data(
        pool,
        DeleteTableDataRequest {
            profile_name: profile_name.to_string(),
            table_name: "custom_rates".to_string(),
            record_id: rate_id,
            expected_revision,
        },
        &indexer_tx,
        None,
    )
    .await
    .unwrap();
    assert!(response.success);
}

/// One succeeded ECB batch covering `rate_date`, so the official path has something to
/// find. `marker` must be a lowercase hex digit: it is repeated into a payload hash the
/// database validates as SHA-256.
async fn import_ecb_rate(
    pool: &DatabaseContext,
    rate_date: Date,
    currency: &str,
    units_per_eur: Decimal,
    marker: char,
) {
    assert!(marker.is_ascii_hexdigit() && !marker.is_ascii_uppercase());
    let payload_hash = marker.to_string().repeat(64);
    let batch_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
           VALUES ('ecb', $1, $1, 'test')
           RETURNING id"#,
    )
    .bind(rate_date.to_sqlx())
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO official_rates (
               source_id, rate_date, accounting_currency, accounting_units,
               foreign_currency, foreign_units, source_record_key,
               source_payload_hash, observation_hash, import_batch_id
           )
           VALUES ('ecb', $1, 'EUR', 1, $2, $3, $1::TEXT || ':' || $2, $4, $5, $6)"#,
    )
    .bind(rate_date.to_sqlx())
    .bind(currency)
    .bind(units_per_eur)
    .bind(&payload_hash)
    .bind(format!("{:064x}", batch_id))
    .bind(batch_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        r#"UPDATE rate_imports
           SET status = 'succeeded',
               completed_at = CURRENT_TIMESTAMP,
               verified_through_date = requested_through,
               source_payload_hash = $2,
               observation_count = 1,
               inserted_observation_count = 1
           WHERE id = $1"#,
    )
    .bind(batch_id)
    .bind(payload_hash)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn a_custom_rate_applies_only_where_the_posting_asks_for_it() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'b').await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;

    // Same profile, same day, same amount. The rate exists either way; only the request
    // differs, so several accounting cases on one day can each choose.
    let official = convert_to_eur(&pool, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap();
    let chosen = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap();

    assert_eq!(official.determination_method(), "official");
    assert_eq!(*official.converted_money().amount(), dec!(50));
    assert_eq!(chosen.determination_method(), "saved_custom");
    assert_eq!(*chosen.converted_money().amount(), dec!(25));
}

#[tokio::test]
async fn an_entered_rate_never_takes_effect_on_its_own() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'a').await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;

    // The default is the official rate. Entering a rate must never quietly re-price
    // postings that did not ask for it.
    let conversion = convert_to_eur(&pool, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap();

    assert_eq!(conversion.determination_method(), "official");
    assert_eq!(*conversion.converted_money().amount(), dec!(50));
}

#[tokio::test]
async fn friday_custom_rate_serves_monday_without_any_ecb_data() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let rate = enter_custom_rate(
        &pool,
        &profile_name,
        date(FRIDAY),
        "USD",
        dec!(1.10),
        "contract rate",
    )
    .await;

    // Nothing was ever imported from ECB: the user supplied the rate, so the conversion
    // does not additionally demand ECB coverage of that date.
    let conversion = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(110)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap();

    assert_eq!(conversion.determination_method(), "saved_custom");
    assert_eq!(conversion.rate_date(), Some(date(FRIDAY)));
    assert_eq!(
        conversion.quote().map(|quote| quote.foreign_units()),
        Some(dec!(1.10))
    );
    assert_eq!(*conversion.converted_money().amount(), dec!(100));
    let custom = conversion.custom_rate().unwrap();
    assert_eq!(custom.record_id, rate.inserted_id);
    assert_eq!(custom.note, "contract rate");
}

#[tokio::test]
async fn friday_rate_is_not_reached_back_for_from_tuesday() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(1.10), "").await;
    import_ecb_rate(&pool, date(MONDAY), "USD", dec!(2), 'a').await;

    // Tuesday is entitled to Monday's publication. Friday's row is not the nearest
    // usable thing to reach for; it is simply not Monday's rate, so asking for a custom
    // conversion on Tuesday is refused until a Monday row exists.
    let error = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(TUESDAY)),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error,
        ExchangeRateError::CustomRateNotEntered { .. }
    ));

    // The official rate for that same Tuesday is Monday's, and remains available.
    let official = convert_to_eur(&pool, usd(dec!(100)), ordinary(date(TUESDAY)))
        .await
        .unwrap();
    assert_eq!(official.rate_date(), Some(date(MONDAY)));
    assert_eq!(*official.converted_money().amount(), dec!(50));
}

#[tokio::test]
async fn asking_for_a_rate_that_was_never_entered_is_refused() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'c').await;

    // Falling back to the official rate here would silently ignore what was asked for.
    let error = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();

    assert!(matches!(
        error,
        ExchangeRateError::CustomRateNotEntered { .. }
    ));
}

#[tokio::test]
async fn a_soft_deleted_rate_is_no_longer_available_to_ask_for() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let rate = enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;
    delete_custom_rate(&pool, &profile_name, rate.inserted_id, rate.row_revision).await;

    let error = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();

    assert!(matches!(
        error,
        ExchangeRateError::CustomRateNotEntered { .. }
    ));
}

#[tokio::test]
async fn a_rate_entered_for_a_non_publication_day_can_never_be_asked_for() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let saturday = jiff::civil::date(2026, 7, 4);
    // Saturday is not a TARGET publication day, so no accounting case is entitled to it.
    enter_custom_rate(&pool, &profile_name, saturday, "USD", dec!(4), "").await;

    let error = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();

    assert!(matches!(
        error,
        ExchangeRateError::CustomRateNotEntered { .. }
    ));
}

#[tokio::test]
async fn a_rate_for_another_currency_does_not_answer_for_this_one() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "CZK", dec!(25), "").await;

    let error = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();

    assert!(matches!(
        error,
        ExchangeRateError::CustomRateNotEntered { .. }
    ));
}

#[tokio::test]
async fn a_profile_only_sees_its_own_rates() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;

    // A second, equally well configured profile has entered nothing, so asking for its
    // own rate finds nothing rather than borrowing its neighbour's.
    let other_profile = format!("{profile_name}_second");
    provision_accounting(&pool, &other_profile).await;
    crate::common::configure_rate_sources_fixture(&pool, &other_profile).await;

    let own_conversion = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .expect("first profile must be able to use its own custom rate");
    assert_eq!(
        *own_conversion.converted_money().amount(),
        dec!(25)
    );

    let error = convert_to_eur_with_custom_rate(
        &pool,
        &other_profile,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(&error, ExchangeRateError::CustomRateNotEntered { currency, date: rate_date }
            if currency == "USD" && *rate_date == date(FRIDAY)),
        "expected the second profile to have no custom USD rate for Friday, got: {error:?}"
    );
}

#[tokio::test]
async fn an_unknown_profile_is_a_configuration_error_not_a_fallback() {
    let (pool, _profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), '8').await;

    // Converting at the official rate here would hide the fact that nobody ever looked
    // for the profile's own rates.
    let error = convert_to_eur_with_custom_rate(
        &pool,
        "no_such_profile",
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(error, ExchangeRateError::UnknownProfile { profile } if profile == "no_such_profile")
    );
}

#[tokio::test]
async fn a_profile_without_the_rate_table_is_reported_rather_than_converted() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    let removed = sqlx::query(
        "UPDATE table_definitions SET deleted = TRUE
         WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)
           AND table_name = 'custom_rates' AND deleted = FALSE",
    )
    .bind(&profile_name)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(removed.rows_affected(), 1);
    // The profile exists but was never given the accounting bundle.
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), '7').await;

    let error = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();

    assert!(matches!(
        error,
        ExchangeRateError::CustomRateTableMissing { .. }
    ));
}

#[tokio::test]
async fn an_ecb_conversion_needs_no_rate_table_at_all() {
    let pool = setup_isolated_db().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), '6').await;

    // A profile that never uses custom rates is never asked to be configured for them.
    let conversion = convert_to_eur(&pool, usd(dec!(100)), ordinary(date(MONDAY)))
        .await
        .unwrap();

    assert_eq!(conversion.determination_method(), "official");
    assert_eq!(*conversion.converted_money().amount(), dec!(50));
}

#[tokio::test]
async fn same_currency_still_requires_a_real_profile() {
    let pool = setup_isolated_db().await;

    let error = convert_to_eur_with_custom_rate(
        &pool,
        "no_such_profile",
        server::column_types::IsoMoney::from_decimal(dec!(100), rusty_money::iso::EUR),
        ordinary(date(MONDAY)),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(error, ExchangeRateError::UnknownProfile { profile } if profile == "no_such_profile")
    );
}

#[tokio::test]
async fn a_statement_date_uses_its_own_publication_day() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    // A statement drawn up on Monday uses Monday's publication, not Friday's.
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(4), "").await;
    enter_custom_rate(&pool, &profile_name, date(MONDAY), "USD", dec!(5), "").await;

    let conversion = convert_to_eur_with_custom_rate(
        &pool,
        &profile_name,
        usd(dec!(100)),
        DirectConversionContext::FinancialStatement {
            statement_date: date(MONDAY),
        },
    )
    .await
    .unwrap();

    assert_eq!(conversion.rate_date(), Some(date(MONDAY)));
    assert_eq!(*conversion.converted_money().amount(), dec!(20));
}

#[tokio::test]
async fn two_active_rates_for_one_day_and_currency_are_refused() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(1.10), "").await;

    let duplicate = post_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(1.20), "")
        .await
        .unwrap_err();

    // The index name is the database's word for the rule, not the caller's.
    assert_eq!(duplicate.code(), tonic::Code::AlreadyExists);
    assert!(
        !duplicate.message().contains(ACTIVE_RATE_INDEX),
        "the index name must not reach the caller, got: {}",
        duplicate.message()
    );
    assert!(duplicate.message().contains("already exists"));
}

#[tokio::test]
async fn composite_unique_rate_key_allows_deleted_duplicates_and_guards_restoration() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let first = enter_custom_rate(
        &pool,
        &profile_name,
        date(FRIDAY),
        "USD",
        dec!(1.10),
        "duplicate copy",
    )
    .await;
    delete_custom_rate(&pool, &profile_name, first.inserted_id, first.row_revision).await;
    let second = enter_custom_rate(
        &pool,
        &profile_name,
        date(FRIDAY),
        "USD",
        dec!(1.20),
        "active copy",
    )
    .await;
    let definition_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = 'custom_rates'",
    ).bind(&profile_name).fetch_one(&pool).await.unwrap();
    let table = server::catalog::shared::table_source::load(&*pool, definition_id)
        .await
        .unwrap()
        .physical_relation();

    let conflict = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET deleted = FALSE WHERE id = $1"
    )))
    .bind(first.inserted_id)
    .execute(&pool)
    .await
    .expect_err("the complete active date/currency key must remain unique");
    let database_error = conflict
        .as_database_error()
        .expect("the conflicting restore must be a database uniqueness failure");
    assert_eq!(database_error.code().as_deref(), Some("23505"));
    assert_eq!(database_error.constraint(), Some(ACTIVE_RATE_INDEX));

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET deleted = TRUE WHERE id = $1"
    )))
    .bind(second.inserted_id)
    .execute(&pool)
    .await
    .expect("deleting the active composite key must release it");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {table} SET deleted = FALSE WHERE id = $1"
    )))
    .bind(first.inserted_id)
    .execute(&pool)
    .await
    .expect("the deleted composite key may be restored once it is free");
}

#[tokio::test]
async fn updating_a_rate_into_an_active_duplicate_is_refused() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    enter_custom_rate(&pool, &profile_name, date(FRIDAY), "USD", dec!(1.10), "").await;
    let monday = enter_custom_rate(&pool, &profile_name, date(MONDAY), "USD", dec!(1.20), "").await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);

    let duplicate = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name,
            table_name: "custom_rates".to_string(),
            id: monday.inserted_id,
            data: value_writes([(
                "rate_date".to_string(),
                temporal_value(date(FRIDAY).to_string()),
            )]),
            expected_revision: monday.row_revision,
        },
        &indexer_tx,
    )
    .await
    .unwrap_err();

    assert_eq!(duplicate.code(), tonic::Code::AlreadyExists);
    assert!(!duplicate.message().contains(ACTIVE_RATE_INDEX));
    assert!(duplicate.message().contains("already exists"));
}

#[tokio::test]
async fn a_euro_rate_can_be_entered() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;

    let entered = post_custom_rate(&pool, &profile_name, date(FRIDAY), "EUR", dec!(1), "")
        .await
        .unwrap();

    assert!(entered.inserted_id > 0);
}

#[tokio::test]
async fn preview_answers_for_whichever_rate_the_posting_will_ask_for() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'e').await;
    enter_custom_rate(
        &pool,
        &profile_name,
        date(FRIDAY),
        "USD",
        dec!(4),
        "board minute 12",
    )
    .await;

    let request = |select_saved_custom: bool| PreviewDirectConversionRequest {
        target_currency: None,
        profile_name: profile_name.clone(),
        original: Some(common::proto::kompress::common::Money { amount: "100".to_string(), currency: "USD".to_string() }),
        conversion_basis_date: date(MONDAY).to_string(),
        exchange_rate_selection: select_saved_custom.then(saved_custom_selection),
    };

    let official = preview_direct_conversion(&pool, request(false))
        .await
        .unwrap();
    assert_eq!(official.determination_method, "official");
    assert_eq!(official.converted.as_ref().unwrap().amount, "50.00");
    assert!(official.custom_rate_record_id.is_none());

    let chosen = preview_direct_conversion(&pool, request(true))
        .await
        .unwrap();
    assert_eq!(chosen.determination_method, "saved_custom");
    assert_eq!(chosen.converted.as_ref().unwrap().amount, "25.00");
    assert_eq!(chosen.foreign_units.as_deref(), Some("4"));
    assert_eq!(chosen.rate_date.as_deref(), Some("2026-07-03"));
    assert_eq!(chosen.custom_rate_note.as_deref(), Some("board minute 12"));
    assert!(chosen.official_observation_id.is_none());
}

#[tokio::test]
async fn official_preview_does_not_require_custom_rate_configuration() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), '9').await;

    let response = preview_direct_conversion(
        &pool,
        PreviewDirectConversionRequest {
            target_currency: None,
            profile_name,
            original: Some(common::proto::kompress::common::Money { amount: "100".to_string(), currency: "USD".to_string() }),
            conversion_basis_date: date(MONDAY).to_string(),
            exchange_rate_selection: None,
        },
    )
    .await
    .unwrap();

    assert_eq!(response.determination_method, "official");
    assert_eq!(response.converted.as_ref().unwrap().amount, "50.00");
}

#[tokio::test]
async fn evidence_keeps_the_applied_rate_after_the_row_is_edited() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    let rate = enter_custom_rate(
        &pool,
        &profile_name,
        date(FRIDAY),
        "USD",
        dec!(4),
        "as agreed",
    )
    .await;

    let table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO table_definitions (schema_id, table_name, columns, indexes)
           SELECT id, 'invoice', '[]'::JSONB, '[]'::JSONB
           FROM schemas WHERE name = $1
           RETURNING id"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO table_definition_columns (
               table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type, rounding, currency
           )
           VALUES ($1, 0, 'column_0', 'total_eur', 'total_eur', 'money', 'none', 'EUR')"#,
    )
    .bind(table_definition_id)
    .execute(&pool)
    .await
    .unwrap();

    let selected_by_user_id =
        sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let target = RecordReference {
        table_definition_id,
        record_id: 42,
        row_revision: 1,
        column_physical_name: "column_0".to_string(),
    };
    let conversion = currency_conversion::convert(&mut tx, &ConversionRequest {
        profile_name: profile_name.clone(),
        original: server::column_types::IsoMoney::from_decimal(dec!(100), rusty_money::iso::USD),
        target_currency: rusty_money::iso::EUR,
        basis_date: date(MONDAY),
        rounding: common::proto::kompress::table_definition::MoneyRounding::None,
        purpose: server::currency_conversion::ConversionPurpose::Posting,
        options: Some(server::modules::exchange_rates::conversion_options(common::proto::kompress::exchange_rates::ExchangeRateSelection {
            date_rule: common::proto::kompress::exchange_rates::ExchangeRateDateRule::PreviousPublication.into(),
            source: common::proto::kompress::exchange_rates::ExchangeRateSource::SavedCustom.into(),
            ..Default::default()
        }).unwrap()),
    }, ConversionContext {
        actor: selected_by_user_id,
        target: ConversionTarget::Record(target),
    }).await.unwrap();
    let evidence_id = conversion.evidence_id;
    tx.commit().await.unwrap();

    // The rate row is ordinary user data and stays editable. What was posted must not
    // move with it.
    let updated_revision = update_custom_rate(
        &pool,
        &profile_name,
        rate.inserted_id,
        rate.row_revision,
        dec!(999),
        "rewritten",
    )
    .await;
    assert!(updated_revision > rate.row_revision);

    let lookup = ListConversionEvidenceRequest {
        profile_name: profile_name.clone(),
        table_name: "invoice".to_string(),
        record_id: 42,
        column_name: "total_eur".to_string(),
        evidence_id: Some(evidence_id),
        ..Default::default()
    };
    let wrong_row = list_conversion_evidence(&pool, ListConversionEvidenceRequest {
        record_id: 43, ..lookup.clone()
    }).await.unwrap();
    assert!(wrong_row.evidence.is_empty());
    let response = list_conversion_evidence(&pool, lookup).await.unwrap();

    assert!(response.has_exchange);
    let evidence = &response.evidence[0];
    assert_eq!(evidence.evidence_id, evidence_id);
    assert_eq!(evidence.determination_method, "saved_custom");
    assert_eq!(evidence.foreign_units, "4");
    assert_eq!(evidence.converted.as_ref().unwrap().amount, "25.00");
    assert_eq!(evidence.rate_date.as_deref(), Some("2026-07-03"));
    assert_eq!(evidence.custom_rate_record_id, Some(rate.inserted_id));
    assert_eq!(evidence.custom_rate_row_revision, Some(1));
    assert_eq!(evidence.custom_rate_version, Some(1));
    assert_eq!(evidence.custom_rate_note.as_deref(), Some("as agreed"));
    assert!(evidence.official_observation_id.is_none());
}

fn foreign_posting(
    profile_name: &str,
    journal_name: &str,
    select_saved_custom: bool,
) -> PostJournalRequest {
    PostJournalRequest {
        profile_name: profile_name.to_string(),
        journal_id: None,
        currency: "USD".to_string(),
        description: "foreign purchase".to_string(),
        journal_name: journal_name.to_string(),
        accounting_date: date(MONDAY).to_string(),
        lines: vec![JournalLineInput {
            side: JournalSide::Debit as i32,
            account: ["501".to_string()].join("/"),
            amount: money("100", "USD"),
            description: String::new(),
            conversion_options: Some(if select_saved_custom {
                server::modules::exchange_rates::conversion_options(saved_custom_selection())
                    .unwrap()
            } else {
                crate::common::official_rate_options()
            }),
        }],
    }
}

fn saved_custom_selection() -> ExchangeRateSelection {
    ExchangeRateSelection {
        date_rule: ExchangeRateDateRule::PreviousPublication as i32,
        source: ExchangeRateSource::SavedCustom as i32,
        specific_rate_date: None,
        custom_rate_record_id: None,
        custom_rate_version: None,
        reason: String::new(),
        rate_source_id: None,
    }
}

async fn posted_line(
    pool: &DatabaseContext,
    profile_name: &str,
    journal_id: i64,
) -> (Decimal, String) {
    let line = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT amount, original_amount, original_currency, conversion_evidence_id
           FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}'))
           WHERE journal_book_id = $1"#
    )))
    .bind(journal_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(line.get::<Decimal, _>("original_amount"), dec!(100));
    assert_eq!(line.get::<String, _>("original_currency"), "USD");

    let determination_method = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        r#"SELECT metadata.method
        FROM (SELECT * FROM public.conversions WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) conversion
        JOIN (SELECT * FROM public.rate_evidence WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) metadata
            ON metadata.id = conversion.metadata_id
        WHERE conversion.id = $1"#,
    )))
    .bind(line.get::<i64, _>("conversion_evidence_id"))
    .fetch_one(pool)
    .await
    .unwrap();
    (line.get::<Decimal, _>("amount"), determination_method)
}

#[tokio::test]
async fn two_postings_on_one_day_can_use_different_rates() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    crate::common::configure_accounting_dates_fixture(
        &pool,
        &profile_name,
        "2026-01-01",
        "2026-12-31",
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: profile_name.clone(),
            account: "501".to_string(),
            denomination_currency: "USD".to_string(),
        },
    )
    .await
    .expect("foreign posting account must be defined through the dynamic ACCOUNT table");
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('different-rates-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'f').await;
    enter_custom_rate(
        &pool,
        &profile_name,
        date(FRIDAY),
        "USD",
        dec!(4),
        "invoice rate",
    )
    .await;

    let official = post_journal_for_actor(
        &pool,
        foreign_posting(&profile_name, "FX1", false),
        accountant_id,
    )
    .await
    .unwrap();
    let chosen = post_journal_for_actor(
        &pool,
        foreign_posting(&profile_name, "FX2", true),
        accountant_id,
    )
    .await
    .unwrap();

    // Same day, same currency, same amount: each posting got the rate it asked for.
    assert_eq!(
        posted_line(&pool, &profile_name, official.id).await,
        (dec!(50), "official".to_string())
    );
    assert_eq!(
        posted_line(&pool, &profile_name, chosen.id).await,
        (dec!(25), "saved_custom".to_string())
    );
}

#[tokio::test]
#[serial_test::serial(db)]
async fn custom_rate_usage_shows_manual_lines_only_with_journal_and_table_access() {
    use common::proto::kompress::accounting::SoftDeleteJournalLineRequest;
    use common::proto::kompress::exchange_rates::{
        CustomRateUsageState, ListCustomRateUsageRequest, exchange_rate_service_server::ExchangeRateService,
    };
    use server::auth::rbac;
    use server::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;

    let (pool, profile) = setup_profile_with_custom_rates().await;
    crate::common::configure_accounting_dates_fixture(&pool, &profile, "2026-01-01", "2026-12-31").await;
    create_account_fixture(&pool, crate::common::AccountFixture {
        profile_name: profile.clone(), account: "501".into(), denomination_currency: "USD".into(),
    }).await.unwrap();
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'f').await;
    let rate = enter_custom_rate(&pool, &profile, date(FRIDAY), "USD", dec!(4), "Manual").await;
    let actor = crate::common::data_writer(&pool, &profile).await;
    let posted = post_journal_for_actor(&pool, foreign_posting(&profile, "MANUAL", true), actor)
        .await.unwrap();
    let service = ExchangeRateServiceImpl { db_pool: pool.pool().clone() };
    let request = ListCustomRateUsageRequest {
        profile_name: profile.clone(), custom_rate_record_id: rate.inserted_id, ..Default::default()
    };
    let usage = || {
        let mut message = tonic::Request::new(request.clone());
        message.extensions_mut().insert(server::auth::jwt::Claims {
            sub: actor, exp: i64::MAX, iat: 0, epoch: 0,
        });
        message
    };
    for (object, permission, visible) in [
        (rbac::exchange_rate_object(&profile), "read", false),
        (rbac::journal_object(&profile), "read", true),
        (rbac::table_object(&profile, "journal_lines"), "deny_read", false),
    ] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('row_writer', $1, $2)")
            .bind(object).bind(permission).execute(&pool).await.unwrap();
        rbac::reload(&pool).await.unwrap();
        let page = service.list_custom_rate_usage(usage()).await.unwrap().into_inner();
        assert!(!page.has_more);
        if visible {
            let [row] = page.rows.as_slice() else { panic!("expected one manual line") };
            assert_eq!(row.table_name, "journal_lines");
            assert_eq!(row.record_id, posted.lines[0].id);
            assert_eq!(row.state(), CustomRateUsageState::ReadOnly);
            assert_eq!(row.amounts[0].amount_column, "amount");
            assert!(!row.amounts[0].refreshable);
        } else {
            assert!(page.rows.is_empty());
        }
    }
    server::modules::accounting::soft_delete_journal_line(&pool, SoftDeleteJournalLineRequest {
        profile_name: profile, journal_id: posted.id, journal_line_id: posted.lines[0].id,
    }).await.unwrap();
    let page = service.list_custom_rate_usage(crate::common::superadmin_request(request))
        .await.unwrap().into_inner();
    assert!(page.rows.is_empty());
}

#[tokio::test]
async fn posting_that_asks_for_a_missing_rate_is_refused_rather_than_repriced() {
    let (pool, profile_name) = setup_profile_with_custom_rates().await;
    crate::common::configure_accounting_dates_fixture(
        &pool,
        &profile_name,
        "2026-01-01",
        "2026-12-31",
    )
    .await;
    create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: profile_name.clone(),
            account: "501".to_string(),
            denomination_currency: "USD".to_string(),
        },
    )
    .await
    .expect("foreign posting account must exist");
    let actor = sqlx::query_scalar::<_, Uuid>("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .expect("posting actor must exist");
    import_ecb_rate(&pool, date(FRIDAY), "USD", dec!(2), 'd').await;

    let error = post_journal_for_actor(&pool, foreign_posting(&profile_name, "FX3", true), actor)
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("No custom USD rate"));
    let journal_count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*)
           FROM (SELECT * FROM public.journal_books WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}'))
           WHERE journal_name = $1"#,
        profile_name.replace('"', "\"\""),
    )))
    .bind("FX3")
    .fetch_one(&pool)
    .await
    .expect("failed posting rollback must be inspectable");
    assert_eq!(journal_count, 0);
}

#[tokio::test]
#[serial_test::serial]
async fn profit_loss_transfer_clears_and_reverses_foreign_income_at_recorded_book_value() {
    use common::proto::kompress::accounting::*;
    use common::proto::kompress::table_definition::{AddTableColumnsRequest, ColumnDefinition};
    use server::modules::accounting::{
        close_accounting_period, close_journal, configure_accounting_period,
        reopen_accounting_period,
    };
    let (pool, profile) = setup_profile_with_custom_rates().await;
    let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&pool)
        .await
        .unwrap();
    server::table_definition::add_table_columns(
        &pool,
        AddTableColumnsRequest {
            profile_name: profile.clone(),
            table_name: "chart_of_accounts".into(),
            columns: vec![ColumnDefinition {
                name: "Class".into(),
                field_type: "account_statement_class".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    for (name, class, currency) in [
        ("2112", "A", "CZK"),
        ("6042", "V", "CZK"),
        ("431", "P", "EUR"),
    ] {
        post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: "chart_of_accounts".into(),
                data: value_writes([
                    ("account".into(), string_value(name)),
                    ("Class".into(), string_value(class)),
                    ("Account currency".into(), string_value(currency)),
                ]),
            },
            &indexer,
        )
        .await
        .unwrap();
    }
    let accounts: Vec<(String, i64)> = sqlx::query_as("SELECT number, id FROM ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)")
        .bind(&profile).fetch_all(&pool).await.unwrap();
    let id = |name: &str| accounts.iter().find(|(path, _)| path == name).unwrap().1;
    for name in ["2112", "6042"] {
        post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: "fx_rules".into(),
                data: value_writes([
                    ("account".into(), crate::common::link_cell(id(name))),
                    ("mode".into(), string_value("manual")),
                ]),
            },
            &indexer,
        )
        .await
        .unwrap();
    }
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile.clone(),
            table_name: "pl_rules".into(),
            data: value_writes([(
                "result_account".into(),
                crate::common::link_cell(id("431")),
            )]),
        },
        &indexer,
    )
    .await
    .unwrap();
    enter_custom_rate(
        &pool,
        &profile,
        date((2026, 12, 29)),
        "CZK",
        dec!(25),
        "book rate",
    )
    .await;
    let annual = configure_accounting_period(
        &pool,
        ConfigureAccountingPeriodRequest {
            profile_name: profile.clone(),
            period_start: "2026-01-01".into(),
            period_type: AccountingPeriodType::Year.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let journal = post_journal_for_actor(
        &pool,
        PostJournalRequest {
            profile_name: profile.clone(),
            currency: "CZK".into(),
            journal_name: "FXSALE".into(),
            accounting_date: "2026-12-30".into(),
            lines: [
                ("2112", JournalSide::Debit),
                ("6042", JournalSide::Credit),
            ]
            .into_iter()
            .map(|(account, side)| JournalLineInput {
                account: account.into(),
                side: side.into(),
                amount: money("100", "CZK"),
                conversion_options: Some(
                    server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
                        date_rule: ExchangeRateDateRule::PreviousPublication.into(),
                        source: ExchangeRateSource::SavedCustom.into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ),
                ..Default::default()
            })
            .collect(),
            ..Default::default()
        },
        actor,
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
    reopen_accounting_period(
        &pool,
        ReopenAccountingPeriodRequest {
            period_id: annual.id,
        },
        actor,
    )
    .await
    .unwrap();
}

#[tokio::test]
#[serial_test::serial]
async fn revaluation_rules_use_shared_storage_with_profile_scoped_links_and_search() {
    use server::catalog::module_tables::table_spec::{HistoryPolicy, RowScope, RowWritePolicy};

    let (pool, first) = setup_profile_with_custom_rates().await;
    let second = format!("revaluation_{}", Uuid::new_v4().simple());
    server::table_definition::create_profile(&pool, &second, Some("EUR"))
        .await
        .unwrap();
    provision_accounting(&pool, &second).await;
    crate::common::configure_rate_sources_fixture(&pool, &second).await;
    let (indexer, _receiver) = tokio::sync::mpsc::channel::<IndexCommand>(32);
    let mut accounts = Vec::new();
    for profile in [&first, &second] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: profile.clone(),
                account: "2213".into(),
                denomination_currency: "CZK".into(),
            },
        )
        .await
        .unwrap();
        let account: i64 = sqlx::query_scalar(
            "SELECT account.id FROM ledger_accounts account JOIN schemas profile ON profile.id = account.schema_id
             WHERE profile.name = $1 AND account.number = '2213'",
        ).bind(profile).fetch_one(&pool).await.unwrap();
        accounts.push(account);
        let rule = post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: "fx_rules".into(),
                data: value_writes([
                    ("account".into(), crate::common::link_cell(account)),
                    ("mode".into(), string_value("manual")),
                ]),
            },
            &indexer,
        )
        .await
        .unwrap();
        let updated = put_table_data(
            &pool,
            PutTableDataRequest {
                profile_name: profile.clone(),
                table_name: "fx_rules".into(),
                id: rule.inserted_id,
                expected_revision: rule.row_revision,
                data: value_writes([("reason".into(), string_value("Reviewed manually"))]),
            },
            &indexer,
        )
        .await
        .unwrap();
        assert!(updated.row_revision > rule.row_revision);

        let table_id: i64 = sqlx::query_scalar(
            "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = 'fx_rules'",
        ).bind(profile).fetch_one(&pool).await.unwrap();
        let descriptor = server::table_structure::get_table_import_descriptor(
            &pool,
            common::proto::kompress::table_structure::GetTableImportDescriptorRequest {
                profile_name: profile.clone(),
                table_name: "fx_rules".into(),
            },
        )
        .await
        .unwrap();
        for (physical, logical) in [
            ("mode", "account_revaluation_mode"),
            ("policy", "account_revaluation_policy"),
            ("rate_source", "account_revaluation_source"),
            ("period", "account_revaluation_period"),
        ] {
            let column = descriptor
                .fields
                .iter()
                .find(|column| column.name == physical)
                .unwrap();
            assert_eq!(column.logical_type, logical);
        }
        let stored_types: Vec<(i64, String, String)> = sqlx::query_as(
            "SELECT id, physical_name, field_type FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
        ).bind(table_id).fetch_all(&pool).await.unwrap();
        provision_accounting(&pool, profile).await;
        let registered_types: Vec<(i64, String, String)> = sqlx::query_as(
            "SELECT id, physical_name, field_type FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
        ).bind(table_id).fetch_all(&pool).await.unwrap();
        assert_eq!(registered_types, stored_types);
        let source = server::catalog::shared::table_source::load(&*pool, table_id)
            .await
            .unwrap();
        let storage = source.storage.as_ref().unwrap();
        assert_ne!(&storage.schema, profile);
        assert_eq!(storage.relation, "fx_rules");
        assert_eq!(
            storage.row_scope,
            RowScope::Profile {
                column: "schema_id".into()
            }
        );
        assert_eq!(storage.row_writes, RowWritePolicy::Catalog);
        assert_eq!(storage.history, HistoryPolicy::ManagedVersions);
        assert_eq!(storage.links.len(), 4);
        let visible: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT account FROM {} rules WHERE NOT deleted",
            source.read_sql(),
        )))
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(visible, vec![account]);
        let queued: Vec<String> = sqlx::query_scalar(
            "SELECT profile_name FROM search_index_outbox
             WHERE table_name = 'fx_rules' AND row_id = $1",
        )
        .bind(rule.inserted_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(queued, vec![profile.clone()]);
        let local_storage: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename = 'fx_rules')",
        ).bind(profile).fetch_one(&pool).await.unwrap();
        assert!(!local_storage);
    }
    let foreign_link = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: second,
            table_name: "fx_rules".into(),
            data: value_writes([
                ("account".into(), crate::common::link_cell(accounts[0])),
                ("mode".into(), string_value("manual")),
            ]),
        },
        &indexer,
    )
    .await;
    assert!(foreign_link.is_err());
}

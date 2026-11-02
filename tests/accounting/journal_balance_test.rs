use crate::common::{
    SingleColumnAliasChange, create_account_fixture, money, provision_accounting, set_single_column_alias,
    setup_isolated_db, setup_isolated_db_with_max_connections, test_profile_name,
};
use common::proto::komp_ac::accounting::{
    CloseJournalRequest, CorrectJournalRequest, GetAccountingStatusRequest, GetJournalRequest,
    JournalLineCorrection, JournalLineInput, JournalSide, ListUnbalancedJournalsRequest,
    PostJournalRequest, ReopenJournalRequest, SearchJournalsRequest, SoftDeleteJournalLineRequest,
};
use common::proto::komp_ac::exchange_rates::{
    ExchangeRateDateRule, ExchangeRateSelection, ExchangeRateSource,
};
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, MoneyRounding, PostTableDefinitionRequest,
};
use common::proto::komp_ac::common::CurrencyConversionOptions;
use common::proto::komp_ac::tables_data::{
    GetTableDataRequest, PostTableDataRequest, PostTableDataResponse, PutTableDataRequest,
    PutTableDataResponse,
};
use common::search::JOURNAL_TABLE_NAME;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use common::proto::komp_ac::common::CellValue as Value;
use common::proto::komp_ac::common::cell_value::Kind;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use server::db::DatabaseContext;
use server::modules::accounting::post_accounting_table_data_idempotent_for_timezone;
use server::modules::accounting::{
    close_journal, correct_journal, get_accounting_status, get_journal, list_unbalanced_journals,
    post_journal, post_journal_for_actor, provision_journal_system_table, reopen_journal,
    search_journals, soft_delete_journal_line,
};
use server::search::IndexCommand;
use server::table_definition::post_table_definition;
use server::tables_data::{
    get_table_data, post_table_data, post_table_data_idempotent_for_timezone, put_table_data,
    put_table_data_for_actor_timezone,
};
use sqlx::Row;
use std::sync::Arc;
use tokio::sync::Barrier;
use tonic::Code;
use uuid::Uuid;

async fn setup_accounting_db() -> DatabaseContext {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    provision_test_accounting(&pool, &profile_name).await;
    pool
}

async fn setup_single_connection_accounting_db() -> DatabaseContext {
    let pool = setup_isolated_db_with_max_connections(1).await;
    let profile_name = test_profile_name(&pool).await;
    provision_test_accounting(&pool, &profile_name).await;
    pool
}

async fn provision_test_accounting(pool: &DatabaseContext, profile_name: &str) {
    provision_accounting(pool, profile_name).await;
    crate::common::configure_accounting_dates_fixture(
        pool,
        profile_name,
        "2026-01-01",
        "2027-12-31",
    )
    .await;
}

async fn define_accounts(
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
        .unwrap_or_else(|error| panic!("test account {account} must be defined: {error}"));
    }
}

fn money_value(value: &str) -> Value {
    server::catalog::shared::cell::Cell::Money(
        common::iso_money::money_from_decimal(common::decimal::parse_decimal_exact(value).unwrap(), "EUR").unwrap(),
    ).to_proto()
}

fn temporal_value(value: &str) -> Value {
    Value { kind: Some(Kind::Temporal(value.into())) }
}

fn text_value(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.to_string())),
    }
}

async fn import_ecb_rate(
    pool: &DatabaseContext,
    rate_date: Date,
    currency: &str,
    units_per_eur: Decimal,
) {
    let payload_hash = "a".repeat(64);
    let batch_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO rate_imports (source_id, requested_from, requested_through, endpoint)
           VALUES ('ecb', $1, $1, 'test')
           RETURNING id"#,
    )
    .bind(rate_date.to_sqlx())
    .fetch_one(pool)
    .await
    .expect("ECB import batch must be created");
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
    .expect("ECB observation must be created");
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
    .expect("ECB import batch must be completed");
}

async fn create_accounting_table(pool: &DatabaseContext, profile_name: &str, table_name: &str) {
    for account in ["311", "604"] {
        create_account_fixture(
            pool,
            crate::common::AccountFixture {
                profile_name: profile_name.to_string(),
                account: [account.to_string()].join("/"),
                denomination_currency: String::new(),
            },
        )
        .await
        .expect("test account must be created");
    }

    post_table_definition(
        pool,
        PostTableDefinitionRequest {
            global: false,
            accounting_currency: "EUR".into(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
            profile_name: profile_name.to_string(),
            table_name: table_name.to_string(),
            columns: vec![ColumnDefinition {
                linked_value: None,
                row_currency: None,
                conversion: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                rounding: MoneyRounding::None.into(),
                currency: "EUR".to_string(),
            }],
            row_display_columns: vec!["name".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("accounting table must be created");

    let generic_link_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)
           FROM table_definition_links link
           JOIN table_definitions source ON source.id = link.source_table_id
           JOIN schemas schema ON schema.id = source.schema_id
           WHERE schema.name = $1 AND source.table_name = $2"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_one(pool)
    .await
    .expect("generic link metadata must be readable");
    assert_eq!(generic_link_count, 1);

    let account_target = sqlx::query_scalar::<_, String>(
        r#"SELECT constraint_usage.table_name
           FROM information_schema.table_constraints constraint_definition
           JOIN information_schema.key_column_usage column_usage
             ON column_usage.constraint_schema = constraint_definition.constraint_schema
            AND column_usage.constraint_name = constraint_definition.constraint_name
           JOIN information_schema.constraint_column_usage constraint_usage
             ON constraint_usage.constraint_schema = constraint_definition.constraint_schema
            AND constraint_usage.constraint_name = constraint_definition.constraint_name
           WHERE constraint_definition.constraint_type = 'FOREIGN KEY'
             AND constraint_definition.table_schema = $1
             AND constraint_definition.table_name = $2
             AND column_usage.column_name = 'account_id'"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_one(pool)
    .await
    .expect("dedicated account reference must exist");
    assert_eq!(account_target, "ledger_accounts");
}

#[tokio::test]
#[serial]
async fn foreign_currency_posting_uses_its_existing_transaction_connection() {
    let pool = setup_single_connection_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "USD", &["311", "604"]).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('single-connection-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    import_ecb_rate(&pool, Date::new(2026, 8, 12).unwrap(), "USD", dec!(1.2)).await;

    let post = post_journal_for_actor(
        &pool,
        PostJournalRequest {
            profile_name,
            journal_id: None,
            currency: "USD".to_string(),
            description: "single connection regression".to_string(),
            journal_name: "FX-ONE".to_string(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: "311".to_string(),
                    amount: money("120", "USD"),
                    description: "receivable".to_string(),
                    conversion_options: Some(crate::common::official_rate_options()),
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: "604".to_string(),
                    amount: money("120", "USD"),
                    description: "revenue".to_string(),
                    conversion_options: Some(crate::common::official_rate_options()),
                },
            ],
            accounting_date: "2026-08-13".to_string(),
        },
        accountant_id,
    );
    let journal = tokio::time::timeout(std::time::Duration::from_secs(2), post)
        .await
        .expect("posting must not wait for a second pool connection")
        .expect("foreign-currency journal must post");

    assert_eq!(journal.total_debit.as_ref().unwrap().amount, "100.00");
    assert_eq!(journal.total_credit.as_ref().unwrap().amount, "100.00");
    assert_eq!(journal.balance.as_ref().unwrap().amount, "0.00");
}

#[tokio::test]
#[serial]
async fn renamed_accounting_columns_still_post_and_repost_by_physical_identity() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    create_accounting_table(&pool, &profile_name, "renamed_journal_rows").await;

    for (old_column_name, new_column_name) in [
        ("name", "document"),
        ("tax_point_date", "posted_on"),
        ("debit", "charge"),
        ("credit", "payment"),
        ("account", "ledger_account"),
    ] {
        set_single_column_alias(
            &pool,
            SingleColumnAliasChange {
                profile_name: profile_name.clone(),
                table_name: "renamed_journal_rows".to_string(),
                old_column_name: old_column_name.to_string(),
                new_column_name: new_column_name.to_string(),
            },
        )
        .await
        .expect("accounting companion aliases must be renameable");
    }

    let account_identity = sqlx::query_as::<_, (String, String, String)>(
        r#"SELECT accounting.account_physical_column,
                  account_column.physical_name,
                  account_column.display_name
           FROM table_accounting_definitions accounting
           JOIN table_definition_columns account_column
             ON account_column.table_definition_id = accounting.table_definition_id
            AND account_column.physical_name = accounting.account_physical_column
           JOIN table_definitions definition ON definition.id = accounting.table_definition_id
           JOIN schemas schema_definition ON schema_definition.id = definition.schema_id
           WHERE schema_definition.name = $1 AND definition.table_name = 'renamed_journal_rows'"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("accounting account identity must remain registered after an alias rename");
    assert_eq!(
        account_identity,
        (
            "account_id".to_string(),
            "account_id".to_string(),
            "ledger_account".to_string(),
        )
    );

    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "renamed_journal_rows".to_string(),
            data: std::collections::HashMap::from([
                ("document".to_string(), text_value("RENAMED-1")),
                ("posted_on".to_string(), temporal_value("2026-08-12")),
                ("ledger_account".to_string(), text_value("311")),
                ("charge".to_string(), money_value("12.50")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("renamed accounting columns must still post");
    let journal_id = inserted
        .module_records
        .first()
        .expect("accounting insert response must expose its posting")
        .record_id;

    let updated = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "renamed_journal_rows".to_string(),
            id: inserted.inserted_id,
            data: std::collections::HashMap::from([("charge".to_string(), money_value("15.75"))]),
            expected_revision: inserted.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect("renamed debit currency must still resolve while reposting");
    assert!(updated.row_revision > inserted.row_revision);
    assert_eq!(updated.module_records, inserted.module_records);

    let loaded = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "renamed_journal_rows".to_string(),
            id: inserted.inserted_id,
        },
    )
    .await
    .expect("renamed accounting aliases must be exposed through the generic data API");
    assert_eq!(loaded.module_records, inserted.module_records);
    assert_eq!(loaded.data["ledger_account"], "311");
    assert_eq!(loaded.data["charge"], "15.75");
    assert!(!loaded.data.contains_key("account"));
    assert!(!loaded.data.contains_key("account_id"));

    let posted = sqlx::query_as::<_, (String, String, Decimal)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT account.segment, line.side, line.amount
           FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) line
           JOIN (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) account ON account.id = line.account_ref
           JOIN (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) journal ON journal.id = line.journal_entry_id
           WHERE journal.journal_name = 'RENAMED-1' AND line.deleted = FALSE"#
    )))
    .fetch_one(&pool)
    .await
    .expect("reposted journal line must exist");
    assert_eq!(
        posted,
        ("311".to_string(), "debit".to_string(), dec!(15.75))
    );
}

#[tokio::test]
#[serial]
async fn accounts_are_created_from_segments_while_balances_remain_server_owned() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);

    let created = create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: profile_name.clone(),
            account: ["311".to_string()].join("/"),
            denomination_currency: String::new(),
        },
    )
    .await
    .expect("user must be able to create an account");

    let exposed = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "ledger_accounts".to_string(),
            id: created.id,
        },
    )
    .await
    .expect("created account must be readable through the forms data path");
    assert_eq!(exposed.data["account"], "311");

    let account = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT segment, denomination_currency, debit::TEXT, credit::TEXT, closed::TEXT, open::TEXT, total::TEXT
           FROM (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}'))
           WHERE segment = '311' AND parent_account_id IS NULL"#,
        profile_name
    )))
    .fetch_one(&pool)
    .await
    .expect("created account must be readable");
    assert_eq!(account.get::<String, _>("denomination_currency"), "EUR");
    for column in ["debit", "credit", "closed", "open", "total"] {
        assert_eq!(account.get::<String, _>(column), "0");
    }

    let error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name,
            table_name: "ledger_accounts".to_string(),
            data: std::collections::HashMap::from([("segment".to_string(), text_value("604"))]),
        },
        &indexer_tx,
    )
    .await
    .expect_err("generic table writes must not create accounts");
    assert_eq!(error.code(), Code::FailedPrecondition);
}

#[tokio::test]
#[serial]
async fn table_data_uses_account_strings_for_post_put_and_get() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    create_accounting_table(&pool, &profile_name, "account_boundary_rows").await;
    for account in ["311/10", "311/20"] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: profile_name.clone(),
                account: account.to_string(),
                denomination_currency: "EUR".to_string(),
            },
        )
        .await
        .expect("test account path must be created");
    }
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);

    let missing_account = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "account_boundary_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("UNKNOWN-ACCOUNT")),
                ("tax_point_date".to_string(), temporal_value("2026-01-01")),
                ("account".to_string(), text_value("311/30/01")),
                ("debit".to_string(), money_value("1")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect_err("POST must identify a missing account without creating it");
    assert_eq!(missing_account.code(), Code::NotFound);
    assert_eq!(
        missing_account
            .metadata()
            .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
            .unwrap(),
        common::grpc_error::ACCOUNT_NOT_FOUND_REASON,
    );
    assert_eq!(
        missing_account
            .metadata()
            .get_bin(common::grpc_error::ACCOUNT_PREFIX_METADATA_KEY)
            .unwrap()
            .to_bytes()
            .unwrap(),
        "311".as_bytes(),
    );

    let accidentally_created = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*) FROM (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}')) WHERE segment IN ('30', '01')"#,
        profile_name,
    )))
    .fetch_one(&pool)
    .await
    .expect("account table must remain readable");
    assert_eq!(accidentally_created, 0);

    let missing_error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "account_boundary_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("MISSING-ACCOUNT")),
                ("tax_point_date".to_string(), temporal_value("2026-01-01")),
                ("debit".to_string(), money_value("1")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect_err("POST must require an account");
    assert_eq!(missing_error.code(), Code::InvalidArgument);

    let null_error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "account_boundary_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("NULL-ACCOUNT")),
                ("tax_point_date".to_string(), temporal_value("2026-01-01")),
                (
                    "account".to_string(),
                    Value {
                        kind: Some(Kind::Empty(common::proto::komp_ac::common::Empty {})),
                    },
                ),
                ("debit".to_string(), money_value("1")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect_err("POST must reject a null account");
    assert_eq!(null_error.code(), Code::InvalidArgument);

    let inserted = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "account_boundary_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("ACC-BOUND")),
                ("tax_point_date".to_string(), temporal_value("2026-01-01")),
                ("account".to_string(), text_value("311/10")),
                ("debit".to_string(), money_value("10")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("POST must resolve an account string");

    let posted = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "account_boundary_rows".to_string(),
            id: inserted.inserted_id,
        },
    )
    .await
    .expect("GET must reconstruct the posted account string");
    assert_eq!(posted.data["account"], "311/10");
    assert!(!posted.data.contains_key("account_id"));

    let null_update_error = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "account_boundary_rows".to_string(),
            id: inserted.inserted_id,
            data: std::collections::HashMap::from([(
                "account".to_string(),
                Value {
                    kind: Some(Kind::Empty(common::proto::komp_ac::common::Empty {})),
                },
            )]),
            expected_revision: inserted.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect_err("PUT must reject a null account");
    assert_eq!(null_update_error.code(), Code::InvalidArgument);

    let updated = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "account_boundary_rows".to_string(),
            id: inserted.inserted_id,
            data: std::collections::HashMap::from([("account".to_string(), text_value("311/20"))]),
            expected_revision: inserted.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect("PUT must resolve the replacement account string");

    let loaded = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name,
            table_name: "account_boundary_rows".to_string(),
            id: inserted.inserted_id,
        },
    )
    .await
    .expect("GET must reconstruct the updated account string");
    assert_eq!(loaded.data["account"], "311/20");
    assert!(!loaded.data.contains_key("account_id"));
    assert_eq!(
        loaded.data["row_revision"],
        updated.row_revision.to_string()
    );
}

#[tokio::test]
#[serial]
async fn foreign_account_posting_projects_accounting_and_denomination_balances() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('foreign-account-posting-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let account = create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: profile_name.clone(),
            account: ["221".to_string(), "CZK".to_string()].join("/"),
            denomination_currency: "CZK".to_string(),
        },
    )
    .await
    .expect("CZK-denominated account must be created");
    assert_eq!(account.denomination_currency, "CZK");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
            profile_name: profile_name.clone(),
            table_name: "czk_bank_rows".to_string(),
            columns: vec![ColumnDefinition {
                linked_value: None,
                row_currency: None,
                conversion: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                rounding: MoneyRounding::None.into(),
                currency: "CZK".to_string(),
            }],
            row_display_columns: vec!["name".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("CZK accounting source table must be created");

    let rate_date = Date::new(2026, 7, 3).expect("valid Friday");
    import_ecb_rate(&pool, rate_date, "CZK", dec!(25)).await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    post_accounting_table_data_idempotent_for_timezone(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "czk_bank_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("CZKREC")),
                ("tax_point_date".to_string(), temporal_value("2026-07-06")),
                ("account".to_string(), text_value(&account.account)),
                ("debit".to_string(), crate::common::money_cell("2500", "CZK")),
            ]),
        },
        server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
            date_rule: ExchangeRateDateRule::PreviousPublication as i32,
            source: ExchangeRateSource::Official as i32,
            specific_rate_date: None,
            manual_foreign_units: None,
            reason: String::new(),
            rate_source_id: None,
        })
        .unwrap(),
        accountant_id,
        Uuid::new_v4(),
        &indexer_tx,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .expect("CZK source amount must be converted and posted");

    let journal_line = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT journal.currency, line.amount, line.original_amount,
                  line.original_currency, metadata.basis_date AS conversion_basis_date,
                  metadata.rate_date, metadata.source_units AS foreign_units,
                  history_table.table_name AS conversion_table
           FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) line
           JOIN (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) journal
             ON journal.id = line.journal_entry_id
           JOIN (SELECT * FROM public.conversions WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) evidence
             ON evidence.id = line.conversion_evidence_id
           JOIN (SELECT * FROM public.rate_evidence WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) metadata
             ON metadata.id = evidence.metadata_id
           JOIN table_definitions history_table
             ON history_table.id = line.conversion_table_definition_id
           WHERE journal.journal_name = 'CZKREC'"#
    )))
    .fetch_one(&pool)
    .await
    .expect("converted journal line and evidence must exist");
    assert_eq!(journal_line.get::<String, _>("currency"), "EUR");
    assert_eq!(
        journal_line.get::<String, _>("conversion_table"),
        "conversions"
    );
    assert_eq!(journal_line.get::<Decimal, _>("amount"), dec!(100));
    assert_eq!(
        journal_line.get::<Decimal, _>("original_amount"),
        dec!(2500)
    );
    assert_eq!(journal_line.get::<String, _>("original_currency"), "CZK");
    assert_eq!(
        journal_line
            .get::<jiff_sqlx::Date, _>("conversion_basis_date")
            .to_jiff(),
        jiff::civil::date(2026, 7, 6)
    );
    assert_eq!(
        journal_line.get::<jiff_sqlx::Date, _>("rate_date").to_jiff(),
        jiff::civil::date(2026, 7, 3)
    );
    assert_eq!(journal_line.get::<Decimal, _>("foreign_units"), dec!(25));

    post_accounting_table_data_idempotent_for_timezone(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "czk_bank_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("CZKREC2")),
                ("tax_point_date".to_string(), temporal_value("2026-07-06")),
                ("account".to_string(), text_value(&account.account)),
                ("debit".to_string(), crate::common::money_cell("2500", "CZK")),
            ]),
        },
        server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
            date_rule: ExchangeRateDateRule::PreviousPublication as i32,
            source: ExchangeRateSource::Official as i32,
            specific_rate_date: None,
            manual_foreign_units: None,
            reason: String::new(),
            rate_source_id: None,
        })
        .unwrap(),
        accountant_id,
        Uuid::new_v4(),
        &indexer_tx,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .expect("second CZK source amount must update both account balances");

    let projections = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT segment, denomination_currency, debit, subaccount_debit,
                  denomination_balance
           FROM (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}'))
           WHERE segment IN ('221', 'CZK')
           ORDER BY parent_account_id NULLS FIRST"#
    )))
    .fetch_all(&pool)
    .await
    .expect("account projections must exist");
    assert_eq!(projections.len(), 2);
    assert_eq!(projections[0].get::<String, _>("segment"), "221");
    assert_eq!(
        projections[0].get::<String, _>("denomination_currency"),
        "EUR"
    );
    assert_eq!(projections[0].get::<Decimal, _>("debit"), dec!(200));
    assert_eq!(
        projections[0].get::<Decimal, _>("subaccount_debit"),
        dec!(200)
    );
    assert_eq!(
        projections[0].get::<Decimal, _>("denomination_balance"),
        Decimal::ZERO
    );
    assert_eq!(projections[1].get::<String, _>("segment"), "CZK");
    assert_eq!(
        projections[1].get::<String, _>("denomination_currency"),
        "CZK"
    );
    assert_eq!(projections[1].get::<Decimal, _>("debit"), dec!(200));
    assert_eq!(
        projections[1].get::<Decimal, _>("subaccount_debit"),
        Decimal::ZERO
    );
    assert_eq!(
        projections[1].get::<Decimal, _>("denomination_balance"),
        dec!(5000)
    );
}

#[tokio::test]
#[serial]
async fn automatic_accounting_posting_accepts_audited_manual_rate_selection() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    let account = create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: profile_name.clone(),
            account: "221/CZK".to_string(),
            denomination_currency: "CZK".to_string(),
        },
    )
    .await
    .expect("CZK account must be created");
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
            profile_name: profile_name.clone(),
            table_name: "manual_rate_rows".to_string(),
            columns: vec![ColumnDefinition {
                linked_value: None,
                row_currency: None,
                conversion: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                rounding: MoneyRounding::None.into(),
                currency: "CZK".to_string(),
            }],
            row_display_columns: vec!["name".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("accounting source table must be created");
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('automatic-fx-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    let inserted = post_accounting_table_data_idempotent_for_timezone(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "manual_rate_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("MANUALFX")),
                ("tax_point_date".to_string(), temporal_value("2026-08-13")),
                ("account".to_string(), text_value(&account.account)),
                ("debit".to_string(), crate::common::money_cell("2500", "CZK")),
            ]),
        },
        server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
            date_rule: ExchangeRateDateRule::SpecificPublicationDate as i32,
            source: ExchangeRateSource::Manual as i32,
            specific_rate_date: Some("2026-08-12".to_string()),
            manual_foreign_units: Some("25".to_string()),
            reason: "Rate stated on the accounting document".to_string(),
            rate_source_id: None,
        })
        .unwrap(),
        accountant_id,
        Uuid::new_v4(),
        &indexer_tx,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .expect("automatic posting must accept an explicit manual rate");
    assert!(inserted.inserted_id > 0);

    let evidence =
        sqlx::query_as::<_, (Decimal, String, String, Uuid)>(sqlx::AssertSqlSafe(format!(
            r#"SELECT line.amount, metadata.method,
                      metadata.reason, evidence.selected_by_user_id::UUID
               FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) line
               JOIN (SELECT * FROM public.conversions WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) evidence
                 ON evidence.id = line.conversion_evidence_id
               JOIN (SELECT * FROM public.rate_evidence WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) metadata
                 ON metadata.id = evidence.metadata_id
               WHERE line.source_record_id = $1"#
        )))
        .bind(inserted.inserted_id)
        .fetch_one(&pool)
        .await
        .expect("automatic posting evidence must exist");
    assert_eq!(evidence.0, dec!(100));
    assert_eq!(evidence.1, "manual");
    assert_eq!(evidence.2, "Rate stated on the accounting document");
    assert_eq!(evidence.3, accountant_id);
}

struct RateFixture {
    pool: DatabaseContext,
    profile_name: String,
    account: String,
    actor: Uuid,
}

const RATE_TABLE: &str = "rate_choice_rows";

async fn rate_fixture() -> RateFixture {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    let account = create_account_fixture(
        &pool,
        crate::common::AccountFixture {
            profile_name: profile_name.clone(),
            account: "221/CZK".to_string(),
            denomination_currency: "CZK".to_string(),
        },
    )
    .await
    .expect("CZK account must be created")
    .account;
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
            profile_name: profile_name.clone(),
            table_name: RATE_TABLE.to_string(),
            columns: vec![ColumnDefinition {
                linked_value: None,
                row_currency: None,
                conversion: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                rounding: MoneyRounding::None.into(),
                currency: "CZK".to_string(),
            }],
            row_display_columns: vec!["name".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("accounting source table must be created");
    let actor = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('rate-choice-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    import_ecb_rate(&pool, Date::new(2026, 8, 12).unwrap(), "CZK", dec!(50)).await;
    RateFixture {
        pool,
        profile_name,
        account,
        actor,
    }
}

impl RateFixture {
    fn row(&self) -> PostTableDataRequest {
        PostTableDataRequest {
            profile_name: self.profile_name.clone(),
            table_name: RATE_TABLE.to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("RATE")),
                ("tax_point_date".to_string(), temporal_value("2026-08-13")),
                ("account".to_string(), text_value(&self.account)),
                ("debit".to_string(), crate::common::money_cell("2500", "CZK")),
            ]),
        }
    }

    async fn post(
        &self,
        options: Option<CurrencyConversionOptions>,
        key: Uuid,
    ) -> Result<PostTableDataResponse, tonic::Status> {
        let (indexer, _receiver) = tokio::sync::mpsc::channel::<IndexCommand>(8);
        match options {
            Some(options) => {
                post_accounting_table_data_idempotent_for_timezone(
                    &self.pool, self.row(), options, self.actor, key, &indexer,
                    "Europe/Bratislava", Some("SK"),
                )
                .await
            }
            None => {
                post_table_data_idempotent_for_timezone(
                    &self.pool, self.row(), self.actor, key, &indexer,
                    "Europe/Bratislava", Some("SK"),
                )
                .await
            }
        }
    }

    async fn resave(
        &self,
        id: i64,
        revision: i64,
        date: &str,
    ) -> Result<PutTableDataResponse, tonic::Status> {
        let (indexer, _receiver) = tokio::sync::mpsc::channel::<IndexCommand>(8);
        put_table_data_for_actor_timezone(
            &self.pool,
            PutTableDataRequest {
                profile_name: self.profile_name.clone(),
                table_name: RATE_TABLE.to_string(),
                id,
                data: std::collections::HashMap::from([(
                    "tax_point_date".to_string(),
                    temporal_value(date),
                )]),
                expected_revision: revision,
            },
            self.actor,
            &indexer,
            "Europe/Bratislava",
            Some("SK"),
        )
        .await
    }

    async fn posted_amount(&self, id: i64) -> (Decimal, String) {
        sqlx::query_as::<_, (Decimal, String)>(
            r#"SELECT line.amount, metadata.method
               FROM public.journal_lines line
               JOIN public.conversions conversion ON conversion.id = line.conversion_evidence_id
               JOIN public.rate_evidence metadata ON metadata.id = conversion.metadata_id
               WHERE line.source_record_id = $1 AND line.deleted = FALSE
                 AND line.schema_id = (SELECT id FROM schemas WHERE name = $2)
               LIMIT 1"#,
        )
        .bind(id)
        .bind(&self.profile_name)
        .fetch_one(&self.pool)
        .await
        .expect("the posted line must exist")
    }

}

fn manual_rate_options() -> CurrencyConversionOptions {
    server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
        date_rule: ExchangeRateDateRule::SpecificPublicationDate as i32,
        source: ExchangeRateSource::Manual as i32,
        specific_rate_date: Some("2026-08-12".to_string()),
        manual_foreign_units: Some("25".to_string()),
        reason: "Rate stated on the accounting document".to_string(),
        rate_source_id: None,
    })
    .unwrap()
}

fn error_reason(status: &tonic::Status) -> &str {
    status
        .metadata()
        .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
}

#[tokio::test]
#[serial]
async fn resaving_without_a_choice_keeps_the_manual_rate() {
    let fixture = rate_fixture().await;
    let posted = fixture
        .post(Some(manual_rate_options()), Uuid::new_v4())
        .await
        .expect("manual rate must post");
    assert_eq!(
        fixture.posted_amount(posted.inserted_id).await,
        (dec!(100), "manual".to_string())
    );
    fixture
        .resave(posted.inserted_id, posted.row_revision, "2026-08-14")
        .await
        .expect("a manual rate must survive a re-save");
    assert_eq!(
        fixture.posted_amount(posted.inserted_id).await,
        (dec!(100), "manual".to_string())
    );
}

#[tokio::test]
#[serial]
async fn a_saved_rate_is_not_reused_for_another_currency() {
    let fixture = rate_fixture().await;
    let usd_account = create_account_fixture(
        &fixture.pool,
        crate::common::AccountFixture {
            profile_name: fixture.profile_name.clone(),
            account: "221/USD".to_string(),
            denomination_currency: "USD".to_string(),
        },
    )
    .await
    .expect("USD account must be created")
    .account;
    let posted = fixture
        .post(Some(manual_rate_options()), Uuid::new_v4())
        .await
        .expect("manual rate must post");
    let (indexer, _receiver) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    let rejected = put_table_data_for_actor_timezone(
        &fixture.pool,
        PutTableDataRequest {
            profile_name: fixture.profile_name.clone(),
            table_name: RATE_TABLE.to_string(),
            id: posted.inserted_id,
            data: std::collections::HashMap::from([
                ("account".to_string(), text_value(&usd_account)),
                ("debit".to_string(), crate::common::money_cell("1000", "USD")),
            ]),
            expected_revision: posted.row_revision,
        },
        fixture.actor,
        &indexer,
        "Europe/Bratislava",
        Some("SK"),
    )
    .await
    .expect_err("the CZK rate says nothing about USD");
    assert_eq!(
        error_reason(&rejected),
        common::grpc_error::RATE_SELECTION_REQUIRED_REASON
    );
    assert_eq!(
        fixture.posted_amount(posted.inserted_id).await,
        (dec!(100), "manual".to_string())
    );
}

#[tokio::test]
#[serial]
async fn a_foreign_save_that_names_no_rate_is_refused() {
    let fixture = rate_fixture().await;
    let rejected = fixture.post(None, Uuid::new_v4()).await.unwrap_err();
    assert_eq!(rejected.code(), Code::FailedPrecondition);
    assert_eq!(
        error_reason(&rejected),
        common::grpc_error::RATE_SELECTION_REQUIRED_REASON
    );
    let posted = fixture
        .post(Some(manual_rate_options()), Uuid::new_v4())
        .await
        .expect("a named rate must post");
    assert_eq!(
        fixture.posted_amount(posted.inserted_id).await,
        (dec!(100), "manual".to_string())
    );
}

#[tokio::test]
#[serial]
async fn source_update_cannot_implicitly_reopen_a_closed_journal() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    for account in ["311", "604"] {
        create_account_fixture(
            &pool,
            crate::common::AccountFixture {
                profile_name: profile_name.clone(),
                account: account.to_string(),
                denomination_currency: "EUR".to_string(),
            },
        )
        .await
        .expect("test account must be created");
    }
    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            accounting_currency: "EUR".to_string(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
            profile_name: profile_name.clone(),
            table_name: "closed_source_rows".to_string(),
            columns: vec![ColumnDefinition {
                linked_value: None,
                row_currency: None,
                conversion: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                name: "accounting".to_string(),
                field_type: "accounting".to_string(),
                rounding: MoneyRounding::None.into(),
                currency: "EUR".to_string(),
            }],
            row_display_columns: vec!["name".to_string()],
            ..Default::default()
        },
    )
    .await
    .expect("accounting source table must be created");
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    let debit = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "closed_source_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("CLOSEDROW")),
                ("tax_point_date".to_string(), temporal_value("2026-08-13")),
                ("account".to_string(), text_value("311")),
                ("debit".to_string(), money_value("10")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("debit source row must post");
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "closed_source_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("CLOSEDROW")),
                ("tax_point_date".to_string(), temporal_value("2026-08-13")),
                ("account".to_string(), text_value("604")),
                ("credit".to_string(), money_value("10")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("credit source row must post");
    let journal_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) WHERE journal_name = 'CLOSEDROW'"#
    )))
    .fetch_one(&pool)
    .await
    .expect("source journal must exist");
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('closed-source-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("accountant must be created");
    close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id,
        },
        accountant_id,
    )
    .await
    .expect("balanced source journal must close");

    let error = put_table_data(
        &pool,
        PutTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "closed_source_rows".to_string(),
            id: debit.inserted_id,
            data: std::collections::HashMap::from([("debit".to_string(), money_value("11"))]),
            expected_revision: debit.row_revision,
        },
        &indexer_tx,
    )
    .await
    .expect_err("a table update must not reopen a closed journal");
    assert_eq!(error.code(), Code::FailedPrecondition);

    let stored = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "closed_source_rows".to_string(),
            id: debit.inserted_id,
        },
    )
    .await
    .expect("rolled-back source row must remain readable");
    assert_eq!(stored.data["debit"], "10.00");
    assert_eq!(stored.data["row_revision"], debit.row_revision.to_string());
    let remains_closed = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        r#"SELECT closed_at IS NOT NULL FROM (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) WHERE id = $1"#
    )))
    .bind(journal_id)
    .fetch_one(&pool)
    .await
    .expect("journal state must remain readable");
    assert!(remains_closed);
}

#[tokio::test]
#[serial]
async fn account_catalog_provisions_books_before_accounting_uses_them() {
    let pool = setup_isolated_db().await;
    let profile_name = format!("fresh_{}", Uuid::new_v4().simple());
    crate::common::enable_profile_modules(&pool, &profile_name, &["accounting", "exchange_rates"])
        .await;

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            accounting_currency: "EUR".into(),
            rate_source_id: "ecb".to_string(),
            foreign_currencies: vec!["CZK".to_string(), "USD".to_string()],
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
            columns: vec![ColumnDefinition {
                name: "code".into(),
                field_type: "account".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["code".into()],
            ..Default::default()
        },
    )
    .await
    .expect("the account catalogue must provision the profile's books");

    post_table_definition(
        &pool,
        PostTableDefinitionRequest {
            global: false,
            profile_name: profile_name.clone(),
            table_name: "journal_rows".into(),
            columns: vec![ColumnDefinition {
                linked_value: None,
                row_currency: None,
                conversion: None,
                required: false,
                quantity_ledger: false,
                boolean_ledger: 0,
                name: "accounting".into(),
                field_type: "accounting".into(),
                rounding: MoneyRounding::None.into(),
                currency: "EUR".to_string(),
            }],
            row_display_columns: vec!["name".into()],
            ..Default::default()
        },
    )
    .await
    .expect("accounting must reuse the account catalogue's books");

    for required_table in [
        "general_ledger",
        "journal_lines",
        "ledger_accounts",
        "chart_of_accounts",
        "journal_rows",
    ] {
        let exists = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (
                   SELECT 1
                   FROM table_definitions definition
                   JOIN schemas schema ON schema.id = definition.schema_id
                   WHERE schema.name = $1 AND definition.table_name = $2
               )"#,
        )
        .bind(&profile_name)
        .bind(required_table)
        .fetch_one(&pool)
        .await
        .expect("profile metadata must be readable");
        assert!(exists, "{required_table} must be provisioned");
    }

    let generic_link_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)
           FROM table_definition_links link
           JOIN table_definitions source ON source.id = link.source_table_id
           JOIN schemas schema ON schema.id = source.schema_id
           WHERE schema.name = $1 AND source.table_name = 'journal_rows'"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("generic links must be readable");
    assert_eq!(generic_link_count, 1);

    let account_target = sqlx::query_scalar::<_, String>(
        r#"SELECT constraint_usage.table_name
           FROM information_schema.table_constraints constraint_definition
           JOIN information_schema.key_column_usage column_usage
             ON column_usage.constraint_schema = constraint_definition.constraint_schema
            AND column_usage.constraint_name = constraint_definition.constraint_name
           JOIN information_schema.constraint_column_usage constraint_usage
             ON constraint_usage.constraint_schema = constraint_definition.constraint_schema
            AND constraint_usage.constraint_name = constraint_definition.constraint_name
           WHERE constraint_definition.constraint_type = 'FOREIGN KEY'
             AND constraint_definition.table_schema = $1
             AND constraint_definition.table_name = 'journal_rows'
             AND column_usage.column_name = 'account_id'"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("hardwired account reference must exist");
    assert_eq!(account_target, "ledger_accounts");

    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "chart_of_accounts".into(),
            data: std::collections::HashMap::from([("code".into(), text_value("311"))]),
            ..Default::default()
        },
        &indexer_tx,
    )
    .await
    .expect("account must be created");
    crate::common::configure_accounting_dates_fixture(
        &pool,
        &profile_name,
        "2026-01-01",
        "2026-12-31",
    )
    .await;
    let source_row = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "journal_rows".into(),
            data: std::collections::HashMap::from([
                ("name".into(), text_value("OPENING")),
                ("tax_point_date".into(), temporal_value("2026-01-01")),
                ("account".into(), text_value("311")),
                ("debit".into(), money_value("10")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect("hardwired account selection must post");

    let loaded_source = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "journal_rows".into(),
            id: source_row.inserted_id,
        },
    )
    .await
    .expect("accounting row must load through the forms data path");
    assert_eq!(loaded_source.data["account"], "311");
    assert_eq!(loaded_source.data["tax_point_date"], "2026-01-01");

    let posted_line = sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT account.segment, period.period_start::TEXT
               FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}')) line
               JOIN (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}')) account ON account.id = line.account_ref
               JOIN (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}')) journal ON journal.id = line.journal_entry_id
               JOIN periods period ON period.id = journal.accounting_period_id
               WHERE journal.journal_name = 'OPENING'"#,
        profile_name, profile_name, profile_name
    )))
    .fetch_one(&pool)
    .await
    .expect("automatic journal line must exist");
    assert_eq!(posted_line.0, "311");
    assert_eq!(posted_line.1, "2026-01-01");
}

#[tokio::test]
#[serial]
async fn accounting_table_rows_create_one_line_and_finished_journal_is_immutable() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    create_accounting_table(&pool, &profile_name, "journal_rows").await;
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);

    let missing_date_error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "journal_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("MISSING-DATE")),
                ("account".to_string(), text_value("311")),
                ("debit".to_string(), money_value("120.00")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect_err("tax point date must be required");
    assert_eq!(missing_date_error.code(), Code::InvalidArgument);

    let invalid_date_error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name: profile_name.clone(),
            table_name: "journal_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("INVALID-DATE")),
                ("tax_point_date".to_string(), temporal_value("2026-02-30")),
                ("account".to_string(), text_value("311")),
                ("debit".to_string(), money_value("120.00")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect_err("tax point date must be a valid Jiff date");
    assert_eq!(invalid_date_error.code(), Code::InvalidArgument);

    for (account, side) in [("311", "debit"), ("604", "credit")] {
        post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile_name.clone(),
                table_name: "journal_rows".to_string(),
                data: std::collections::HashMap::from([
                    ("name".to_string(), text_value("INV2026001")),
                    ("tax_point_date".to_string(), temporal_value("2026-01-15")),
                    ("account".to_string(), text_value(account)),
                    (side.to_string(), money_value("120.00")),
                ]),
            },
            &indexer_tx,
        )
        .await
        .expect("accounting row must create one journal line");
    }

    let (journal_id, accounting_period_id) =
        sqlx::query_as::<_, (i64, i64)>(sqlx::AssertSqlSafe(format!(
            r#"SELECT id, accounting_period_id FROM (SELECT * FROM public.general_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}')) WHERE journal_name = $1"#,
            profile_name
        )))
        .bind("INV2026001")
        .fetch_one(&pool)
        .await
        .expect("journal must exist");
    assert!(accounting_period_id > 0);
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('automatic-accounting-closer', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("closing accountant must be created");
    let journal = close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id,
        },
        accountant_id,
    )
    .await
    .expect("balanced journal must finish");
    assert!(journal.closed);
    assert_eq!(journal.lines.len(), 2);
    assert_eq!(journal.lines[0].account, "311");
    assert_eq!(journal.lines[1].account, "604");

    let error = post_table_data(
        &pool,
        PostTableDataRequest {
            profile_name,
            table_name: "journal_rows".to_string(),
            data: std::collections::HashMap::from([
                ("name".to_string(), text_value("INV2026001")),
                ("tax_point_date".to_string(), temporal_value("2026-01-15")),
                ("account".to_string(), text_value("604")),
                ("credit".to_string(), money_value("1.00")),
            ]),
        },
        &indexer_tx,
    )
    .await
    .expect_err("finished journal must reject new table lines");
    assert_eq!(error.code(), Code::FailedPrecondition);
}

#[tokio::test]
#[serial]
async fn accounting_money_columns_are_unconstrained_numeric() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    let physical = sqlx::query_as::<_, (String, String, String, Option<i32>, Option<i32>)>(
        r#"SELECT table_name, column_name, data_type, numeric_precision, numeric_scale
           FROM information_schema.columns
           WHERE table_schema = $1
             AND (table_name, column_name) IN (
                 ('general_ledger', 'total_debit'),
                 ('general_ledger', 'total_credit'),
                 ('general_ledger', 'balance'),
                 ('journal_lines', 'amount')
             )
           ORDER BY table_name, column_name"#,
    )
    .bind("public")
    .fetch_all(&pool)
    .await
    .expect("accounting money column types must be inspectable");

    assert_eq!(physical.len(), 4);
    assert!(physical.iter().all(|(_, _, data_type, precision, scale)| {
        data_type == "numeric" && precision.is_none() && scale.is_none()
    }));

    let metadata = sqlx::query_scalar::<_, String>(
        r#"SELECT column_meta.field_type
           FROM table_definition_columns column_meta
           JOIN table_definitions table_meta
             ON table_meta.id = column_meta.table_definition_id
           JOIN schemas schema_meta ON schema_meta.id = table_meta.schema_id
           WHERE schema_meta.name = $1
             AND (
                 (table_meta.table_name = 'general_ledger'
                     AND column_meta.display_name IN ('total_debit', 'total_credit', 'balance'))
                 OR
                 (table_meta.table_name = 'journal_lines'
                     AND column_meta.display_name = 'amount')
             )
           ORDER BY table_meta.table_name, column_meta.display_name"#,
    )
    .bind(&profile_name)
    .fetch_all(&pool)
    .await
    .expect("accounting money metadata must be readable");

    assert_eq!(metadata, vec!["numeric"; 4]);
}

#[tokio::test]
#[serial]
async fn postgres_numeric_round_trips_the_supported_decimal_domain() {
    let pool = setup_isolated_db().await;
    for amount in [
        Decimal::ZERO,
        Decimal::ONE,
        Decimal::NEGATIVE_ONE,
        dec!(0.0000000000000000000000000001),
        dec!(1234567890.123456789012345678),
        Decimal::MAX,
        Decimal::MIN,
    ] {
        let decoded = sqlx::query_scalar::<_, Decimal>("SELECT $1::NUMERIC")
            .bind(amount)
            .fetch_one(&pool)
            .await
            .expect("a Rust Decimal must round-trip through PostgreSQL NUMERIC");
        assert_eq!(decoded, amount);
    }
}

#[tokio::test]
#[serial]
async fn postgres_numeric_outside_decimal_domain_fails_decoding() {
    let pool = setup_isolated_db().await;
    for value in [
        "100000000000000000000000000000000000000000000000000",
        "0.00000000000000000000000000001",
        "NaN",
        "Infinity",
        "-Infinity",
    ] {
        let result = sqlx::query_scalar::<_, Decimal>("SELECT $1::NUMERIC")
            .bind(value)
            .fetch_one(&pool)
            .await;
        assert!(result.is_err(), "unexpectedly decoded {value}");
    }
}

fn profile_table(profile_name: &str, table_name: &str) -> String {
    if table_name == "quantity_ledger" {
        return format!(
            "(SELECT * FROM quantity_ledger WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}'))",
            profile_name.replace('\'', "''")
        );
    }
    if matches!(
        table_name,
        "general_ledger" | "journal_lines" | "ledger_accounts"
    ) {
        return format!(r#"public."{table_name}""#);
    }
    format!(r#""{profile_name}"."{table_name}""#)
}

#[tokio::test]
#[serial]
async fn journals_are_registered_read_only_system_tables() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311"]).await;
    let table_kind = sqlx::query_scalar::<_, String>(
        r#"SELECT td.table_kind
           FROM table_definitions td
           JOIN schemas schema_meta ON schema_meta.id = td.schema_id
           WHERE schema_meta.name = $1 AND td.table_name = 'general_ledger'"#,
    )
    .bind(test_profile_name(&pool).await)
    .fetch_one(&pool)
    .await
    .expect("journal system-table metadata must exist");
    assert_ne!(table_kind, "dynamic");

    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_name: "SYSTEM0001".to_string(),
            accounting_date: "2026-08-13".into(),
            currency: "EUR".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string()].join("/"),
                amount: money("1", "EUR"),
                description: String::new(),
                conversion_options: None,
            }],
            ..Default::default()
        },
    )
    .await
    .expect("journal must be created through the accounting API");

    let row = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: test_profile_name(&pool).await,
            table_name: "general_ledger".to_string(),
            id: journal.id,
        },
    )
    .await
    .expect("journal must be readable through the generic table API");
    assert_eq!(row.row_display_columns, ["journal_name"]);
    assert_eq!(row.row_display_values, ["SYSTEM0001"]);

    let line = get_table_data(
        &pool,
        GetTableDataRequest {
            profile_name: test_profile_name(&pool).await,
            table_name: "journal_lines".to_string(),
            id: journal.lines[0].id,
        },
    )
    .await
    .expect("journal line must be readable through the generic table API");
    assert_eq!(
        line.row_display_columns,
        ["journal_entry_id", "line_number"]
    );
    assert_eq!(line.data["Account path"], "311");
    assert!(!line.data.contains_key("account_id"));

    let stored_account = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_ref AS account_id, account.segment
           FROM (SELECT * FROM public.journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}')) line
           JOIN (SELECT * FROM public.ledger_accounts WHERE schema_id = (SELECT id FROM schemas WHERE name = '{}')) account ON account.id = line.account_ref
           WHERE line.id = $1"#,
        test_profile_name(&pool).await,
        test_profile_name(&pool).await,
    )))
    .bind(journal.lines[0].id)
    .fetch_one(&pool)
    .await
    .expect("journal account must remain a physical foreign key");
    assert!(stored_account.0 > 0);
    assert_eq!(stored_account.1, "311");

    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(1);
    for table_name in ["general_ledger", "journal_lines"] {
        let error = post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: test_profile_name(&pool).await,
                table_name: table_name.to_string(),
                ..Default::default()
            },
            &indexer_tx,
        )
        .await
        .expect_err("generic writes to managed accounting tables must be rejected");
        assert_eq!(error.code(), Code::FailedPrecondition);
    }
}

#[tokio::test]
#[serial]
async fn robust_accounting_storage_is_isolated_per_profile() {
    let pool = setup_accounting_db().await;
    let first_profile = test_profile_name(&pool).await;
    let second_profile = format!("{first_profile}_second");
    provision_test_accounting(&pool, &second_profile).await;
    define_accounts(&pool, &first_profile, "EUR", &["311"]).await;
    define_accounts(&pool, &second_profile, "EUR", &["311"]).await;

    let first = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: first_profile.clone(),
            journal_name: "FIRST00001".to_string(),
            accounting_date: "2026-08-13".into(),
            currency: "EUR".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string()].join("/"),
                amount: money("1", "EUR"),
                description: String::new(),
                conversion_options: None,
            }],
            ..Default::default()
        },
    )
    .await
    .expect("first profile journal must be created");
    let second = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: second_profile.clone(),
            journal_name: "SECOND0001".to_string(),
            accounting_date: "2026-08-13".into(),
            currency: "EUR".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string()].join("/"),
                amount: money("1", "EUR"),
                description: String::new(),
                conversion_options: None,
            }],
            ..Default::default()
        },
    )
    .await
    .expect("second profile journal must be created");

    assert_ne!(first.id, second.id);
    let first_results = search_journals(
        &pool,
        SearchJournalsRequest {
            profile_name: first_profile,
            ..Default::default()
        },
    )
    .await
    .expect("first profile journal search must succeed");
    let second_results = search_journals(
        &pool,
        SearchJournalsRequest {
            profile_name: second_profile,
            ..Default::default()
        },
    )
    .await
    .expect("second profile journal search must succeed");

    assert_eq!(first_results.journals.len(), 1);
    assert_eq!(first_results.journals[0].journal_name, "FIRST00001");
    assert_eq!(second_results.journals.len(), 1);
    assert_eq!(second_results.journals[0].journal_name, "SECOND0001");
}

async fn assert_journal_totals(
    pool: &DatabaseContext,
    journal_id: i64,
    total_debit: &str,
    total_credit: &str,
    balance: &str,
    active_line_count: i64,
) {
    let profile_name = test_profile_name(pool).await;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT total_debit::TEXT AS total_debit,
                  total_credit::TEXT AS total_credit,
                  balance::TEXT AS balance,
                  active_line_count
           FROM {}
           WHERE id = $1"#,
        profile_table(&profile_name, "general_ledger")
    )))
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
async fn robust_rust_totals_follow_supported_journal_line_transitions() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311", "604", "343"]).await;
    let created = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Invoice FV-2026-001".to_string(),
            journal_name: "Sales 2026".to_string(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: ["311".to_string()].join("/"),
                    amount: money("120", "EUR"),
                    description: "Receivable".to_string(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: ["604".to_string()].join("/"),
                    amount: money("100", "EUR"),
                    description: "Revenue".to_string(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: ["343".to_string()].join("/"),
                    amount: money("20", "EUR"),
                    description: "VAT".to_string(),
                    conversion_options: None,
                },
            ],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect("Rust posting must create the journal and calculate its totals");
    assert_journal_totals(&pool, created.id, "120", "120", "0", 3).await;

    soft_delete_journal_line(
        &pool,
        SoftDeleteJournalLineRequest {
            profile_name: profile_name.clone(),
            journal_id: created.id,
            journal_line_id: created.lines[2].id,
        },
    )
    .await
    .expect("Rust soft deletion must recalculate journal totals");
    assert_journal_totals(&pool, created.id, "120", "100", "-20", 2).await;

    let journal_lines = profile_table(&profile_name, "journal_lines");
    let deleted_line_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {journal_lines} WHERE id = $1"
    )))
    .bind(created.lines[2].id)
    .fetch_one(&pool)
    .await
    .expect("the managed-table revision trigger must revise a soft-deleted journal line");
    assert_eq!(deleted_line_revision, 2);

    let general_ledger = profile_table(&profile_name, "general_ledger");
    let ledger_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {general_ledger} WHERE id = $1"
    )))
    .bind(created.id)
    .fetch_one(&pool)
    .await
    .expect("the managed-table revision trigger must revise refreshed journal totals");
    assert!(ledger_revision > 1);

    let status = get_accounting_status(
        &pool,
        GetAccountingStatusRequest {
            profile_name: profile_name.clone(),
        },
    )
    .await
    .expect("accounting status must load from materialized totals");
    assert!(!status.all_journals_balanced);
    assert_eq!(status.journal_count, 1);
    assert_eq!(status.balanced_journal_count, 0);
    assert_eq!(status.unbalanced_journal_count, 1);

    let response = list_unbalanced_journals(
        &pool,
        ListUnbalancedJournalsRequest {
            profile_name: profile_name.clone(),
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
    assert_eq!(summary.journal_id, created.id);
    assert_eq!(summary.journal_name, "Sales 2026");
    assert_eq!(summary.total_debit.as_ref().unwrap().amount, "120.00");
    assert_eq!(summary.total_credit.as_ref().unwrap().amount, "100.00");
    assert_eq!(summary.balance.as_ref().unwrap().amount, "-20.00");
    assert_eq!(
        JournalSide::try_from(summary.missing_side).unwrap(),
        JournalSide::Credit
    );
    assert_eq!(summary.missing_amount.as_ref().unwrap().amount, "20.00");
    assert_eq!(summary.active_line_count, 2);

    post_journal(
        &pool,
        PostJournalRequest {
            profile_name,
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![JournalLineInput {
                side: JournalSide::Credit.into(),
                account: ["343".to_string()].join("/"),
                amount: money("20", "EUR"),
                description: "Replacement VAT line".to_string(),
                conversion_options: None,
            }],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect("Rust append must recalculate totals after a soft deletion");
    assert_journal_totals(&pool, created.id, "120", "120", "0", 3).await;

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn post_journal_creates_with_lines_and_appends_atomically() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311", "604", "343"]).await;
    let created = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Invoice FV-2026-001".to_string(),
            journal_name: "Sales 2026".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string()].join("/"),
                amount: money("120", "EUR"),
                description: "Receivable".to_string(),
                conversion_options: None,
            }],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect("posting without journal_id must create the journal and first line");
    assert_eq!(created.total_debit.as_ref().unwrap().amount, "120.00");
    assert_eq!(created.journal_name, "Sales 2026");
    assert_eq!(created.total_credit.as_ref().unwrap().amount, "0.00");
    assert_eq!(created.balance.as_ref().unwrap().amount, "-120.00");
    assert_eq!(created.lines.len(), 1);

    let indexing_job = sqlx::query(
        r#"SELECT table_name, row_id, operation
           FROM search_index_outbox
           WHERE table_name = $1 AND row_id = $2"#,
    )
    .bind(JOURNAL_TABLE_NAME)
    .bind(created.id)
    .fetch_one(&pool)
    .await
    .expect("journal creation must enqueue durable Tantivy indexing");
    assert_eq!(
        indexing_job.get::<String, _>("table_name"),
        JOURNAL_TABLE_NAME
    );
    assert_eq!(indexing_job.get::<i64, _>("row_id"), created.id);
    assert_eq!(indexing_job.get::<String, _>("operation"), "upsert");

    let search = search_journals(
        &pool,
        SearchJournalsRequest {
            profile_name: test_profile_name(&pool).await,
            name_query: "sales".to_string(),
            page_size: 50,
            page_token: String::new(),
            ..Default::default()
        },
    )
    .await
    .expect("journal names must be searchable case-insensitively");
    assert_eq!(search.total_count, 1);
    assert_eq!(search.journals.len(), 1);
    assert_eq!(search.journals[0].journal_id, created.id);
    assert_eq!(search.journals[0].journal_name, "Sales 2026");

    let duplicate_name = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: None,
            currency: "EUR".to_string(),
            description: String::new(),
            journal_name: "Sales 2026".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string()].join("/"),
                amount: money("1", "EUR"),
                description: String::new(),
                conversion_options: None,
            }],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect_err("journal names must be unique within a profile");
    assert_eq!(duplicate_name.code(), Code::AlreadyExists);

    let appended = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: ["604".to_string()].join("/"),
                    amount: money("100", "EUR"),
                    description: "Revenue".to_string(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: ["343".to_string()].join("/"),
                    amount: money("20", "EUR"),
                    description: "VAT".to_string(),
                    conversion_options: None,
                },
            ],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect("posting with journal_id must append every line");
    assert_eq!(appended.id, created.id);
    assert_eq!(appended.total_debit.as_ref().unwrap().amount, "120.00");
    assert_eq!(appended.total_credit.as_ref().unwrap().amount, "120.00");
    assert_eq!(appended.balance.as_ref().unwrap().amount, "0.00");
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
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: ["311".to_string()].join("/"),
                    amount: money("10", "EUR"),
                    description: String::new(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: ["604".to_string()].join("/"),
                    amount: money("not-a-number", "EUR"),
                    description: String::new(),
                    conversion_options: None,
                },
            ],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect_err("one invalid line must reject the complete append");
    assert_eq!(invalid_batch.code(), Code::InvalidArgument);
    assert_journal_totals(&pool, created.id, "120", "120", "0", 3).await;

    let missing_journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(i64::MAX),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string()].join("/"),
                amount: money("1", "EUR"),
                description: String::new(),
                conversion_options: None,
            }],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect_err("an unknown supplied journal_id must never create a journal");
    assert_eq!(missing_journal.code(), Code::NotFound);

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn balanced_journal_closes_only_on_request_and_can_reopen() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311", "604"]).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('journal-close-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("closing accountant must be created");
    let created = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: None,
            currency: "EUR".to_string(),
            description: "Invoice FV-2026-LOCK".to_string(),
            journal_name: "Close test".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string()].join("/"),
                amount: money("120", "EUR"),
                description: "Receivable".to_string(),
                conversion_options: None,
            }],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect("journal must be created open");
    assert!(!created.closed);
    assert!(created.closed_at.is_empty());
    assert!(created.closed_by_user_id.is_empty());

    let unbalanced_close = close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: created.id,
        },
        accountant_id,
    )
    .await
    .expect_err("an unbalanced journal must not be closable");
    assert_eq!(unbalanced_close.code(), Code::FailedPrecondition);

    let balanced = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![JournalLineInput {
                side: JournalSide::Credit.into(),
                account: ["604".to_string()].join("/"),
                amount: money("120", "EUR"),
                description: "Revenue".to_string(),
                conversion_options: None,
            }],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect("journal must be balanceable while open");
    assert_eq!(balanced.balance.as_ref().unwrap().amount, "0.00");
    assert!(
        !balanced.closed,
        "becoming balanced must never close automatically"
    );

    let closed = close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: created.id,
        },
        accountant_id,
    )
    .await
    .expect("balanced journal must close on explicit request");
    assert!(closed.closed);
    assert!(!closed.closed_at.is_empty());
    assert_eq!(closed.closed_by_user_id, accountant_id.to_string());

    let closed_again = close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: created.id,
        },
        accountant_id,
    )
    .await
    .expect("closing an already closed journal must be idempotent");
    assert_eq!(closed_again.closed_at, closed.closed_at);
    assert_eq!(closed_again.closed_by_user_id, closed.closed_by_user_id);

    let append_error = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: Some(created.id),
            currency: String::new(),
            description: String::new(),
            journal_name: String::new(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string()].join("/"),
                amount: money("1", "EUR"),
                description: String::new(),
                conversion_options: None,
            }],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect_err("manual posting must not append to a closed journal");
    assert_eq!(append_error.code(), Code::FailedPrecondition);

    let soft_delete_error = soft_delete_journal_line(
        &pool,
        SoftDeleteJournalLineRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: created.id,
            journal_line_id: closed.lines[0].id,
        },
    )
    .await
    .expect_err("closed journal line must not be soft-deleted");
    assert_eq!(soft_delete_error.code(), Code::FailedPrecondition);

    let journal_lines = profile_table(&test_profile_name(&pool).await, "journal_lines");
    let direct_line_error = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE {journal_lines}
           SET amount = amount + 1
           WHERE id = $1"#
    )))
    .bind(closed.lines[0].id)
    .execute(&pool)
    .await
    .expect_err("database must reject direct closed-line mutation");
    let direct_line_code = direct_line_error
        .as_database_error()
        .and_then(|error| error.code())
        .map(|code| code.into_owned());
    assert_eq!(direct_line_code.as_deref(), Some("55000"));

    for (statement, row_id) in [
        (
            format!("DELETE FROM {journal_lines} WHERE id = $1"),
            closed.lines[0].id,
        ),
        (
            format!(
                "UPDATE {} SET description = 'tampered' WHERE id = $1",
                profile_table(&profile_name, "general_ledger")
            ),
            created.id,
        ),
        (
            format!(
                "DELETE FROM {} WHERE id = $1",
                profile_table(&profile_name, "general_ledger")
            ),
            created.id,
        ),
    ] {
        let error = sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(row_id)
            .execute(&pool)
            .await
            .expect_err("closed journal history must reject direct mutation and deletion");
        let code = error
            .as_database_error()
            .and_then(|error| error.code())
            .map(|code| code.into_owned());
        assert_eq!(code.as_deref(), Some("55000"));
    }

    let reopened = reopen_journal(
        &pool,
        ReopenJournalRequest {
            profile_name: test_profile_name(&pool).await,
            journal_id: created.id,
        },
    )
    .await
    .expect("a closed journal in an open period must reopen");
    assert!(!reopened.closed);
    assert!(reopened.closed_at.is_empty());
    assert!(reopened.closed_by_user_id.is_empty());

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn account_projection_tracks_open_and_closed_money_through_quantity_ledger() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311", "604"]).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('account-projection-closer', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("closing accountant must be created");
    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: String::new(),
            journal_name: "Projection".to_string(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: ["311".to_string()].join("/"),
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
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect("balanced journal must post");

    let receivable = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT debit::TEXT, credit::TEXT, closed::TEXT, open::TEXT, total::TEXT
           FROM {}
           WHERE segment = '311' AND parent_account_id IS NULL AND denomination_currency = 'EUR'"#,
        profile_table(&profile_name, "ledger_accounts")
    )))
    .fetch_one(&pool)
    .await
    .expect("open receivable projection must exist");
    assert_eq!(receivable.get::<String, _>(0), "120");
    assert_eq!(receivable.get::<String, _>(1), "0");
    assert_eq!(receivable.get::<String, _>(2), "0");
    assert_eq!(receivable.get::<String, _>(3), "120");
    assert_eq!(receivable.get::<String, _>(4), "120");

    let revenue = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT debit::TEXT, credit::TEXT, closed::TEXT, open::TEXT, total::TEXT
           FROM {}
           WHERE segment = '604' AND parent_account_id IS NULL AND denomination_currency = 'EUR'"#,
        profile_table(&profile_name, "ledger_accounts")
    )))
    .fetch_one(&pool)
    .await
    .expect("open revenue projection must exist");
    assert_eq!(revenue.get::<String, _>(0), "0");
    assert_eq!(revenue.get::<String, _>(1), "120");
    assert_eq!(revenue.get::<String, _>(2), "0");
    assert_eq!(revenue.get::<String, _>(3), "-120");
    assert_eq!(revenue.get::<String, _>(4), "-120");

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

    let states = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT segment, closed::TEXT, open::TEXT, total::TEXT
           FROM {}
           ORDER BY segment"#,
        profile_table(&profile_name, "ledger_accounts")
    )))
    .fetch_all(&pool)
    .await
    .expect("closed account projections must be readable");
    assert_eq!(states[0].get::<String, _>("segment"), "311");
    assert_eq!(states[0].get::<String, _>("closed"), "120");
    assert_eq!(states[0].get::<String, _>("open"), "0");
    assert_eq!(states[0].get::<String, _>("total"), "120");
    assert_eq!(states[1].get::<String, _>("segment"), "604");
    assert_eq!(states[1].get::<String, _>("closed"), "-120");
    assert_eq!(states[1].get::<String, _>("open"), "0");
    assert_eq!(states[1].get::<String, _>("total"), "-120");

    let quantity_entries = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT COUNT(*)::BIGINT
           FROM {}
           WHERE name LIKE 'accounts:%'"#,
        profile_table(&profile_name, "quantity_ledger")
    )))
    .fetch_one(&pool)
    .await
    .expect("account quantity history must be readable");
    assert_eq!(quantity_entries, 12);

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn analytic_account_projection_rolls_up_to_its_synthetic_account() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311", "311/105/11", "604"]).await;

    post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: String::new(),
            journal_name: "Analytic".to_string(),
            lines: vec![
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: ["311".to_string(), "105".to_string(), "11".to_string()].join("/"),
                    amount: money("120", "EUR"),
                    description: String::new(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: ["311".to_string()].join("/"),
                    amount: money("50", "EUR"),
                    description: String::new(),
                    conversion_options: None,
                },
                JournalLineInput {
                    side: JournalSide::Credit.into(),
                    account: ["604".to_string()].join("/"),
                    amount: money("170", "EUR"),
                    description: String::new(),
                    conversion_options: None,
                },
            ],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect("journal using an analytic account must post");

    let accounts = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, segment, parent_account_id, full_path,
                  debit::TEXT, credit::TEXT,
                  subaccount_debit::TEXT, subaccount_credit::TEXT,
                  total::TEXT
           FROM {}
           WHERE segment IN ('311', '105', '11')
           ORDER BY id"#,
        profile_table(&profile_name, "ledger_accounts")
    )))
    .fetch_all(&pool)
    .await
    .expect("analytic and synthetic account projections must be readable");

    assert_eq!(accounts.len(), 3);
    assert_eq!(accounts[0].get::<String, _>("full_path"), "311");
    assert_eq!(accounts[1].get::<String, _>("full_path"), "311/105");
    assert_eq!(accounts[2].get::<String, _>("full_path"), "311/105/11");
    assert_eq!(accounts[0].get::<String, _>("segment"), "311");
    assert_eq!(accounts[0].get::<Option<i64>, _>("parent_account_id"), None);
    assert_eq!(accounts[1].get::<String, _>("segment"), "105");
    assert_eq!(
        accounts[1].get::<Option<i64>, _>("parent_account_id"),
        Some(accounts[0].get::<i64, _>("id"))
    );
    assert_eq!(accounts[2].get::<String, _>("segment"), "11");
    assert_eq!(
        accounts[2].get::<Option<i64>, _>("parent_account_id"),
        Some(accounts[1].get::<i64, _>("id"))
    );
    assert_eq!(accounts[0].get::<String, _>("debit"), "170");
    assert_eq!(accounts[0].get::<String, _>("subaccount_debit"), "120");
    assert_eq!(accounts[0].get::<String, _>("total"), "170");
    assert_eq!(accounts[1].get::<String, _>("debit"), "120");
    assert_eq!(accounts[1].get::<String, _>("subaccount_debit"), "120");
    assert_eq!(accounts[1].get::<String, _>("total"), "120");
    assert_eq!(accounts[2].get::<String, _>("debit"), "120");
    assert_eq!(accounts[2].get::<String, _>("subaccount_debit"), "0");
    assert_eq!(accounts[2].get::<String, _>("total"), "120");
    for (index, account) in accounts.iter().enumerate() {
        assert_eq!(account.get::<String, _>("credit"), "0");
        assert_eq!(account.get::<String, _>("subaccount_credit"), "0");
        let account_id = account.get::<i64, _>("id");
        let quantity_entries = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            r#"SELECT COUNT(*)::BIGINT
               FROM {}
               WHERE name IN ($1, $2, $3, $4)"#,
            profile_table(&profile_name, "quantity_ledger")
        )))
        .bind(format!("accounts:{account_id}:debit"))
        .bind(format!("accounts:{account_id}:open"))
        .bind(format!("accounts:{account_id}:total"))
        .bind(format!("accounts:{account_id}:subaccount_debit"))
        .fetch_one(&pool)
        .await
        .expect("each account level must have its own quantity movements");
        assert_eq!(quantity_entries, if index == 2 { 3 } else { 4 });
    }

    pool.close().await;
}

#[tokio::test]
#[serial]
async fn robust_close_recalculates_totals_from_actual_active_lines() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311"]).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('journal-recalculation-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("closing accountant must be created");
    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: String::new(),
            journal_name: "TOTALS0001".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: ["311".to_string()].join("/"),
                amount: money("10", "EUR"),
                description: String::new(),
                conversion_options: None,
            }],
            accounting_date: "2026-08-13".into(),
        },
    )
    .await
    .expect("journal must be created");

    let general_ledger = profile_table(&profile_name, "general_ledger");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE {general_ledger}
           SET total_debit = 0, total_credit = 0, active_line_count = 0
           WHERE id = $1"#
    )))
    .bind(journal.id)
    .execute(&pool)
    .await
    .expect("test must be able to simulate stale open totals");

    let error = close_journal(
        &pool,
        CloseJournalRequest {
            profile_name,
            journal_id: journal.id,
        },
        accountant_id,
    )
    .await
    .expect_err("closing must use recalculated line totals, not stale cached totals");
    assert_eq!(error.code(), Code::FailedPrecondition);
    let remains_open = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        "SELECT closed_at IS NULL FROM {} WHERE id = $1",
        profile_table(&test_profile_name(&pool).await, "general_ledger")
    )))
    .bind(journal.id)
    .fetch_one(&pool)
    .await
    .expect("journal close state must be readable");
    assert!(remains_open);
}

#[tokio::test]
#[serial]
async fn robust_accounting_audit_tables_reject_truncate() {
    let pool = setup_accounting_db().await;

    let profile_name = test_profile_name(&pool).await;
    for statement in [
        format!(
            "TRUNCATE TABLE {} CASCADE",
            profile_table(&profile_name, "journal_lines")
        ),
        format!(
            "TRUNCATE TABLE {} CASCADE",
            profile_table(&profile_name, "general_ledger")
        ),
    ] {
        let error = sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&pool)
            .await
            .expect_err("accounting audit tables must reject truncation");
        let code = error
            .as_database_error()
            .and_then(|database_error| database_error.code())
            .map(|code| code.into_owned());
        assert_eq!(code.as_deref(), Some("55000"));
    }
}

#[tokio::test]
#[serial]
async fn robust_rust_journal_system_provisioning_is_idempotent() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_one(&pool)
        .await
        .expect("isolated profile must exist");
    let columns_sql = r#"
        SELECT definition.id, definition.table_name, column_definition.id,
               column_definition.physical_name, column_definition.field_type
        FROM table_definition_columns column_definition
        JOIN table_definitions definition
            ON definition.id = column_definition.table_definition_id
        WHERE definition.schema_id = $1
            AND definition.table_name IN ('general_ledger', 'journal_lines')
        ORDER BY definition.table_name, column_definition.id
    "#;
    let columns_before = sqlx::query_as::<_, (i64, String, i64, String, String)>(columns_sql)
        .bind(schema_id)
        .fetch_all(&pool)
        .await
        .expect("journal columns must be readable before repeated provisioning");
    let mut tx = pool
        .begin()
        .await
        .expect("provisioning transaction must start");
    provision_journal_system_table(&mut tx, schema_id, &profile_name, Some("EUR"))
        .await
        .expect("first repeated provisioning must succeed");
    provision_journal_system_table(&mut tx, schema_id, &profile_name, Some("EUR"))
        .await
        .expect("second repeated provisioning must succeed");
    tx.commit().await.expect("provisioning must commit");

    let columns_after = sqlx::query_as::<_, (i64, String, i64, String, String)>(columns_sql)
        .bind(schema_id)
        .fetch_all(&pool)
        .await
        .expect("journal columns must be readable after repeated provisioning");
    assert_eq!(columns_after, columns_before);

    let definition_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)::BIGINT
           FROM table_definitions
           WHERE schema_id = $1 AND table_name IN ('general_ledger', 'journal_lines')"#,
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .expect("journal metadata count must be readable");
    let column_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)::BIGINT
           FROM table_definition_columns column_definition
           JOIN table_definitions definition
             ON definition.id = column_definition.table_definition_id
           WHERE definition.schema_id = $1
             AND definition.table_name IN ('general_ledger', 'journal_lines')"#,
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .expect("journal column count must be readable");
    assert_eq!(definition_count, 2);
    assert_eq!(column_count, 27);

    let validation_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)::BIGINT
           FROM table_validation_rules validation
           JOIN table_definitions definition ON definition.id = validation.table_def_id
           WHERE definition.schema_id = $1
             AND definition.table_name IN ('general_ledger', 'journal_lines')"#,
    )
    .bind(schema_id)
    .fetch_one(&pool)
    .await
    .expect("managed accounting validation defaults must be readable");
    assert_eq!(validation_count, 0);

    let revision_trigger_count = sqlx::query_scalar::<_, i64>(
        r#"SELECT COUNT(*)::BIGINT
           FROM pg_trigger trigger_meta
           JOIN pg_class relation ON relation.oid = trigger_meta.tgrelid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           WHERE namespace.nspname = $1
             AND relation.relname IN ('general_ledger', 'journal_lines')
             AND trigger_meta.tgname IN ('general_ledger_bump_revision', 'journal_lines_bump_revision')
             AND NOT trigger_meta.tgisinternal"#,
    )
    .bind("public")
    .fetch_one(&pool)
    .await
    .expect("managed accounting revision triggers must be inspectable");
    assert_eq!(revision_trigger_count, 2);
}

#[tokio::test]
#[serial]
async fn closed_journal_correction_atomically_supersedes_both_lines_and_keeps_evidence() {
    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "USD", &["311", "604"]).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ('fx-correction-accountant', 'accountant', 'Europe/Bratislava', 'SK')
           RETURNING id"#,
    )
    .fetch_one(&pool)
    .await
    .expect("correcting accountant must be created");

    let manual_selection = |rate: &str, reason: &str| {
        server::modules::exchange_rates::conversion_options(ExchangeRateSelection {
            date_rule: ExchangeRateDateRule::SpecificPublicationDate as i32,
            source: ExchangeRateSource::Manual as i32,
            specific_rate_date: Some("2026-08-12".to_string()),
            manual_foreign_units: Some(rate.to_string()),
            reason: reason.to_string(),
            rate_source_id: None,
        })
        .unwrap()
    };
    let input_line =
        |side: JournalSide, account: &str, rate: &str, reason: &str| JournalLineInput {
            side: side as i32,
            account: account.to_string(),
            amount: money("100", "USD"),
            description: "foreign invoice".to_string(),
            conversion_options: Some(manual_selection(rate, reason)),
        };

    let created = post_journal_for_actor(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_name: "FXCORR".to_string(),
            currency: "USD".to_string(),
            description: "foreign invoice correction".to_string(),
            accounting_date: "2026-08-13".to_string(),
            lines: vec![
                input_line(JournalSide::Debit, "311", "2", "initial document"),
                input_line(JournalSide::Credit, "604", "2", "initial document"),
            ],
            journal_id: None,
        },
        accountant_id,
    )
    .await
    .expect("manual-rate journal must be posted");
    assert_eq!(created.balance.as_ref().unwrap().amount, "0.00");
    assert!(created.lines.iter().all(|line| line.amount.as_ref().unwrap().amount == "50.00"));

    let closed = close_journal(
        &pool,
        CloseJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: created.id,
        },
        accountant_id,
    )
    .await
    .expect("balanced journal must close");
    let original_ids = closed.lines.iter().map(|line| line.id).collect::<Vec<_>>();

    let unbalanced_error = correct_journal(
        &pool,
        CorrectJournalRequest {
            tax_point_date: "2026-08-13".into(),
            profile_name: profile_name.clone(),
            journal_id: created.id,
            corrections: vec![JournalLineCorrection {
                journal_line_id: original_ids[0],
                replacement: Some(input_line(
                    JournalSide::Debit,
                    "311",
                    "4",
                    "incomplete correction",
                )),
                currency: "USD".to_string(),
                correction_reason: "Only one side supplied".to_string(),
            }],
        },
        accountant_id,
    )
    .await
    .expect_err("a partial closed-journal correction must roll back");
    assert_eq!(unbalanced_error.code(), Code::FailedPrecondition);
    let after_failed_correction = get_journal(
        &pool,
        GetJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: created.id,
            include_deleted: true,
        },
    )
    .await
    .expect("journal must remain readable after a rolled-back correction");
    assert!(after_failed_correction.closed);
    assert_eq!(after_failed_correction.lines.len(), 2);
    assert!(
        after_failed_correction
            .lines
            .iter()
            .all(|line| !line.deleted)
    );

    let corrected = correct_journal(
        &pool,
        CorrectJournalRequest {
            tax_point_date: "2026-08-13".into(),
            profile_name: profile_name.clone(),
            journal_id: created.id,
            corrections: vec![
                JournalLineCorrection {
                    journal_line_id: original_ids[0],
                    replacement: Some(input_line(
                        JournalSide::Debit,
                        "311",
                        "4",
                        "corrected source document",
                    )),
                    currency: "USD".to_string(),
                    correction_reason: "Wrong rate copied from source document".to_string(),
                },
                JournalLineCorrection {
                    journal_line_id: original_ids[1],
                    replacement: Some(input_line(
                        JournalSide::Credit,
                        "604",
                        "4",
                        "corrected source document",
                    )),
                    currency: "USD".to_string(),
                    correction_reason: "Wrong rate copied from source document".to_string(),
                },
            ],
        },
        accountant_id,
    )
    .await
    .expect("balanced multi-line correction must commit and close again");
    assert!(corrected.closed);
    assert_eq!(corrected.balance.as_ref().unwrap().amount, "0.00");
    assert!(corrected.lines.iter().all(|line| line.amount.as_ref().unwrap().amount == "25.00"));
    assert!(corrected.lines.iter().all(|line| {
        original_ids.contains(&line.supersedes_line_id)
            && line.correction_reason == "Wrong rate copied from source document"
            && line.corrected_by_user_id == accountant_id.to_string()
            && line.original.as_ref().is_some_and(|value| value.amount == "100.00" && value.currency == "USD")
            && line.conversion_evidence_id > 0
    }));

    let audit = get_journal(
        &pool,
        GetJournalRequest {
            profile_name,
            journal_id: created.id,
            include_deleted: true,
        },
    )
    .await
    .expect("correction audit history must be readable");
    assert_eq!(audit.lines.len(), 4);
    assert_eq!(audit.lines.iter().filter(|line| line.deleted).count(), 2);

    let profile_name = test_profile_name(&pool).await;
    let evidence = sqlx::query_as::<_, (String, Uuid)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT metadata.reason, evidence.selected_by_user_id::UUID
        FROM (SELECT * FROM public.conversions WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) evidence
        JOIN (SELECT * FROM public.rate_evidence WHERE schema_id = (SELECT id FROM schemas WHERE name = '{profile_name}')) metadata
            ON metadata.id = evidence.metadata_id
        WHERE evidence.id = $1"#,
    )))
    .bind(corrected.lines[0].conversion_evidence_id)
    .fetch_one(&pool)
    .await
    .expect("corrected conversion evidence must exist");
    assert_eq!(evidence.0, "corrected source document");
    assert_eq!(evidence.1, accountant_id);

    let correction_id = sqlx::query_scalar::<_, i64>(
        r#"SELECT id FROM journal_line_corrections
           WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)
           ORDER BY id LIMIT 1"#,
    )
    .bind(test_profile_name(&pool).await)
    .fetch_one(&pool)
    .await
    .expect("correction audit record must exist");
    for statement in [
        "UPDATE journal_line_corrections SET reason = 'tampered' WHERE id = $1",
        "DELETE FROM journal_line_corrections WHERE id = $1",
    ] {
        let error = sqlx::query(statement)
            .bind(correction_id)
            .execute(&pool)
            .await
            .expect_err("journal correction audit records must be append-only");
        let code = error
            .as_database_error()
            .and_then(|error| error.code())
            .map(|code| code.into_owned());
        assert_eq!(code.as_deref(), Some("55000"));
    }

    let retained_reason = sqlx::query_scalar::<_, String>(
        "SELECT reason FROM journal_line_corrections WHERE id = $1",
    )
    .bind(correction_id)
    .fetch_one(&pool)
    .await
    .expect("rejected mutations must leave the correction audit record intact");
    assert_eq!(retained_reason, "Wrong rate copied from source document");
}

#[tokio::test]
#[serial]
async fn concurrent_journal_appends_receive_unique_contiguous_line_numbers() {
    const APPENDS: usize = 12;

    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311", "604"]).await;
    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "concurrent append ordering".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: "311".to_string(),
                amount: money(&APPENDS.to_string(), "EUR"),
                description: "opening debit".to_string(),
                conversion_options: None,
            }],
            journal_name: "CONAPPEND".to_string(),
            accounting_date: "2027-01-15".to_string(),
        },
    )
    .await
    .expect("journal must be created");
    let journal_id = journal.id;
    let barrier = Arc::new(Barrier::new(APPENDS));
    let mut tasks = Vec::with_capacity(APPENDS);
    for index in 0..APPENDS {
        let pool = pool.clone();
        let profile_name = profile_name.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            post_journal(
                &pool,
                PostJournalRequest {
                    profile_name,
                    journal_id: Some(journal_id),
                    currency: String::new(),
                    description: String::new(),
                    lines: vec![JournalLineInput {
                        side: JournalSide::Credit.into(),
                        account: "604".to_string(),
                        amount: money("1", "EUR"),
                        description: format!("concurrent credit {index}"),
                        conversion_options: None,
                    }],
                    journal_name: String::new(),
                    accounting_date: "2027-01-15".into(),
                },
            )
            .await
        }));
    }
    for task in tasks {
        task.await
            .expect("append task must not panic")
            .expect("every serialized append must succeed");
    }

    let stored = get_journal(
        &pool,
        GetJournalRequest {
            profile_name,
            journal_id,
            include_deleted: false,
        },
    )
    .await
    .expect("concurrently appended journal must load");
    assert_eq!(stored.total_debit.as_ref().unwrap().amount, format!("{APPENDS}.00"));
    assert_eq!(stored.total_credit.as_ref().unwrap().amount, format!("{APPENDS}.00"));
    assert_eq!(stored.balance.as_ref().unwrap().amount, "0.00");
    assert_eq!(stored.lines.len(), APPENDS + 1);
    assert_eq!(
        stored
            .lines
            .iter()
            .map(|line| line.line_number)
            .collect::<Vec<_>>(),
        (1..=i32::try_from(APPENDS + 1).unwrap()).collect::<Vec<_>>()
    );
}

#[tokio::test]
#[serial]
async fn concurrent_corrections_of_one_line_have_exactly_one_winner() {
    const CORRECTORS: usize = 8;

    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311"]).await;
    let accountant_id = sqlx::query_scalar::<_, Uuid>(
        r#"INSERT INTO users (username, role, timezone, phone_country)
           VALUES ($1, 'accountant', 'Europe/Bratislava', 'SK') RETURNING id"#,
    )
    .bind(format!("concurrent-corrector-{}", Uuid::new_v4()))
    .fetch_one(&pool)
    .await
    .expect("correcting accountant must exist");
    let journal = post_journal(
        &pool,
        PostJournalRequest {
            profile_name: profile_name.clone(),
            journal_id: None,
            currency: "EUR".to_string(),
            description: "correction race".to_string(),
            lines: vec![JournalLineInput {
                side: JournalSide::Debit.into(),
                account: "311".to_string(),
                amount: money("1", "EUR"),
                description: "original".to_string(),
                conversion_options: None,
            }],
            journal_name: "CORR-RACE".to_string(),
            accounting_date: "2027-01-15".to_string(),
        },
    )
    .await
    .expect("journal must be created");
    let journal_id = journal.id;
    let original_line_id = journal.lines[0].id;
    let barrier = Arc::new(Barrier::new(CORRECTORS));
    let mut tasks = Vec::with_capacity(CORRECTORS);
    for index in 0..CORRECTORS {
        let pool = pool.clone();
        let profile_name = profile_name.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            correct_journal(
                &pool,
                CorrectJournalRequest {
                    tax_point_date: "2027-01-15".into(),
                    profile_name,
                    journal_id,
                    corrections: vec![JournalLineCorrection {
                        journal_line_id: original_line_id,
                        replacement: Some(JournalLineInput {
                            side: JournalSide::Debit.into(),
                            account: "311".to_string(),
                            amount: money(&(index + 2).to_string(), "EUR"),
                            description: format!("replacement {index}"),
                            conversion_options: None,
                        }),
                        currency: "EUR".to_string(),
                        correction_reason: format!("concurrent correction {index}"),
                    }],
                },
                accountant_id,
            )
            .await
        }));
    }

    let mut successes = 0;
    let mut rejected = 0;
    for task in tasks {
        match task.await.expect("correction task must not panic") {
            Ok(_) => successes += 1,
            Err(error) => {
                assert_eq!(error.code(), Code::NotFound);
                rejected += 1;
            }
        }
    }
    assert_eq!(successes, 1);
    assert_eq!(rejected, CORRECTORS - 1);

    let audit = get_journal(
        &pool,
        GetJournalRequest {
            profile_name: profile_name.clone(),
            journal_id,
            include_deleted: true,
        },
    )
    .await
    .expect("correction audit must load");
    assert_eq!(audit.lines.len(), 2);
    assert_eq!(audit.lines.iter().filter(|line| line.deleted).count(), 1);
    let active = audit
        .lines
        .iter()
        .find(|line| !line.deleted)
        .expect("one replacement must remain active");
    assert_eq!(active.supersedes_line_id, original_line_id);

    let repeated = correct_journal(
        &pool,
        CorrectJournalRequest {
            tax_point_date: "2027-01-15".into(),
            profile_name,
            journal_id,
            corrections: vec![JournalLineCorrection {
                journal_line_id: original_line_id,
                replacement: Some(JournalLineInput {
                    side: JournalSide::Debit.into(),
                    account: "311".to_string(),
                    amount: money("99", "EUR"),
                    description: "must not be inserted".to_string(),
                    conversion_options: None,
                }),
                currency: "EUR".to_string(),
                correction_reason: "already superseded".to_string(),
            }],
        },
        accountant_id,
    )
    .await
    .expect_err("an already superseded line must not be corrected again");
    assert_eq!(repeated.code(), Code::NotFound);
}

#[tokio::test]
#[serial]
async fn search_outbox_insert_failure_rolls_back_the_complete_journal() {
    async fn posting_snapshot(pool: &DatabaseContext, profile_name: &str) -> serde_json::Value {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"SELECT jsonb_build_object(
                   'journals', (SELECT jsonb_agg(to_jsonb(journal) ORDER BY journal.id)
                       FROM public.general_ledger journal WHERE journal.schema_id = profile.id),
                   'lines', (SELECT jsonb_agg(to_jsonb(line) ORDER BY line.id)
                       FROM public.journal_lines line WHERE line.schema_id = profile.id),
                   'accounts', (SELECT jsonb_agg(to_jsonb(account) ORDER BY account.id)
                       FROM public.ledger_accounts account WHERE account.schema_id = profile.id),
                   'quantities', (SELECT jsonb_agg(to_jsonb(quantity) ORDER BY quantity.id)
                       FROM {} quantity),
                   'outbox', (SELECT jsonb_agg(to_jsonb(job) ORDER BY job.id)
                       FROM search_index_outbox job WHERE job.profile_name = profile.name)
               ) FROM schemas profile WHERE profile.name = $1"#,
            profile_table(profile_name, "quantity_ledger"),
        )))
        .bind(profile_name)
        .fetch_one(pool)
        .await
        .expect("journal posting state must be readable")
    }

    let pool = setup_accounting_db().await;
    let profile_name = test_profile_name(&pool).await;
    define_accounts(&pool, &profile_name, "EUR", &["311", "604"]).await;
    let request = PostJournalRequest {
        profile_name: profile_name.clone(),
        journal_id: None,
        currency: "EUR".to_string(),
        description: "must roll back with outbox".to_string(),
        lines: vec![
            JournalLineInput {
                side: JournalSide::Debit.into(),
                account: "311".to_string(),
                amount: money("100", "EUR"),
                description: String::new(),
                conversion_options: None,
            },
            JournalLineInput {
                side: JournalSide::Credit.into(),
                account: "604".to_string(),
                amount: money("100", "EUR"),
                description: String::new(),
                conversion_options: None,
            },
        ],
        journal_name: "OUTBOXFAIL".to_string(),
        accounting_date: "2027-01-15".to_string(),
    };
    let mut baseline = request.clone();
    baseline.journal_name = "OUTBOXBASE".to_string();
    baseline.description = "existing posting must survive".to_string();
    post_journal(&pool, baseline)
        .await
        .expect("baseline journal must post before injecting the outbox failure");
    let before = posting_snapshot(&pool, &profile_name).await;
    sqlx::query(
        r#"CREATE FUNCTION reject_journal_outbox_for_atomicity_test()
           RETURNS TRIGGER LANGUAGE plpgsql AS $$
           BEGIN
             IF NEW.table_name = 'general_ledger' THEN
               RAISE EXCEPTION 'injected journal outbox failure';
             END IF;
             RETURN NEW;
           END;
           $$"#,
    )
    .execute(&pool)
    .await
    .expect("outbox failure function must be created");
    sqlx::query(
        r#"CREATE TRIGGER reject_journal_outbox_for_atomicity_test
           BEFORE INSERT ON search_index_outbox
           FOR EACH ROW EXECUTE FUNCTION reject_journal_outbox_for_atomicity_test()"#,
    )
    .execute(&pool)
    .await
    .expect("outbox failure trigger must be created");

    let failure = post_journal(&pool, request)
        .await
        .expect_err("outbox persistence failure must abort journal creation");

    sqlx::query("DROP TRIGGER reject_journal_outbox_for_atomicity_test ON search_index_outbox")
        .execute(&pool)
        .await
        .expect("outbox failure trigger must be removed");
    sqlx::query("DROP FUNCTION reject_journal_outbox_for_atomicity_test()")
        .execute(&pool)
        .await
        .expect("outbox failure function must be removed");

    assert_eq!(failure.code(), Code::Internal);
    let cause = std::error::Error::source(&failure)
        .expect("outbox persistence failure must retain its internal cause")
        .to_string();
    assert!(
        cause.contains("injected journal outbox failure"),
        "expected injected journal outbox failure, got: {cause}"
    );
    assert_eq!(posting_snapshot(&pool, &profile_name).await, before);
}

#[tokio::test]
#[serial]
async fn source_dates_resolve_to_journal_period_without_requiring_identical_dates() {
    use common::proto::komp_ac::accounting::{
        AccountingPeriodType, ConfigureAccountingPeriodRequest, ConfigureClosingPeriodRequest,
    };
    use server::modules::accounting::{configure_accounting_period, configure_closing_period};
    let pool = setup_accounting_db().await;
    let profile = test_profile_name(&pool).await;
    create_accounting_table(&pool, &profile, "period_rows").await;
    let annual = configure_accounting_period(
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
    let january = configure_closing_period(
        &pool,
        ConfigureClosingPeriodRequest {
            financial_year_id: annual.id,
            period_start: "2017-01-01".into(),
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
            period_start: "2017-02-01".into(),
            period_type: AccountingPeriodType::Month.into(),
            period_end: String::new(),
        },
    )
    .await
    .unwrap();
    let (indexer_tx, _indexer_rx) = tokio::sync::mpsc::channel::<IndexCommand>(8);
    for (date, account, side) in [
        ("2017-01-06", "311", "debit"),
        ("2017-01-15", "604", "credit"),
    ] {
        post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: "period_rows".into(),
                data: std::collections::HashMap::from([
                    ("name".into(), text_value("7107")),
                    ("tax_point_date".into(), temporal_value(date)),
                    ("account".into(), text_value(account)),
                    (side.into(), money_value("10")),
                ]),
            },
            &indexer_tx,
        )
        .await
        .expect("different dates in one period must share the journal");
    }
    let journals = search_journals(
        &pool,
        SearchJournalsRequest {
            profile_name: profile.clone(),
            name_query: "7107".into(),
            page_size: 10,
            page_token: String::new(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(journals.journals.len(), 1);
    assert_eq!(journals.journals[0].accounting_period_id, january.id);
    assert_eq!(journals.journals[0].active_line_count, 2);
    assert_eq!(journals.journals[0].period_start, "2017-01-01");
    assert_eq!(journals.journals[0].period_end, "2017-01-31");
    for date in ["2017-02-06", "2017-03-06", "2018-01-06"] {
        let error = post_table_data(
            &pool,
            PostTableDataRequest {
                profile_name: profile.clone(),
                table_name: "period_rows".into(),
                data: std::collections::HashMap::from([
                    ("name".into(), text_value("7107")),
                    ("tax_point_date".into(), temporal_value(date)),
                    ("account".into(), text_value("311")),
                    ("debit".into(), money_value("10")),
                ]),
            },
            &indexer_tx,
        )
        .await
        .expect_err("another period, a gap, or an out-of-profile date must not join this journal");
        if date == "2017-02-06" {
            assert!(error.message().contains(&format!("period {}", february.id)));
        }
    }
}

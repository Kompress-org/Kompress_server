use std::collections::HashMap;

use common::proto::komp_ac::{accounting as book, table_definition as td, tables_data as data};
use prost_types::{Value, value::Kind};
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

use super::accounting::{self, ObligationState};
use super::calculation_tests::Fixture;
use super::configuration_tests::save;
use super::model::*;
use super::operation_model::*;
use super::operation_tests::{context, issue, movements, post, receipt};
use super::operations;
use crate::column_types::money::IsoMoney;

fn string(value: impl ToString) -> Value {
    Value {
        kind: Some(Kind::StringValue(value.to_string())),
    }
}

pub(super) async fn update(
    pool: &PgPool,
    fixture: &Fixture,
    table: &str,
    id: i64,
    values: HashMap<String, Value>,
) -> Result<(), tonic::Status> {
    let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT row_revision FROM {table} WHERE schema_id = $1 AND id = $2"
    )))
    .bind(fixture.operation.schema_id)
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap();
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    crate::tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
        pool,
        data::PutTableDataRequest {
            inventory_review: None,
            profile_name: "inventory_first".into(),
            table_name: table.into(),
            id,
            data: values,
            expected_revision: revision,
        },
        fixture.operation.actor_id,
        &indexer,
        "UTC",
        None,
    )
    .await
    .map(|_| ())
}

pub(super) async fn setup(pool: &PgPool, deferred: bool) -> Fixture {
    let fixture = super::operation_tests::setup(pool).await;
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    sqlx::query("UPDATE schemas SET accounting_currency = 'EUR' WHERE id = $1")
        .bind(fixture.operation.schema_id)
        .execute(pool)
        .await
        .unwrap();
    crate::capabilities::runtime::configuration::set_configuration(
        &db,
        td::SetModuleConfigurationRequest {
            scope: Some(td::ModuleScope {
                target: Some(td::module_scope::Target::ProfileName(
                    "inventory_first".into(),
                )),
            }),
            enabled_modules: vec!["inventory_valuation".into(), "accounting".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    sqlx::query("CREATE SCHEMA IF NOT EXISTS inventory_first")
        .execute(pool)
        .await
        .unwrap();
    crate::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "inventory_first".into(),
            table_name: "accounts".into(),
            accounting_currency: "EUR".into(),
            columns: vec![td::ColumnDefinition {
                name: "code".into(),
                field_type: "account".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["code".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    crate::modules::accounting::configure_accounting_period(
        pool,
        book::ConfigureAccountingPeriodRequest {
            profile_name: "inventory_first".into(),
            period_start: "2026-01-01".into(),
            period_type: book::AccountingPeriodType::Year.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for code in ["100", "200", "300"] {
        save(
            pool,
            fixture.operation.actor_id,
            data::PostTableDataRequest {
                profile_name: "inventory_first".into(),
                table_name: "accounts".into(),
                data: HashMap::from([("code".into(), string(code))]),
                inventory_review: None,
            },
        )
        .await
        .unwrap();
    }
    let accounts: Vec<i64> = sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE schema_id = $1 AND full_path IN ('100', '200', '300') ORDER BY full_path")
        .bind(fixture.operation.schema_id).fetch_all(pool).await.unwrap();
    for (effect, offset) in [("receipt", accounts[1]), ("delivery", accounts[2])] {
        save(
            pool,
            fixture.operation.actor_id,
            data::PostTableDataRequest {
                profile_name: "inventory_first".into(),
                table_name: "inventory_accounting_rules".into(),
                data: HashMap::from([
                    ("name".into(), string(effect)),
                    ("effect".into(), string(effect)),
                    ("asset_account_id".into(), string(accounts[0])),
                    ("offset_account_id".into(), string(offset)),
                    (
                        "recognition_trigger".into(),
                        string(if deferred {
                            "explicit_recognition"
                        } else {
                            "immediate"
                        }),
                    ),
                ]),
                inventory_review: None,
            },
        )
        .await
        .unwrap();
    }
    update(
        pool,
        &fixture,
        "inventory_settings",
        fixture.pool.item.row_id,
        HashMap::from([(
            "accounting_enabled".into(),
            Value {
                kind: Some(Kind::BoolValue(true)),
            },
        )]),
    )
    .await
    .unwrap();
    fixture
}

pub(super) fn correction(fixture: &Fixture, receipt: EventId) -> ManualRequest {
    ManualRequest {
        kind: OperationKind::AcceptCosts,
        reason: "Accepted freight cost".into(),
        accounting: None,
        pools: vec![PoolChange { corrections: vec![],
            pool_id: fixture.pool_id,
            events: vec![],
            costs: vec![CostDraft {
                receipt,
                previous_revision: None,
                portions: vec![CostPortion {
                    quantity: dec!(10),
                    total: IsoMoney::from_decimal(dec!(60), rusty_money::iso::EUR),
                    finality: CostFinality::Final,
                }],
                reason: "Additional acquisition cost".into(),
                mode: CorrectionMode::RestateHistory,
            }],
        }],
    }
}

#[sqlx::test(migrations = false)]
async fn coordinator_posts_cost_deltas_once_and_preserves_accepted_account_mappings(pool: PgPool) {
    let fixture = setup(&pool, false).await;
    let (original, _) = post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(1, dec!(10), dec!(50)), issue(2, dec!(6))],
        ),
    )
    .await;
    assert_eq!(original.prepared.pools[0].accounting.len(), 2);
    let (preview, applied) = post(
        &pool,
        &fixture,
        correction(&fixture, original.prepared.pools[0].events[0].event.id),
    )
    .await;
    assert_eq!(
        operations::apply(
            &pool,
            &context(&fixture),
            preview.operation_id,
            &preview.fingerprint
        )
        .await
        .unwrap(),
        applied
    );
    let amounts: Vec<rust_decimal::Decimal> = sqlx::query_scalar("SELECT amount FROM inventory_accounting_obligations WHERE calculation_id = $1 ORDER BY event_id")
        .bind(applied.pools[0].calculation_id).fetch_all(&pool).await.unwrap();
    assert_eq!(amounts, vec![dec!(10), dec!(-6)]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        4
    );
    let asset: rust_decimal::Decimal = sqlx::query_scalar("SELECT SUM(CASE line.side WHEN 'debit' THEN line.amount ELSE -line.amount END) FROM journal_lines line JOIN ledger_accounts account ON account.id = line.account_ref WHERE line.schema_id = $1 AND account.full_path = '100' AND line.deleted = FALSE")
        .bind(fixture.operation.schema_id).fetch_one(&pool).await.unwrap();
    assert_eq!(asset, dec!(24));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM quantity_ledger WHERE name = 'managed_stock'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    let receipt_rule = original.prepared.pools[0].accounting[0].rule.id;
    let other = original.prepared.pools[0].accounting[1].rule.offset;
    assert!(
        update(
            &pool,
            &fixture,
            "inventory_accounting_rules",
            receipt_rule,
            HashMap::from([("offset_account_id".into(), string(other))])
        )
        .await
        .is_err()
    );
}

#[sqlx::test(migrations = false)]
async fn later_accounting_failure_rolls_back_stock_events_and_earlier_journal(pool: PgPool) {
    let fixture = setup(&pool, false).await;
    let preview = operations::prepare(
        &pool,
        &context(&fixture),
        Uuid::new_v4(),
        movements(
            &fixture,
            vec![receipt(1, dec!(10), dec!(50)), issue(2, dec!(6))],
        ),
    )
    .await
    .unwrap();
    let collision = accounting::journal_name(preview.prepared.pools[0].accounting[1].id).unwrap();
    crate::modules::accounting::post_journal_for_actor(
        &pool,
        book::PostJournalRequest {
            profile_name: "inventory_first".into(),
            journal_name: collision,
            currency: "EUR".into(),
            accounting_date: "2026-01-02".into(),
            lines: vec![
                book::JournalLineInput {
                    account: "100".into(),
                    side: book::JournalSide::Debit.into(),
                    amount: "1".into(),
                    ..Default::default()
                },
                book::JournalLineInput {
                    account: "200".into(),
                    side: book::JournalSide::Credit.into(),
                    amount: "1".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
        fixture.operation.actor_id,
    )
    .await
    .unwrap();
    assert!(
        operations::apply(
            &pool,
            &context(&fixture),
            preview.operation_id,
            &preview.fingerprint
        )
        .await
        .is_err()
    );
    for table in [
        "inventory_events",
        "inventory_accounting_obligations",
        "inventory_quantity_contributions",
    ] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                "SELECT COUNT(*) FROM {table}"
            )))
            .fetch_one(&pool)
            .await
            .unwrap(),
            0
        );
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM quantity_ledger WHERE name = 'managed_stock'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        operations::get_preview(&pool, &context(&fixture), preview.operation_id)
            .await
            .unwrap()
            .state,
        OperationState::Ready
    );
}

#[sqlx::test(migrations = false)]
async fn pending_inventory_obligations_block_accounting_period_close(pool: PgPool) {
    let fixture = setup(&pool, true).await;
    post(
        &pool,
        &fixture,
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]),
    )
    .await;
    let period: i64 = sqlx::query_scalar(
        "SELECT id FROM accounting_periods WHERE schema_id = $1 AND financial_year_id IS NULL",
    )
    .bind(fixture.operation.schema_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let error = crate::modules::accounting::close_accounting_period(
        &pool,
        book::CloseAccountingPeriodRequest {
            period_id: period,
            ..Default::default()
        },
        fixture.operation.actor_id,
    )
    .await
    .unwrap_err();
    assert!(error.message().contains("pending accounting obligations"));
}

#[sqlx::test(migrations = false)]
async fn cancelling_an_unapplied_preview_retains_evidence_and_releases_the_close_gate(
    pool: PgPool,
) {
    let fixture = setup(&pool, false).await;
    let preview = operations::prepare(
        &pool,
        &context(&fixture),
        Uuid::new_v4(),
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]),
    )
    .await
    .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let error = super::guard_accounting_close(
        &mut tx,
        fixture.operation.schema_id,
        jiff::civil::Date::new(2026, 1, 31).unwrap(),
    )
    .await
    .unwrap_err();
    assert!(error.message().contains("unapplied operation"));
    tx.rollback().await.unwrap();
    operations::cancel(
        &pool,
        &context(&fixture),
        preview.operation_id,
        "Replaced by a fresh preview",
    )
    .await
    .unwrap();
    operations::cancel(
        &pool,
        &context(&fixture),
        preview.operation_id,
        "Replaced by a fresh preview",
    )
    .await
    .unwrap();
    assert_eq!(
        operations::get_preview(&pool, &context(&fixture), preview.operation_id)
            .await
            .unwrap()
            .state,
        OperationState::Cancelled
    );
    assert!(
        operations::apply(
            &pool,
            &context(&fixture),
            preview.operation_id,
            &preview.fingerprint
        )
        .await
        .is_err()
    );
    let mut tx = pool.begin().await.unwrap();
    super::guard_accounting_close(
        &mut tx,
        fixture.operation.schema_id,
        jiff::civil::Date::new(2026, 1, 31).unwrap(),
    )
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM inventory_events")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT state FROM inventory_calculations WHERE id = $1")
            .bind(preview.prepared.pools[0].calculation_id)
            .fetch_one(&pool)
            .await
            .unwrap(),
        "failed"
    );
}

#[sqlx::test(migrations = false)]
async fn inventory_preparation_invalidates_a_serializable_close_snapshot_started_before_it(
    pool: PgPool,
) {
    let fixture = setup(&pool, true).await;
    let mut closing = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *closing)
        .await
        .unwrap();
    let period: i64 = sqlx::query_scalar(
        "SELECT id FROM accounting_periods WHERE schema_id = $1 AND financial_year_id IS NULL",
    )
    .bind(fixture.operation.schema_id)
    .fetch_one(&mut *closing)
    .await
    .unwrap();
    operations::prepare(
        &pool,
        &context(&fixture),
        Uuid::new_v4(),
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]),
    )
    .await
    .unwrap();
    crate::modules::accounting::periods::lifecycle::lock_schema_periods_exclusive(
        &mut closing,
        fixture.operation.schema_id,
    )
    .await
    .unwrap();
    let error = sqlx::query("SELECT id FROM accounting_periods WHERE id = $1 FOR UPDATE")
        .bind(period)
        .fetch_one(&mut *closing)
        .await
        .unwrap_err();
    assert_eq!(
        error
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("40001")
    );
    closing.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn deferred_recognition_retains_explicit_pending_deltas_without_journals(pool: PgPool) {
    let fixture = setup(&pool, true).await;
    let (original, _) = post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(1, dec!(10), dec!(50)), issue(2, dec!(6))],
        ),
    )
    .await;
    assert!(
        original.prepared.pools[0]
            .accounting
            .iter()
            .all(|obligation| obligation.state == ObligationState::Pending)
    );
    post(
        &pool,
        &fixture,
        correction(&fixture, original.prepared.pools[0].events[0].event.id),
    )
    .await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM inventory_accounting_obligations WHERE state = 'pending'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        4
    );
    assert_eq!(
        sqlx::query_scalar::<_, rust_decimal::Decimal>(
            "SELECT SUM(amount) FROM inventory_accounting_obligations WHERE state = 'pending'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        dec!(24)
    );
    assert!(
        update(
            &pool,
            &fixture,
            "inventory_settings",
            fixture.pool.item.row_id,
            HashMap::from([(
                "accounting_enabled".into(),
                Value {
                    kind: Some(Kind::BoolValue(false))
                }
            )])
        )
        .await
        .is_err()
    );
}

#[sqlx::test(migrations = false)]
async fn ordinary_asset_postings_are_subtracted_from_inventory_postings(pool: PgPool) {
    let fixture = setup(&pool, false).await;
    let preview = operations::prepare(&pool, &context(&fixture), Uuid::new_v4(),
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50))])).await.unwrap();
    let source = fixture.source.source;
    let mut plans = preview.prepared.pools;
    let obligation = &mut plans[0].accounting[0];
    obligation.document_sources.push(source);
    let posting = accounting::DocumentPosting {
        source, line_id: 1, account: obligation.rule.asset, date: obligation.business_date,
        amount: IsoMoney::from_decimal(dec!(50), rusty_money::iso::EUR),
    };
    accounting::reconcile_document_postings(&mut plans, &[accounting::DocumentAccountingChange { before: None, after: Some(posting.clone()) }]).unwrap();
    assert_eq!(*plans[0].accounting[0].posting_delta().unwrap().amount(), dec!(0));
    assert_eq!(*plans[0].accounting[0].change.carrying_delta.amount(), dec!(50));

    let obligation = &mut plans[0].accounting[0];
    obligation.document_postings.clear();
    obligation.change.before = obligation.change.after.clone();
    obligation.change.after.as_mut().unwrap().carrying = IsoMoney::from_decimal(dec!(5), rusty_money::iso::EUR);
    obligation.change.carrying_delta = IsoMoney::from_decimal(dec!(-45), rusty_money::iso::EUR);
    let mut corrected = posting.clone();
    corrected.line_id = 2;
    corrected.amount = IsoMoney::from_decimal(dec!(5), rusty_money::iso::EUR);
    accounting::reconcile_document_postings(&mut plans, &[accounting::DocumentAccountingChange { before: Some(posting), after: Some(corrected) }]).unwrap();
    assert_eq!(*plans[0].accounting[0].posting_delta().unwrap().amount(), dec!(0));

    let obligation = &mut plans[0].accounting[0];
    obligation.change.carrying_delta = IsoMoney::from_decimal(dec!(-40), rusty_money::iso::EUR);
    assert_eq!(*obligation.posting_delta().unwrap().amount(), dec!(5));
}

#[sqlx::test(migrations = false)]
async fn invoice_asset_posting_is_shared_across_its_stock_lines(pool: PgPool) {
    let fixture = setup(&pool, false).await;
    let preview = operations::prepare(&pool, &context(&fixture), Uuid::new_v4(),
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50)), receipt(1, dec!(20), dec!(100))])).await.unwrap();
    let mut plans = preview.prepared.pools;
    let source = fixture.source.source;
    for obligation in &mut plans[0].accounting { obligation.document_sources.push(source); }
    let first = &plans[0].accounting[0];
    let posting = accounting::DocumentPosting { source, line_id: 1, account: first.rule.asset, date: first.business_date,
        amount: IsoMoney::from_decimal(dec!(150), rusty_money::iso::EUR) };
    accounting::reconcile_document_postings(&mut plans, &[accounting::DocumentAccountingChange { before: None, after: Some(posting) }]).unwrap();
    assert_eq!(plans[0].accounting.len(), 2);
    for obligation in &plans[0].accounting { assert!(obligation.posting_delta().unwrap().is_zero()); }
    assert_eq!(*plans[0].accounting[0].document_postings[0].amount.amount(), dec!(50));
    assert_eq!(*plans[0].accounting[1].document_postings[0].amount.amount(), dec!(100));
}

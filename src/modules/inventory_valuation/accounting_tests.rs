use std::collections::HashMap;

use common::proto::komp_ac::{accounting as book, table_definition as td, tables_data as data};
use prost_types::{Value, value::Kind};
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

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
                    ("enabled".into(), Value { kind: Some(Kind::BoolValue(true)) }),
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
async fn valuation_activation_and_cost_changes_leave_erp_journals_intact(pool: PgPool) {
    let fixture = setup(&pool, false).await;
    let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM journal_lines").fetch_one(&pool).await.unwrap();
    let (original, _) = post(&pool, &fixture, movements(&fixture, vec![receipt(1, dec!(10), dec!(50))])).await;
    assert!(original.prepared.pools[0].accounting.is_empty());
    let (changed, _) = post(&pool, &fixture, correction(&fixture, original.prepared.pools[0].events[0].event.id)).await;
    assert!(changed.prepared.pools[0].accounting.is_empty());
    let after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM journal_lines").fetch_one(&pool).await.unwrap();
    assert_eq!(before, after);
}

#[sqlx::test(migrations = false)]
async fn cancelling_an_unapplied_preview_retains_evidence_and_does_not_touch_erp(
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

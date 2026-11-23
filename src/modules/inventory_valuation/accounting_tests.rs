use std::collections::HashMap;

use common::proto::komp_ac::{accounting as book, table_definition as td, tables_data as data};
use common::proto::komp_ac::common::{CellValue as Value, cell_value::Kind};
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
        kind: Some(Kind::Text(value.to_string())),
    }
}

fn integer(value: i64) -> Value {
    Value { kind: Some(Kind::Integer(value)) }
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
    let accounts: Vec<i64> = sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE schema_id = $1 AND number IN ('100', '200', '300') ORDER BY number")
        .bind(fixture.operation.schema_id).fetch_all(pool).await.unwrap();
    for (effect, offset) in [("receipt", accounts[1]), ("delivery", accounts[2])] {
        save(
            pool,
            fixture.operation.actor_id,
            data::PostTableDataRequest {
                profile_name: "inventory_first".into(),
                table_name: "stock_rules".into(),
                data: HashMap::from([
                    ("name".into(), string(effect)),
                    ("effect".into(), string(effect)),
                    (
                        "enabled".into(),
                        Value {
                            kind: Some(Kind::Boolean(true)),
                        },
                    ),
                    ("asset_account_id".into(), integer(accounts[0])),
                    ("offset_account_id".into(), integer(offset)),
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
        "stock_settings",
        fixture.pool.item.row_id,
        HashMap::from([(
            "accounting_enabled".into(),
            Value {
                kind: Some(Kind::Boolean(true)),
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
        pools: vec![PoolChange {
            corrections: vec![],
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
#[serial_test::serial]
async fn valuation_activation_and_cost_changes_leave_erp_journals_intact(pool: PgPool) {
    let fixture = setup(&pool, false).await;
    let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM journal_lines")
        .fetch_one(&pool)
        .await
        .unwrap();
    let (original, _) = post(
        &pool,
        &fixture,
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]),
    )
    .await;
    assert!(original.prepared.pools[0].accounting.is_empty());
    let (changed, _) = post(
        &pool,
        &fixture,
        correction(&fixture, original.prepared.pools[0].events[0].event.id),
    )
    .await;
    assert!(changed.prepared.pools[0].accounting.is_empty());
    let after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM journal_lines")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(before, after);
    let results: Vec<rust_decimal::Decimal> = sqlx::query_scalar(
        "SELECT carrying_change FROM stock_results WHERE schema_id = $1 ORDER BY id",
    )
    .bind(fixture.operation.schema_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(results, vec![dec!(50), dec!(10)]);
}

fn authenticated<T>(fixture: &Fixture, value: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(value);
    request.extensions_mut().insert(crate::auth::jwt::Claims {
        sub: fixture.operation.actor_id,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn neutral_results_feed_configured_single_entry_tables_once_and_retain_corrections(
    pool: PgPool,
) {
    use common::proto::komp_ac::single_entry_accounting::{
        self as single, single_entry_accounting_server::SingleEntryAccounting,
    };
    let fixture = super::operation_tests::setup(&pool).await;
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    crate::capabilities::runtime::configuration::set_configuration(
        &db,
        td::SetModuleConfigurationRequest {
            scope: Some(td::ModuleScope {
                target: Some(td::module_scope::Target::ProfileName(
                    "inventory_first".into(),
                )),
            }),
            enabled_modules: vec![
                "inventory_valuation".into(),
                "single_entry_accounting".into(),
            ],
            accounting_currency: "EUR".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    update(
        &pool,
        &fixture,
        "stock_settings",
        fixture.pool.item.row_id,
        HashMap::from([(
            "accounting_enabled".into(),
            Value {
                kind: Some(Kind::Boolean(true)),
            },
        )]),
    )
    .await
    .unwrap();
    let service = crate::modules::single_entry_accounting::grpc::SingleEntryAccountingService {
        db_pool: pool.clone(),
    };
    let period = service
        .open_period(authenticated(
            &fixture,
            single::OpenPeriodRequest {
                profile_name: "inventory_first".into(),
                starts_on: "2026-01-01".into(),
                ends_on: "2026-12-31".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let line = service
        .save_form_line(authenticated(
            &fixture,
            single::SaveFormLineRequest {
                profile_name: "inventory_first".into(),
                line: Some(single::FormLine {
                    statement: single::Statement::AssetsAndLiabilities as i32,
                    form_row: 1,
                    label: "Goods".into(),
                    section: single::LineSection::Asset as i32,
                    ..Default::default()
                }),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let class = service
        .save_book_class(authenticated(
            &fixture,
            single::SaveBookClassRequest {
                profile_name: "inventory_first".into(),
                book_class: Some(single::BookClass {
                    name: "Goods".into(),
                    book: single::ClassBook::Register as i32,
                    line_id: line.id,
                    ..Default::default()
                }),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let item = service
        .save_register_item(authenticated(
            &fixture,
            single::SaveRegisterItemRequest {
                profile_name: "inventory_first".into(),
                item: Some(single::RegisterItem {
                    class_id: class.id,
                    name: "Company stock".into(),
                    reference: "STOCK".into(),
                    quantity_unit: "kg".into(),
                    ..Default::default()
                }),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let mut columns = vec![
        td::ColumnDefinition {
            name: "Valuation result".into(),
            field_type: "link(stock_results)".into(),
            required: true,
            ..Default::default()
        },
        td::ColumnDefinition {
            name: "Post".into(),
            field_type: "boolean".into(),
            ..Default::default()
        },
    ];
    for (name, source) in [
        ("Quantity", "quantity_change"),
        ("Value", "carrying_change"),
        ("Date", "effective_date"),
        ("Document", "document_number"),
        ("Reason", "reason"),
    ] {
        columns.push(td::ColumnDefinition {
            name: name.into(),
            linked_value: Some(td::LinkedValueDefinition {
                link_column: "Valuation result".into(),
                source_column: source.into(),
                ..Default::default()
            }),
            row_currency: None,
            conversion: None,
            ledger_postings: Vec::new(),
            ..Default::default()
        });
    }
    crate::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "inventory_first".into(),
            table_name: "stock_recognition".into(),
            columns,
            row_display_columns: vec!["Document".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let table: i64 = sqlx::query_scalar("SELECT id FROM active_table_definitions WHERE schema_id = $1 AND table_name = 'stock_recognition'")
        .bind(fixture.operation.schema_id).fetch_one(&pool).await.unwrap();
    let columns: Vec<(String, i64)> = sqlx::query_as(
        "SELECT display_name, id FROM table_definition_columns WHERE table_definition_id = $1",
    )
    .bind(table)
    .fetch_all(&pool)
    .await
    .unwrap();
    let column = |name: &str| {
        columns
            .iter()
            .find(|(alias, _)| alias == name)
            .unwrap()
            .1
    };
    save(
        &pool,
        fixture.operation.actor_id,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "result_outputs".into(),
            data: HashMap::from([
                ("name".into(), string("Stock register")),
                ("source_table_id".into(), integer(table)),
                (
                    "result_column_id".into(),
                    integer(column("Valuation result")),
                ),
                ("posting_column_id".into(), integer(column("Post"))),
            ]),
        },
    )
    .await
    .unwrap();
    use single::WorkflowField as F;
    let mut fields = vec![];
    for (field, value) in [
        (F::Period, period.id.clone()),
        (F::Kind, (single::PostingKind::Ordinary as i32).to_string()),
    ] {
        fields.push(single::WorkflowMapping {
            field: field as i32,
            value: Some(single::WorkflowValue {
                constant: value,
                ..Default::default()
            }),
        });
    }
    for (field, name) in [
        (F::Date, "Date"),
        (F::Document, "Document"),
        (F::Description, "Reason"),
    ] {
        fields.push(single::WorkflowMapping {
            field: field as i32,
            value: Some(single::WorkflowValue {
                column_id: column(name).to_string(),
                ..Default::default()
            }),
        });
    }
    service
        .save_table_workflow(authenticated(
            &fixture,
            single::SaveTableWorkflowRequest {
                profile_name: "inventory_first".into(),
                workflow: Some(single::TableWorkflow {
                    table_id: table.to_string(),
                    enabled: true,
                    operation: single::WorkflowOperation::Post as i32,
                    posting_column_id: column("Post").to_string(),
                    fields,
                    lines: vec![single::WorkflowLine {
                        target: single::LineTarget::RegisterItem as i32,
                        item: Some(single::WorkflowValue {
                            constant: item.id.clone(),
                            ..Default::default()
                        }),
                        amount_accounting: Some(single::WorkflowValue {
                            column_id: column("Value").to_string(),
                            ..Default::default()
                        }),
                        quantity: Some(single::WorkflowValue {
                            column_id: column("Quantity").to_string(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            },
        ))
        .await
        .unwrap();
    let (original, _) = post(
        &pool,
        &fixture,
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]),
    )
    .await;
    operations::apply(
        &pool,
        &context(&fixture),
        original.operation_id,
        &original.fingerprint,
    )
    .await
    .unwrap();
    let original_result: i64 =
        sqlx::query_scalar("SELECT id FROM stock_results WHERE schema_id = $1")
            .bind(fixture.operation.schema_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let consume = |id| data::PostTableDataRequest {
        profile_name: "inventory_first".into(),
        table_name: "stock_recognition".into(),
        data: HashMap::from([
            ("Valuation result".into(), Value { kind: Some(Kind::Link(common::proto::komp_ac::common::LinkValue { id, version: None })) }),
            (
                "Post".into(),
                Value {
                    kind: Some(Kind::Boolean(true)),
                },
            ),
        ]),
    };
    save(&pool, fixture.operation.actor_id, consume(original_result))
        .await
        .unwrap();
    assert_eq!(
        save(&pool, fixture.operation.actor_id, consume(original_result))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
    post(
        &pool,
        &fixture,
        correction(&fixture, original.prepared.pools[0].events[0].event.id),
    )
    .await;
    let (correction_result, previous, quantity, value): (i64, Option<i64>, rust_decimal::Decimal, rust_decimal::Decimal) = sqlx::query_as(
        "SELECT id, previous_result_id, quantity_change, carrying_change FROM stock_results WHERE schema_id = $1 ORDER BY id DESC LIMIT 1",
    ).bind(fixture.operation.schema_id).fetch_one(&pool).await.unwrap();
    assert_eq!(previous, Some(original_result));
    assert_eq!((quantity, value), (dec!(0), dec!(10)));
    save(
        &pool,
        fixture.operation.actor_id,
        consume(correction_result),
    )
    .await
    .unwrap();
    let workspace = service
        .get_workspace(authenticated(
            &fixture,
            single::WorkspaceRequest {
                profile_name: "inventory_first".into(),
                period_id: period.id.clone(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(workspace.register_items[0].quantity, "10");
    assert_eq!(workspace.register_items[0].value_accounting.as_ref().unwrap().amount, "60.00");
    assert_eq!(workspace.postings.len(), 2);
    assert!(
        workspace
            .postings
            .iter()
            .all(|posting| posting.lines.len() == 1
                && posting.lines[0].target == single::LineTarget::RegisterItem as i32)
    );
    let original_value: rust_decimal::Decimal =
        sqlx::query_scalar("SELECT carrying_change FROM stock_results WHERE id = $1")
            .bind(original_result)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(original_value, dec!(50));
    // Results are immutable and carry no `row_revision`, so `update` cannot
    // read one; the revision here only has to pass the request check.
    let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
    let overwrite = crate::tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
        &pool,
        data::PutTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "stock_results".into(),
            id: original_result,
            data: HashMap::from([("reason".into(), string("Overwritten"))]),
            expected_revision: 1,
        },
        fixture.operation.actor_id,
        &indexer,
        "UTC",
        None,
    )
    .await
    .unwrap_err();
    assert_eq!(overwrite.code(), tonic::Code::FailedPrecondition);
    let uses: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM result_uses WHERE schema_id = $1")
            .bind(fixture.operation.schema_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(uses, 2);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn cancelling_an_unapplied_preview_retains_evidence_and_does_not_touch_erp(pool: PgPool) {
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
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM stock_moves")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT state FROM stock_calcs WHERE id = $1")
            .bind(preview.prepared.pools[0].calculation_id)
            .fetch_one(&pool)
            .await
            .unwrap(),
        "failed"
    );
}

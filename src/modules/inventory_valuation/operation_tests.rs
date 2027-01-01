use jiff::civil::Date;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

use crate::capabilities::contracts::OperationContext;
use crate::column_types::money::IsoMoney;
use crate::ledgers::numeric::{QuantityChange, QuantityEntry, QuantityKind, ledger};

use super::calculation::{self, HistoricalRevision};
use super::calculation_tests::{Fixture, fixture};
use super::model::*;
use super::operation_model::*;
use super::operations;
use super::quantity_target::{self, Adoption, TargetSpec};

pub(super) fn context(fixture: &Fixture) -> OperationContext<'static> {
    OperationContext {
        actor_id: fixture.operation.actor_id,
        role: "superadmin",
        profile_name: "inventory_first",
    }
}

pub(super) async fn setup(pool: &PgPool) -> Fixture {
    setup_adoption(pool, OpeningMode::CreateQuantity, Decimal::ZERO).await
}

async fn setup_adoption(pool: &PgPool, mode: OpeningMode, quantity: Decimal) -> Fixture {
    let fixture = fixture(pool).await;
    match crate::auth::rbac::init_rbac(pool).await {
        Ok(()) => {}
        Err(crate::auth::error::AuthError::ConfigError(message))
            if message == "RBAC already initialized" =>
        {
            crate::auth::rbac::reload(pool).await.unwrap()
        }
        Err(error) => panic!("{error}"),
    }
    let mut tx = pool.begin().await.unwrap();
    if !quantity.is_zero() {
        ledger::post_quantity_entry_in_transaction(
            &mut tx,
            QuantityEntry {
                source: None,
                corrects_entry_id: None,
                profile_name: "inventory_first".into(),
                name: "managed_stock".into(),
                kind: QuantityKind::Decimal,
                unit: "kg".into(),
                change: QuantityChange::Add(quantity),
            },
        )
        .await
        .unwrap();
    }
    quantity_target::adopt(
        &mut tx,
        fixture.operation,
        Adoption {
            pool_id: fixture.pool_id,
            location: Location::Unlocated,
            target: TargetSpec::Ledger {
                name: "managed_stock".into(),
                quantity_type: QuantityKind::Decimal,
            },
            mode,
            expected_quantity: quantity,
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    fixture
}

fn day(day: i8) -> EffectiveTime {
    EffectiveTime::Date(Date::new(2026, 1, day).unwrap())
}

pub(super) fn receipt(day_number: i8, quantity: Decimal, cost: Decimal) -> EventDraft {
    EventDraft {
        reserved_id: None,
        replaces: None,
        effective: day(day_number),
        sequence: 1,
        movement: Movement::Receipt {
            location: Location::Unlocated,
            portions: vec![CostPortion {
                quantity,
                total: IsoMoney::from_decimal(cost, rusty_money::iso::EUR),
                finality: CostFinality::Final,
            }],
        },
        external_identity: None,
        accounting_date: None,
    }
}

pub(super) fn issue(day_number: i8, quantity: Decimal) -> EventDraft {
    EventDraft {
        reserved_id: None,
        replaces: None,
        effective: day(day_number),
        sequence: 2,
        movement: Movement::Issue {
            location: Location::Unlocated,
            quantity,
            kind: OutgoingKind::Delivery,
        },
        external_identity: None,
        accounting_date: None,
    }
}

pub(super) fn movements(fixture: &Fixture, events: Vec<EventDraft>) -> ManualRequest {
    ManualRequest {
        kind: OperationKind::PostMovements,
        reason: "Accepted manual stock operation".into(),
        pools: vec![PoolChange {
            corrections: vec![],
            pool_id: fixture.pool_id,
            events,
            costs: vec![],
        }],
    }
}

pub(super) async fn post(
    pool: &PgPool,
    fixture: &Fixture,
    request: ManualRequest,
) -> (Preview, AppliedOperation) {
    let context = context(fixture);
    let preview = operations::prepare(pool, &context, Uuid::new_v4(), request)
        .await
        .unwrap();
    let result = operations::apply(pool, &context, preview.operation_id, &preview.fingerprint)
        .await
        .unwrap();
    (preview, result)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn preparation_retains_ids_and_apply_atomically_activates_once(pool: PgPool) {
    let fixture = setup(&pool).await;
    let context = context(&fixture);
    let key = Uuid::new_v4();
    let request = movements(
        &fixture,
        vec![receipt(1, dec!(10), dec!(50)), issue(2, dec!(6))],
    );
    let preview = operations::prepare(&pool, &context, key, request.clone())
        .await
        .unwrap();
    let retry = operations::prepare(&pool, &context, key, request)
        .await
        .unwrap();
    assert_eq!(retry.operation_id, preview.operation_id);
    assert_eq!(retry.fingerprint, preview.fingerprint);
    assert_eq!(
        retry.prepared.pools[0].events[0].event.id,
        preview.prepared.pools[0].events[0].event.id
    );
    for table in ["stock_moves", "stock_results", "quantity_ledger"] {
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
    assert!(
        operations::apply(&pool, &context, preview.operation_id, "wrong-preview")
            .await
            .is_err()
    );
    let result = operations::apply(&pool, &context, preview.operation_id, &preview.fingerprint)
        .await
        .unwrap();
    assert_eq!(
        operations::apply(&pool, &context, preview.operation_id, &preview.fingerprint)
            .await
            .unwrap(),
        result
    );
    assert_eq!(result.pools[0].generation, 1);
    let changes: Vec<(Decimal, Decimal)> = sqlx::query_as(
        "SELECT quantity_change, carrying_change FROM stock_results WHERE schema_id = $1 ORDER BY id",
    ).bind(fixture.operation.schema_id).fetch_all(&pool).await.unwrap();
    assert_eq!(changes, vec![(dec!(10), dec!(50)), (dec!(-6), dec!(-30))]);
    assert!(
        ledger::get_current_quantity(&pool, "inventory_first", "managed_stock")
            .await
            .is_err()
    );
    let mut connection = pool.acquire().await.unwrap();
    let (_, current) = calculation::historical(
        &mut connection,
        fixture.operation.schema_id,
        fixture.pool_id,
        HistoricalRevision::LatestCorrected,
        day(2),
    )
    .await
    .unwrap();
    assert_eq!(*current.carrying.amount(), dec!(20));
    assert_eq!(
        *current.outgoing.values().next().unwrap().carrying.amount(),
        dec!(30)
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn backdated_receipt_activates_corrected_history_and_preserves_original(pool: PgPool) {
    let fixture = setup(&pool).await;
    let (_, original) = post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(10, dec!(10), dec!(70)), issue(12, dec!(5))],
        ),
    )
    .await;
    let (_, corrected) = post(
        &pool,
        &fixture,
        movements(&fixture, vec![receipt(5, dec!(10), dec!(50))]),
    )
    .await;
    let mut connection = pool.acquire().await.unwrap();
    let (_, before) = calculation::historical(
        &mut connection,
        fixture.operation.schema_id,
        fixture.pool_id,
        HistoricalRevision::Recorded(original.pools[0].calculation_id),
        day(12),
    )
    .await
    .unwrap();
    let (active, after) = calculation::historical(
        &mut connection,
        fixture.operation.schema_id,
        fixture.pool_id,
        HistoricalRevision::LatestCorrected,
        day(12),
    )
    .await
    .unwrap();
    assert_eq!(active, corrected.pools[0].calculation_id);
    assert_eq!(
        *before.outgoing.values().next().unwrap().carrying.amount(),
        dec!(35)
    );
    assert_eq!(
        *after.outgoing.values().next().unwrap().carrying.amount(),
        dec!(25)
    );
    assert!(
        ledger::get_current_quantity(&pool, "inventory_first", "managed_stock")
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT state FROM stock_calcs WHERE id = $1")
            .bind(original.pools[0].calculation_id)
            .fetch_one(&pool)
            .await
            .unwrap(),
        "superseded"
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn accepting_cost_revision_persists_only_the_delta_without_reposting_quantity(pool: PgPool) {
    let fixture = setup(&pool).await;
    let (original, _) = post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(1, dec!(10), dec!(50)), issue(2, dec!(6))],
        ),
    )
    .await;
    let receipt = original.prepared.pools[0].events[0].event.id;
    let request = ManualRequest {
        kind: OperationKind::AcceptCosts,
        reason: "Accepted freight allocation".into(),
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
                reason: "Final accepted acquisition cost".into(),
                mode: CorrectionMode::RestateHistory,
            }],
        }],
    };
    let (preview, result) = post(&pool, &fixture, request).await;
    assert_eq!(
        operations::apply(
            &pool,
            &context(&fixture),
            preview.operation_id,
            &preview.fingerprint
        )
        .await
        .unwrap(),
        result
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM cost_acceptances")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    let mut connection = pool.acquire().await.unwrap();
    let (_, after) = calculation::historical(
        &mut connection,
        fixture.operation.schema_id,
        fixture.pool_id,
        HistoricalRevision::LatestCorrected,
        day(2),
    )
    .await
    .unwrap();
    assert_eq!(
        *after.outgoing.values().next().unwrap().carrying.amount(),
        dec!(36)
    );
    assert_eq!(*after.carrying.amount(), dec!(24));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn concurrent_issues_cannot_both_activate_against_the_same_eight_units(pool: PgPool) {
    let fixture = setup(&pool).await;
    post(
        &pool,
        &fixture,
        movements(&fixture, vec![receipt(1, dec!(8), dec!(40))]),
    )
    .await;
    let context = context(&fixture);
    let first = operations::prepare(
        &pool,
        &context,
        Uuid::new_v4(),
        movements(&fixture, vec![issue(2, dec!(6))]),
    )
    .await
    .unwrap();
    let second = operations::prepare(
        &pool,
        &context,
        Uuid::new_v4(),
        movements(&fixture, vec![issue(2, dec!(6))]),
    )
    .await
    .unwrap();
    let (left, right) = tokio::join!(
        operations::apply(&pool, &context, first.operation_id, &first.fingerprint),
        operations::apply(&pool, &context, second.operation_id, &second.fingerprint),
    );
    assert_ne!(left.is_ok(), right.is_ok());
    assert!(
        ledger::get_current_quantity(&pool, "inventory_first", "managed_stock")
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM stock_moves WHERE kind = 'delivery'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn failed_later_pool_rolls_back_all_events_quantities_and_activation(pool: PgPool) {
    let fixture = setup(&pool).await;
    use common::proto::kompress::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
    use common::proto::kompress::tables_data::PostTableDataRequest;

    let db = crate::db::DatabaseContext::uncached(pool.clone());
    sqlx::query("CREATE SCHEMA IF NOT EXISTS inventory_first")
        .execute(&pool)
        .await
        .unwrap();
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: "inventory_first".into(),
            table_name: "items".into(),
            columns: vec![ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let item = super::configuration_tests::save(
        &pool,
        fixture.operation.actor_id,
        PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "items".into(),
            data: common::cell_input::value_writes([(
                "name".into(),
                common::proto::kompress::common::CellValue {
                    kind: Some(common::proto::kompress::common::cell_value::Kind::Text(
                        "Second stock item".into(),
                    )),
                },
            )]),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    // A second valid catalog row supplies a distinct pool, deliberately without a target.
    let second_table: i64 = sqlx::query_scalar(
        "SELECT id FROM active_table_definitions WHERE schema_id = $1 AND table_name = 'items'",
    )
    .bind(fixture.operation.schema_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let second: i64 = sqlx::query_scalar("INSERT INTO stock_pools (schema_id, item_table_id, item_row_id, base_unit, currency) VALUES ($1, $2, $3, 'kg', 'EUR') RETURNING id")
        .bind(fixture.operation.schema_id).bind(second_table).bind(item.inserted_id).fetch_one(&pool).await.unwrap();
    let mut request = movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]);
    let mut second_receipt = receipt(1, dec!(10), dec!(50));
    second_receipt.sequence = 2;
    request.pools.push(PoolChange {
        corrections: vec![],
        pool_id: second,
        events: vec![second_receipt],
        costs: vec![],
    });
    let preview = operations::prepare(&pool, &context(&fixture), Uuid::new_v4(), request)
        .await
        .unwrap();
    assert_eq!(preview.prepared.pools[0].pool_id, fixture.pool_id);
    assert_eq!(preview.prepared.pools[1].pool_id, second);
    sqlx::query("ALTER TABLE stock_moves ADD CONSTRAINT reject_second_pool_test_event CHECK (effective_sequence <> 2)")
        .execute(&pool).await.unwrap();
    let error = operations::apply(
        &pool,
        &context(&fixture),
        preview.operation_id,
        &preview.fingerprint,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(
        std::error::Error::source(&error)
            .unwrap()
            .to_string()
            .contains("reject_second_pool_test_event")
    );
    for table in ["stock_moves", "quantity_ledger"] {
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
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM stock_pools WHERE active_calculation_id IS NOT NULL"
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
    sqlx::query("ALTER TABLE stock_moves DROP CONSTRAINT reject_second_pool_test_event")
        .execute(&pool)
        .await
        .unwrap();
    let applied = operations::apply(
        &pool,
        &context(&fixture),
        preview.operation_id,
        &preview.fingerprint,
    )
    .await
    .unwrap();
    assert_eq!(applied.pools.len(), 2);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM stock_moves")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn operation_keys_external_duplicates_and_profile_or_role_mismatches_are_rejected(
    pool: PgPool,
) {
    let fixture = setup(&pool).await;
    let context = context(&fixture);
    let key = Uuid::new_v4();
    let mut event = receipt(1, dec!(10), dec!(50));
    event.external_identity = Some("opening-import:batch-1:line-7".into());
    let request = movements(&fixture, vec![event]);
    let preview = operations::prepare(&pool, &context, key, request.clone())
        .await
        .unwrap();
    let mut altered = request.clone();
    altered.reason = "Different accepted facts".into();
    assert_eq!(
        operations::prepare(&pool, &context, key, altered)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
    operations::apply(&pool, &context, preview.operation_id, &preview.fingerprint)
        .await
        .unwrap();
    assert_eq!(
        operations::prepare(&pool, &context, Uuid::new_v4(), request.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
    let other = OperationContext {
        profile_name: "inventory_second",
        ..context
    };
    assert_eq!(
        operations::get_preview(&pool, &other, preview.operation_id)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    let wrong_role = OperationContext {
        actor_id: fixture.operation.actor_id,
        role: "guest",
        profile_name: "inventory_first",
    };
    assert_eq!(
        operations::prepare(&pool, &wrong_role, Uuid::new_v4(), request)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    sqlx::query("UPDATE users SET role = 'guest' WHERE id = $1")
        .bind(fixture.operation.actor_id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        operations::get_preview(&pool, &wrong_role, preview.operation_id)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn opening_adoption_activates_value_without_duplicating_existing_stock(pool: PgPool) {
    let fixture = setup_adoption(&pool, OpeningMode::AttachExistingQuantity, dec!(10)).await;
    let mut opening = receipt(1, dec!(10), dec!(50));
    let portions = match opening.movement {
        Movement::Receipt { portions, .. } => portions,
        _ => unreachable!(),
    };
    opening.movement = Movement::Opening {
        location: Location::Unlocated,
        portions,
        mode: OpeningMode::AttachExistingQuantity,
        acquisition_order: EffectiveOrder {
            time: EffectiveTime::Date(Date::new(2025, 12, 15).unwrap()),
            sequence: 1,
            event: EventId(0),
        },
    };
    opening.external_identity = Some("opening:2026:item-1".into());
    let request = ManualRequest {
        kind: OperationKind::Opening,
        reason: "Opening stock already present in the quantity ledger".into(),
        pools: vec![PoolChange {
            corrections: vec![],
            pool_id: fixture.pool_id,
            events: vec![opening],
            costs: vec![],
        }],
    };
    let (preview, applied) = post(&pool, &fixture, request).await;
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
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    let mut connection = pool.acquire().await.unwrap();
    let (_, opening) = calculation::historical(
        &mut connection,
        fixture.operation.schema_id,
        fixture.pool_id,
        HistoricalRevision::LatestCorrected,
        day(1),
    )
    .await
    .unwrap();
    assert_eq!(*opening.carrying.amount(), dec!(50));
    assert_eq!(opening.physical[&Location::Unlocated], dec!(10));
    drop(connection);
    post(
        &pool,
        &fixture,
        movements(&fixture, vec![issue(2, dec!(6))]),
    )
    .await;
    assert_eq!(
        ledger::get_current_quantity(&pool, "inventory_first", "managed_stock")
            .await
            .unwrap()
            .balance,
        dec!(10)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn finality_only_acceptance_preserves_provisional_history_without_monetary_or_quantity_deltas(
    pool: PgPool,
) {
    let fixture = setup(&pool).await;
    let mut incoming = receipt(1, dec!(10), dec!(50));
    if let Movement::Receipt { portions, .. } = &mut incoming.movement {
        portions[0].finality = CostFinality::Provisional {
            reason: "Supplier invoice pending".into(),
            estimated_on: Date::new(2026, 1, 1).unwrap(),
        };
    }
    let (preview, original) = post(
        &pool,
        &fixture,
        movements(&fixture, vec![incoming, issue(2, dec!(6))]),
    )
    .await;
    let request = ManualRequest {
        kind: OperationKind::AcceptCosts,
        reason: "Supplier invoice confirms the estimate".into(),
        pools: vec![PoolChange {
            corrections: vec![],
            pool_id: fixture.pool_id,
            events: vec![],
            costs: vec![CostDraft {
                receipt: preview.prepared.pools[0].events[0].event.id,
                previous_revision: None,
                portions: vec![CostPortion {
                    quantity: dec!(10),
                    total: IsoMoney::from_decimal(dec!(50), rusty_money::iso::EUR),
                    finality: CostFinality::Final,
                }],
                reason: "Accepted final cost".into(),
                mode: CorrectionMode::RestateHistory,
            }],
        }],
    };
    post(&pool, &fixture, request).await;
    let mut connection = pool.acquire().await.unwrap();
    let (_, before) = calculation::historical(
        &mut connection,
        fixture.operation.schema_id,
        fixture.pool_id,
        HistoricalRevision::Recorded(original.pools[0].calculation_id),
        day(2),
    )
    .await
    .unwrap();
    let (_, after) = calculation::historical(
        &mut connection,
        fixture.operation.schema_id,
        fixture.pool_id,
        HistoricalRevision::LatestCorrected,
        day(2),
    )
    .await
    .unwrap();
    assert!(before.provisional);
    assert!(before.outgoing.values().next().unwrap().provisional);
    assert!(!after.provisional);
    assert!(!after.outgoing.values().next().unwrap().provisional);
    assert_eq!(*before.carrying.amount(), *after.carrying.amount());
    assert_eq!(
        *before.outgoing.values().next().unwrap().carrying.amount(),
        *after.outgoing.values().next().unwrap().carrying.amount()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

#[test]
fn operation_names_match_their_snapshots() {
    for (kind, name) in [
        (OperationKind::AdoptPool, "adopt_pool"),
        (OperationKind::PostMovements, "post_movements"),
        (OperationKind::Opening, "opening"),
        (OperationKind::AcceptCosts, "accept_costs"),
        (OperationKind::CorrectMovements, "correct_movements"),
    ] {
        assert_eq!(kind.storage(), name);
        assert_eq!(serde_json::to_value(kind).unwrap(), name);
    }
    for name in ["preparing", "ready", "applied", "cancelled"] {
        let state = OperationState::parse(name).unwrap();
        assert_eq!(serde_json::to_value(state).unwrap(), name);
    }
    assert_eq!(OperationState::parse("Applied").unwrap_err().code(), tonic::Code::DataLoss);
    for name in ["preparing", "ready", "active", "superseded", "failed"] {
        let state: CalculationState = name.parse().unwrap();
        assert_eq!(serde_json::to_value(state).unwrap(), name);
    }
    for name in ["create_quantity", "attach_existing_quantity"] {
        let mode: OpeningMode = name.parse().unwrap();
        assert_eq!(<&str>::from(mode), name);
        assert_eq!(serde_json::to_value(mode).unwrap(), name);
    }
}

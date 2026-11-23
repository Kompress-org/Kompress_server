use common::proto::komp_ac::inventory_valuation as wire;
use jiff::civil::Date;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

use super::calculation::{self, HistoricalRevision};
use super::calculation_tests::Fixture;
use super::model::*;
use super::operation_model::*;
use super::operation_tests::{context, issue, movements, post, receipt, setup};
use super::operations;

fn day(day: i8) -> EffectiveTime {
    EffectiveTime::Date(Date::new(2026, 1, day).unwrap())
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_wrong_item_receipt_moves_between_pools_in_one_correction(pool: PgPool) {
    let fixture = setup(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    crate::ledgers::numeric::provision_quantity_ledger_system_table(
        &mut tx,
        fixture.operation.schema_id,
        "inventory_first",
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let (original, applied) = post(
        &pool,
        &fixture,
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]),
    )
    .await;
    let event = original.prepared.pools[0].events[0].event.id;
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    sqlx::query("CREATE SCHEMA IF NOT EXISTS inventory_first")
        .execute(&pool)
        .await
        .unwrap();
    crate::table_definition::post_table_definition(
        &db,
        common::proto::komp_ac::table_definition::PostTableDefinitionRequest {
            profile_name: "inventory_first".into(),
            table_name: "items".into(),
            columns: vec![common::proto::komp_ac::table_definition::ColumnDefinition {
                name: "name".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let item_table: i64 = sqlx::query_scalar(
        "SELECT id FROM active_table_definitions WHERE schema_id = $1 AND table_name = 'items'",
    )
    .bind(fixture.operation.schema_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    let item = super::configuration_tests::save(
        &pool,
        fixture.operation.actor_id,
        common::proto::komp_ac::tables_data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "items".into(),
            data: std::collections::HashMap::from([(
                "name".into(),
                common::proto::komp_ac::common::CellValue {
                    kind: Some(common::proto::komp_ac::common::cell_value::Kind::Text(
                        "Correct stock item".into(),
                    )),
                },
            )]),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let target = super::api::create_pool(
        &pool,
        &context(&fixture),
        wire::CreatePoolRequest {
            profile_name: "inventory_first".into(),
            request_key: Uuid::new_v4().to_string(),
            item: Some(wire::RecordReference {
                table_id: item_table.to_string(),
                row_id: item.inserted_id.to_string(),
            }),
            unit: "kg".into(),
            ledger_name: "correct_item_stock".into(),
            existing_quantity: "0".into(),
            reason: "Correct item".into(),
            quantity_type: wire::StockQuantityType::Decimal as i32,
            column_target: None,
        },
    )
    .await
    .unwrap();
    let mut request = correction(
        &fixture,
        applied.pools[0].calculation_id,
        vec![(event, None)],
    );
    let mut replacement = receipt(1, dec!(10), dec!(50));
    replacement.replaces = Some(event);
    request.pools.push(PoolChange {
        pool_id: target.id.parse().unwrap(),
        events: vec![replacement],
        costs: vec![],
        corrections: vec![],
    });
    let (preview, _) = post(&pool, &fixture, request).await;
    assert_eq!(preview.prepared.pools.len(), 2);
    assert!(
        latest(&pool, &fixture, 2)
            .await
            .physical
            .values()
            .all(|value| value.is_zero())
    );
    let corrected = super::api::position(
        &pool,
        &context(&fixture),
        wire::PositionRequest {
            profile_name: "inventory_first".into(),
            pool_id: target.id,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(corrected.physical[0].quantity, "10");
    assert_eq!(corrected.remaining.unwrap().carrying, "50.00");
    let retained: i64 = sqlx::query_scalar("SELECT count(*) FROM stock_moves WHERE id = $1")
        .bind(event.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(retained, 1);
}

fn correction(
    fixture: &Fixture,
    active: i64,
    changes: Vec<(EventId, Option<EventDraft>)>,
) -> ManualRequest {
    ManualRequest {
        kind: OperationKind::CorrectMovements,
        reason: "Correct mistaken quantities without erasing the original documents".into(),
        accounting: None,
        pools: vec![PoolChange {
            pool_id: fixture.pool_id,
            events: vec![],
            costs: vec![],
            corrections: changes
                .into_iter()
                .map(|(event, replacement)| MovementCorrection {
                    event,
                    expected_calculation: active,
                    change: replacement.map_or(MovementChange::Void, |replacement| {
                        MovementChange::Replace { replacement }
                    }),
                })
                .collect(),
        }],
    }
}

async fn latest(pool: &PgPool, fixture: &Fixture, date: i8) -> ReplayResult {
    let mut connection = pool.acquire().await.unwrap();
    calculation::historical(
        &mut connection,
        fixture.pool.profile_id,
        fixture.pool_id,
        HistoricalRevision::LatestCorrected,
        day(date),
    )
    .await
    .unwrap()
    .1
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn all_goods_can_leave_and_return_two_days_later_at_their_original_cost(pool: PgPool) {
    let fixture = setup(&pool).await;
    let (outgoing, _) = post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(1, dec!(100), dec!(500)), issue(2, dec!(100))],
        ),
    )
    .await;
    let delivery = outgoing.prepared.pools[0].events[1].event.id;
    let wire_request = wire::PreviewRequest {
        kind: wire::OperationKind::Movements as i32,
        reason: "Goods came back; reason is not yet known".into(),
        pools: vec![wire::PoolChange {
            pool_id: fixture.pool_id.to_string(),
            entries: vec![wire::Entry {
                kind: wire::EntryKind::CustomerReturn as i32,
                quantity: "100".into(),
                sequence: "1".into(),
                original_event_id: delivery.0.to_string(),
                effective: Some(wire::EffectiveTime {
                    kind: wire::TimeKind::Date as i32,
                    value: "2026-01-04".into(),
                }),
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let request = super::api_contract::request(wire_request).unwrap();
    post(&pool, &fixture, request.clone()).await;
    assert_eq!(
        latest(&pool, &fixture, 3).await.physical[&Location::Unlocated],
        dec!(0)
    );
    let restored = latest(&pool, &fixture, 4).await;
    assert_eq!(restored.physical[&Location::Unlocated], dec!(100));
    assert_eq!(*restored.carrying.amount(), dec!(500));
    post(
        &pool,
        &fixture,
        movements(&fixture, vec![issue(5, dec!(100))]),
    )
    .await;
    assert_eq!(*latest(&pool, &fixture, 5).await.carrying.amount(), dec!(0));
    let error = operations::prepare(&pool, &context(&fixture), Uuid::new_v4(), request)
        .await
        .unwrap_err();
    assert!(error.message().contains("net returnable"));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn dependent_mistakes_are_corrected_atomically_and_originals_remain_readable(pool: PgPool) {
    let fixture = setup(&pool).await;
    let (original, applied) = post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(1, dec!(100), dec!(500)), issue(2, dec!(80))],
        ),
    )
    .await;
    let received = original.prepared.pools[0].events[0].event.id;
    let delivered = original.prepared.pools[0].events[1].event.id;
    let active = applied.pools[0].calculation_id;
    let invalid = correction(
        &fixture,
        active,
        vec![(received, Some(receipt(1, dec!(10), dec!(50))))],
    );
    let error = operations::prepare(&pool, &context(&fixture), Uuid::new_v4(), invalid)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        error.metadata().get("komp-ac-message-key").unwrap(),
        "server-template-183490bf9e34"
    );
    assert_eq!(
        latest(&pool, &fixture, 2).await.physical[&Location::Unlocated],
        dec!(20)
    );

    let request = correction(
        &fixture,
        active,
        vec![
            (received, Some(receipt(1, dec!(10), dec!(50)))),
            (delivered, Some(issue(2, dec!(8)))),
        ],
    );
    let (preview, result) = post(&pool, &fixture, request).await;
    let retry = operations::apply(
        &pool,
        &context(&fixture),
        preview.operation_id,
        &preview.fingerprint,
    )
    .await
    .unwrap();
    assert_eq!(retry, result);
    let corrected = latest(&pool, &fixture, 2).await;
    assert_eq!(corrected.physical[&Location::Unlocated], dec!(2));
    assert_eq!(*corrected.carrying.amount(), dec!(10));
    assert_eq!(*corrected.outgoing[&delivered].carrying.amount(), dec!(40));
    let mut connection = pool.acquire().await.unwrap();
    let old = calculation::historical(
        &mut connection,
        fixture.pool.profile_id,
        fixture.pool_id,
        HistoricalRevision::Recorded(active),
        day(2),
    )
    .await
    .unwrap()
    .1;
    assert_eq!(old.physical[&Location::Unlocated], dec!(20));
    assert_eq!(*old.carrying.amount(), dec!(100));
    let retained: serde_json::Value =
        sqlx::query_scalar("SELECT payload FROM stock_moves WHERE id = $1")
            .bind(received.0)
            .fetch_one(&pool)
            .await
            .unwrap();
    let retained: Event = serde_json::from_value(retained).unwrap();
    let Movement::Receipt { portions, .. } = retained.movement else {
        panic!("Receipt evidence changed kind");
    };
    assert_eq!(portions[0].quantity, dec!(100));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM stock_move_versions")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn cancellation_restates_history_but_a_return_only_changes_its_actual_date(pool: PgPool) {
    let fixture = setup(&pool).await;
    let (original, applied) = post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(1, dec!(10), dec!(50)), issue(2, dec!(10))],
        ),
    )
    .await;
    let delivery = original.prepared.pools[0].events[1].event.id;
    let request = correction(
        &fixture,
        applied.pools[0].calculation_id,
        vec![(delivery, None)],
    );
    post(&pool, &fixture, request.clone()).await;
    assert_eq!(
        latest(&pool, &fixture, 2).await.physical[&Location::Unlocated],
        dec!(10)
    );
    assert_eq!(
        *latest(&pool, &fixture, 2).await.carrying.amount(),
        dec!(50)
    );
    assert!(
        operations::prepare(&pool, &context(&fixture), Uuid::new_v4(), request)
            .await
            .is_err()
    );
    let response = super::api::position(
        &pool,
        &context(&fixture),
        wire::PositionRequest {
            profile_name: "inventory_first".into(),
            pool_id: fixture.pool_id.to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(response.corrections.len(), 1);
    assert!(response.corrections[0].after.is_none());
    assert!(response.corrections[0].before.is_some());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn correction_preview_becomes_stale_after_another_stock_change(pool: PgPool) {
    let fixture = setup(&pool).await;
    let (original, applied) = post(
        &pool,
        &fixture,
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]),
    )
    .await;
    let event = original.prepared.pools[0].events[0].event.id;
    let preview = operations::prepare(
        &pool,
        &context(&fixture),
        Uuid::new_v4(),
        correction(
            &fixture,
            applied.pools[0].calculation_id,
            vec![(event, Some(receipt(1, dec!(20), dec!(100))))],
        ),
    )
    .await
    .unwrap();
    post(
        &pool,
        &fixture,
        movements(&fixture, vec![issue(2, dec!(1))]),
    )
    .await;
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
        latest(&pool, &fixture, 2).await.physical[&Location::Unlocated],
        dec!(9)
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM stock_move_versions")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn changing_a_delivery_date_restates_valuation_without_posting_accounting(pool: PgPool) {
    let fixture = super::accounting_tests::setup(&pool, false).await;
    let (original, applied) = post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(1, dec!(10), dec!(50)), issue(2, dec!(6))],
        ),
    )
    .await;
    let event = original.prepared.pools[0].events[1].event.id;
    let (preview, _) = post(
        &pool,
        &fixture,
        correction(
            &fixture,
            applied.pools[0].calculation_id,
            vec![(event, Some(issue(4, dec!(6))))],
        ),
    )
    .await;
    assert!(preview.prepared.pools[0].accounting.is_empty());
    assert_eq!(
        latest(&pool, &fixture, 3).await.physical[&Location::Unlocated],
        dec!(10)
    );
    assert_eq!(
        latest(&pool, &fixture, 4).await.physical[&Location::Unlocated],
        dec!(4)
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn correcting_only_the_accounting_date_is_not_lost_as_a_zero_cost_change(pool: PgPool) {
    let fixture = super::accounting_tests::setup(&pool, false).await;
    let (original, applied) = post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(1, dec!(10), dec!(50)), issue(2, dec!(6))],
        ),
    )
    .await;
    let event = original.prepared.pools[0].events[1].event.id;
    let mut replacement = issue(2, dec!(6));
    replacement.accounting_date = Some(super::accounting::BusinessDate(
        Date::new(2026, 1, 4).unwrap(),
    ));
    let (preview, applied) = post(
        &pool,
        &fixture,
        correction(
            &fixture,
            applied.pools[0].calculation_id,
            vec![(event, Some(replacement))],
        ),
    )
    .await;
    assert!(preview.prepared.pools[0].accounting.is_empty());
    let (next, _) = post(
        &pool,
        &fixture,
        correction(
            &fixture,
            applied.pools[0].calculation_id,
            vec![(event, Some(issue(2, dec!(5))))],
        ),
    )
    .await;
    assert!(next.prepared.pools[0].accounting.is_empty());
}

#[test]
fn receipt_detail_changes_cannot_supply_costs_and_preserve_every_cost_revision() {
    let original = receipt(1, dec!(100), dec!(500));
    let event = Event {
        id: EventId(1),
        order: EffectiveOrder {
            time: day(1),
            sequence: 1,
            event: EventId(1),
        },
        movement: original.movement,
    };
    let portion = |amount| CostPortion {
        quantity: dec!(100),
        total: crate::column_types::money::money_from_decimal(amount, "EUR").unwrap(),
        finality: CostFinality::Final,
    };
    let revisions = vec![
        ReceiptCostRevision {
            id: 1,
            receipt: event.id,
            previous_revision: None,
            portions: vec![portion(dec!(550))],
            reason: "First accepted cost".into(),
            mode: CorrectionMode::RestateHistory,
        },
        ReceiptCostRevision {
            id: 2,
            receipt: event.id,
            previous_revision: Some(1),
            portions: vec![portion(dec!(600))],
            reason: "Latest accepted cost".into(),
            mode: CorrectionMode::RestateHistory,
        },
    ];
    let destination = Location::Site(RecordIdentity {
        table_id: 10,
        row_id: 20,
    });
    let change = MovementChange::AmendReceiptDetails {
        effective: day(3),
        location: destination,
        accounting_date: None,
    };
    for field in ["portions", "quantity", "amount", "finality"] {
        let mut forged = serde_json::to_value(&change).unwrap();
        forged[field] = serde_json::json!("cost mutation");
        assert!(serde_json::from_value::<MovementChange>(forged).is_err());
    }
    for count in 0..=revisions.len() {
        let mut events = vec![event.clone()];
        let mut costs = revisions[..count].to_vec();
        let retained = serde_json::to_value(&costs).unwrap();
        let corrections = super::movement_corrections::revise(
            Some(7),
            &mut events,
            &mut costs,
            &[MovementCorrection {
                event: event.id,
                expected_calculation: 7,
                change: change.clone(),
            }],
        )
        .unwrap();
        assert_eq!(serde_json::to_value(&costs).unwrap(), retained);
        let Movement::Receipt {
            portions: before, ..
        } = &corrections[0].before.movement
        else {
            panic!("Expected receipt");
        };
        let Movement::Receipt {
            portions: after,
            location,
        } = &events[0].movement
        else {
            panic!("Expected receipt");
        };
        assert_eq!(
            serde_json::to_value(before).unwrap(),
            serde_json::to_value(after).unwrap()
        );
        assert_eq!(*location, destination);
        assert_eq!(events[0].order.time, day(3));
        assert_eq!(events[0].order.sequence, event.order.sequence);
        assert_eq!(events[0].id, event.id);
        if let Some(latest) = costs.last() {
            assert_eq!(
                serde_json::to_value(after).unwrap(),
                serde_json::to_value(&latest.portions).unwrap()
            );
        }
    }
}

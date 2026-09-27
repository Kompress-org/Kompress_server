use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use sqlx::{PgPool, Postgres, Transaction};

use super::calculation::{self, Calculation, Operation};
use super::calculation_tests::{Fixture, activate_fixture, fixture, operation};
use super::model::*;
use super::quantity;
use super::quantity_target::{self, Adoption, TargetSpec};
use super::snapshot::{Inputs, Snapshot};
use crate::quantity_ledger::{PostQuantityEntry, QuantityChange, QuantityType, ledger};

fn entry(profile: &str, name: &str, amount: Decimal) -> PostQuantityEntry {
    PostQuantityEntry {
        profile_name: profile.into(),
        name: name.into(),
        quantity_type: QuantityType::Decimal,
        unit: "kg".into(),
        change: QuantityChange::Add(amount),
    }
}

async fn adopt(
    tx: &mut Transaction<'_, Postgres>,
    fixture: &Fixture,
    name: &str,
    location: Location,
    mode: OpeningMode,
    quantity: Decimal,
) -> Result<i64, tonic::Status> {
    quantity_target::adopt(
        tx,
        fixture.operation,
        Adoption {
            pool_id: fixture.pool_id,
            location,
            target: TargetSpec::Ledger {
                name: name.into(),
                quantity_type: QuantityType::Decimal,
            },
            mode,
            expected_quantity: quantity,
        },
    )
    .await
}

async fn persist_events(
    tx: &mut Transaction<'_, Postgres>,
    fixture: &Fixture,
    snapshot: &Snapshot,
) {
    let replay = snapshot.verify().unwrap();
    for event in snapshot.inputs().events() {
        let quantity = replay.quantity_effects[&event.id]
            .values()
            .map(|quantity| quantity.abs())
            .max()
            .unwrap_or_default();
        let kind = serde_json::to_value(&event.movement).unwrap()["kind"]
            .as_str()
            .unwrap()
            .to_owned();
        sqlx::query(
            "INSERT INTO inventory_events (id, schema_id, pool_id, operation_id, effective_date, effective_sequence, kind, quantity, payload, source_snapshot, actor_id)
             OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5::TEXT::DATE, $6, $7, $8, $9, '{}', $10)",
        ).bind(event.id.0).bind(fixture.operation.schema_id).bind(fixture.pool_id).bind(fixture.operation.id).bind(event.order.time.to_string())
            .bind(i64::try_from(event.order.sequence).unwrap()).bind(kind).bind(quantity).bind(serde_json::to_value(event).unwrap()).bind(fixture.operation.actor_id)
            .execute(&mut **tx).await.unwrap();
    }
}

async fn stage(
    tx: &mut Transaction<'_, Postgres>,
    fixture: &Fixture,
    operation: Operation,
    snapshot: Snapshot,
    target_ids: Vec<i64>,
) -> Calculation {
    let mut dependencies = fixture.dependencies();
    dependencies.quantity_target_ids = target_ids;
    calculation::stage(tx, operation, fixture.pool_id, snapshot, dependencies)
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
async fn attaching_existing_stock_never_posts_it_again_and_retries_are_idempotent(pool: PgPool) {
    let fixture = fixture(&pool).await;
    ledger::post_quantity_entry(&pool, entry("inventory_first", "stock", dec!(10)))
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let target = adopt(
        &mut tx,
        &fixture,
        "stock",
        Location::Unlocated,
        OpeningMode::AttachExistingQuantity,
        dec!(10),
    )
    .await
    .unwrap();
    assert_eq!(
        adopt(
            &mut tx,
            &fixture,
            "stock",
            Location::Unlocated,
            OpeningMode::AttachExistingQuantity,
            dec!(10)
        )
        .await
        .unwrap(),
        target
    );
    let mut events = fixture.snapshot(50).inputs().events().to_vec();
    let portions = match &events[0].movement {
        Movement::Receipt { portions, .. } => portions.clone(),
        _ => unreachable!(),
    };
    events[0].movement = Movement::Opening {
        location: Location::Unlocated,
        portions,
        acquisition_order: events[0].order,
        mode: OpeningMode::AttachExistingQuantity,
    };
    let snapshot = Snapshot::calculate(Inputs::new(fixture.pool.clone(), events, vec![]))
        .unwrap()
        .0;
    persist_events(&mut tx, &fixture, &snapshot).await;
    let calculation = stage(&mut tx, &fixture, fixture.operation, snapshot, vec![target]).await;
    let applied = quantity::apply(&mut tx, fixture.operation, &calculation)
        .await
        .unwrap();
    let retry = quantity::apply(&mut tx, fixture.operation, &calculation)
        .await
        .unwrap();
    assert_eq!(applied.calculation_id, calculation.id);
    assert_eq!(applied.contribution_ids, retry.contribution_ids);
    let (ledger_id, amount, evidence): (Option<i64>, Decimal, serde_json::Value) = sqlx::query_as(
        "SELECT ledger_entry_id, signed_quantity, evidence FROM inventory_quantity_contributions WHERE id = $1",
    ).bind(applied.contribution_ids[0]).fetch_one(&mut *tx).await.unwrap();
    assert!(ledger_id.is_none());
    assert_eq!(amount, Decimal::ZERO);
    assert_eq!(evidence["attached_quantity"], "10");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger")
            .fetch_one(&mut *tx)
            .await
            .unwrap(),
        1
    );
    assert!(
        ledger::post_quantity_entry_in_transaction(
            &mut tx,
            entry("inventory_first", "stock", dec!(1))
        )
        .await
        .is_err()
    );
    assert!(
        super::require_unmanaged_stream(&mut tx, "inventory_first", "stock")
            .await
            .is_err()
    );
    ledger::post_quantity_entry_in_transaction(
        &mut tx,
        entry("inventory_first", "unmanaged", dec!(2)),
    )
    .await
    .unwrap();
    ledger::post_quantity_entry_in_transaction(
        &mut tx,
        entry("inventory_second", "stock", dec!(3)),
    )
    .await
    .unwrap();
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn receipt_and_issue_use_one_net_ledger_change_with_both_event_effects(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    let target = adopt(
        &mut tx,
        &fixture,
        "stock",
        Location::Unlocated,
        OpeningMode::CreateQuantity,
        Decimal::ZERO,
    )
    .await
    .unwrap();
    let mut events = fixture.snapshot(50).inputs().events().to_vec();
    events.push(Event {
        id: EventId(2),
        order: EffectiveOrder {
            time: fixture.pool.cutover,
            sequence: 2,
            event: EventId(2),
        },
        movement: Movement::Issue {
            location: Location::Unlocated,
            quantity: dec!(6),
            kind: OutgoingKind::Delivery,
        },
    });
    let snapshot = Snapshot::calculate(Inputs::new(fixture.pool.clone(), events, vec![]))
        .unwrap()
        .0;
    persist_events(&mut tx, &fixture, &snapshot).await;
    let calculation = stage(&mut tx, &fixture, fixture.operation, snapshot, vec![target]).await;
    let first = quantity::apply(&mut tx, fixture.operation, &calculation)
        .await
        .unwrap();
    let second = quantity::apply(&mut tx, fixture.operation, &calculation)
        .await
        .unwrap();
    assert_eq!(first.contribution_ids, second.contribution_ids);
    let balance = ledger::lock_current_quantity_in_transaction(&mut tx, "inventory_first", "stock")
        .await
        .unwrap()
        .unwrap()
        .balance;
    assert_eq!(balance, dec!(4));
    let evidence: serde_json::Value =
        sqlx::query_scalar("SELECT evidence FROM inventory_quantity_contributions WHERE id = $1")
            .bind(first.contribution_ids[0])
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    assert_eq!(
        evidence["event_changes"],
        json!([{ "event": 1, "quantity": "10" }, { "event": 2, "quantity": "-6" }])
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger")
            .fetch_one(&mut *tx)
            .await
            .unwrap(),
        1
    );
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn mismatched_units_quantities_and_implicit_opening_adoption_are_rejected(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let mut wrong_unit = entry("inventory_first", "legacy", dec!(10));
    wrong_unit.unit = "unit".into();
    ledger::post_quantity_entry(&pool, wrong_unit)
        .await
        .unwrap();
    ledger::post_quantity_entry(&pool, entry("inventory_first", "stock", dec!(10)))
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(
        adopt(
            &mut tx,
            &fixture,
            "legacy",
            Location::Unlocated,
            OpeningMode::AttachExistingQuantity,
            dec!(10)
        )
        .await
        .is_err()
    );
    assert!(
        adopt(
            &mut tx,
            &fixture,
            "stock",
            Location::Unlocated,
            OpeningMode::AttachExistingQuantity,
            dec!(9)
        )
        .await
        .is_err()
    );
    assert!(
        adopt(
            &mut tx,
            &fixture,
            "stock",
            Location::Unlocated,
            OpeningMode::CreateQuantity,
            dec!(10)
        )
        .await
        .is_err()
    );
    let target = adopt(
        &mut tx,
        &fixture,
        "stock",
        Location::Unlocated,
        OpeningMode::AttachExistingQuantity,
        dec!(10),
    )
    .await
    .unwrap();
    let snapshot = fixture.snapshot(50);
    persist_events(&mut tx, &fixture, &snapshot).await;
    let calculation = stage(&mut tx, &fixture, fixture.operation, snapshot, vec![target]).await;
    assert!(
        quantity::apply(&mut tx, fixture.operation, &calculation)
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM inventory_quantity_contributions")
            .fetch_one(&mut *tx)
            .await
            .unwrap(),
        0
    );
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn a_later_target_failure_rolls_back_earlier_quantity_effects_to_savepoint(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    let first = adopt(
        &mut tx,
        &fixture,
        "a_stock",
        Location::Unlocated,
        OpeningMode::CreateQuantity,
        Decimal::ZERO,
    )
    .await
    .unwrap();
    let location = Location::Site(fixture.pool.item);
    let second = adopt(
        &mut tx,
        &fixture,
        "z_stock",
        location,
        OpeningMode::CreateQuantity,
        Decimal::ZERO,
    )
    .await
    .unwrap();
    let mut events = fixture.snapshot(50).inputs().events().to_vec();
    events.push(Event {
        id: EventId(2),
        order: EffectiveOrder {
            time: fixture.pool.cutover,
            sequence: 2,
            event: EventId(2),
        },
        movement: Movement::Transfer {
            from: Location::Unlocated,
            to: location,
            quantity: dec!(4),
        },
    });
    let snapshot = Snapshot::calculate(Inputs::new(fixture.pool.clone(), events, vec![]))
        .unwrap()
        .0;
    persist_events(&mut tx, &fixture, &snapshot).await;
    let calculation = stage(
        &mut tx,
        &fixture,
        fixture.operation,
        snapshot,
        vec![first, second],
    )
    .await;
    // Deliberate corrupt external balance to exercise rollback after a_stock was posted.
    sqlx::query("INSERT INTO quantity_ledger (schema_id, name, quantity_type, unit, added_amount, balance) VALUES ($1, 'z_stock', 2, 'kg', 5, 5)")
        .bind(fixture.operation.schema_id).execute(&mut *tx).await.unwrap();
    assert!(
        quantity::apply(&mut tx, fixture.operation, &calculation)
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger WHERE name = 'a_stock'")
            .fetch_one(&mut *tx)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM inventory_quantity_contributions")
            .fetch_one(&mut *tx)
            .await
            .unwrap(),
        0
    );
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn cost_only_correction_keeps_the_original_quantity_entries(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    let target = adopt(
        &mut tx,
        &fixture,
        "stock",
        Location::Unlocated,
        OpeningMode::CreateQuantity,
        Decimal::ZERO,
    )
    .await
    .unwrap();
    let snapshot = fixture.snapshot(50);
    persist_events(&mut tx, &fixture, &snapshot).await;
    let original = stage(&mut tx, &fixture, fixture.operation, snapshot, vec![target]).await;
    quantity::apply(&mut tx, fixture.operation, &original)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    activate_fixture(&pool, &original).await;
    let operation = operation(
        &pool,
        fixture.operation.schema_id,
        fixture.operation.actor_id,
    )
    .await;
    let revision = ReceiptCostRevision {
        id: 1,
        receipt: EventId(1),
        previous_revision: None,
        portions: vec![CostPortion {
            quantity: dec!(10),
            total: crate::column_types::money::IsoMoney::from_decimal(
                dec!(60),
                rusty_money::iso::EUR,
            ),
            finality: CostFinality::Final,
        }],
        reason: "Accepted additional acquisition cost".into(),
        mode: CorrectionMode::RestateHistory,
    };
    let corrected = Snapshot::calculate(Inputs::new(
        fixture.pool.clone(),
        original.snapshot.inputs().events().to_vec(),
        vec![revision],
    ))
    .unwrap()
    .0;
    let mut tx = pool.begin().await.unwrap();
    let correction = stage(&mut tx, &fixture, operation, corrected, vec![target]).await;
    quantity::apply(&mut tx, operation, &correction)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM quantity_ledger")
            .fetch_one(&mut *tx)
            .await
            .unwrap(),
        1
    );
    let (entry, delta): (Option<i64>, Decimal) = sqlx::query_as("SELECT ledger_entry_id, signed_quantity FROM inventory_quantity_contributions WHERE calculation_id = $1")
        .bind(correction.id).fetch_one(&mut *tx).await.unwrap();
    assert!(entry.is_none());
    assert_eq!(delta, Decimal::ZERO);
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn adoption_invalidates_an_earlier_preview(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    let calculation = stage(
        &mut tx,
        &fixture,
        fixture.operation,
        fixture.snapshot(50),
        vec![],
    )
    .await;
    adopt(
        &mut tx,
        &fixture,
        "stock",
        Location::Unlocated,
        OpeningMode::CreateQuantity,
        Decimal::ZERO,
    )
    .await
    .unwrap();
    assert!(
        calculation::check_preview_current(&mut tx, &calculation)
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn adoption_and_a_racing_generic_write_cannot_both_accept_the_old_balance(pool: PgPool) {
    let fixture = fixture(&pool).await;
    ledger::post_quantity_entry(&pool, entry("inventory_first", "stock", dec!(10)))
        .await
        .unwrap();
    let adoption = async {
        let mut tx = pool.begin().await.unwrap();
        let result = adopt(
            &mut tx,
            &fixture,
            "stock",
            Location::Unlocated,
            OpeningMode::AttachExistingQuantity,
            dec!(10),
        )
        .await;
        if result.is_ok() {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
        result
    };
    let write = ledger::post_quantity_entry(&pool, entry("inventory_first", "stock", dec!(1)));
    let (adopted, written) = tokio::join!(adoption, write);
    assert_ne!(adopted.is_ok(), written.is_ok());
    let balance = ledger::get_current_quantity(&pool, "inventory_first", "stock")
        .await
        .unwrap()
        .balance;
    assert_eq!(balance, if adopted.is_ok() { dec!(10) } else { dec!(11) });
}

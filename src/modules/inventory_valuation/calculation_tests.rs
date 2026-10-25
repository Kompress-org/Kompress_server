use jiff::civil::Date;
use rust_decimal_macros::dec;
use rusty_money::iso;
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use super::calculation::{self, Dependencies, HistoricalRevision, Operation, SourceDependency};
use super::configuration_tests::{save, settings_request, setup};
use super::model::*;
use super::snapshot::{Inputs, Snapshot};
use crate::column_types::money::IsoMoney;

pub(super) struct Fixture {
    pub operation: Operation,
    pub pool_id: i64,
    pub pool: Pool,
    pub source: SourceDependency,
}

impl Fixture {
    pub fn snapshot(&self, amount: i64) -> Snapshot {
        let event = Event {
            id: EventId(1),
            order: EffectiveOrder {
                time: self.pool.cutover,
                sequence: 1,
                event: EventId(1),
            },
            movement: Movement::Receipt {
                location: Location::Unlocated,
                portions: vec![CostPortion {
                    quantity: dec!(10),
                    total: IsoMoney::from_decimal(amount.into(), iso::EUR),
                    finality: CostFinality::Final,
                }],
            },
        };
        Snapshot::calculate(Inputs::new(self.pool.clone(), vec![event], vec![]))
            .unwrap()
            .0
    }

    pub fn dependencies(&self) -> Dependencies {
        Dependencies {
            sources: vec![self.source.clone()],
            bindings: vec![],
            quantity_target_ids: vec![],
        }
    }
}

pub(super) async fn operation(pool: &PgPool, schema_id: i64, actor_id: Uuid) -> Operation {
    let id = sqlx::query_scalar(
        "INSERT INTO inventory_operations (schema_id, actor_id, request_key, request_fingerprint, operation_kind, reason, result)
         VALUES ($1, $2, $3, 'test-input', 'post', 'Calculation repository fixture', '{}') RETURNING id",
    ).bind(schema_id).bind(actor_id).bind(Uuid::new_v4()).fetch_one(pool).await.unwrap();
    Operation {
        schema_id,
        actor_id,
        id,
    }
}

pub(super) async fn fixture(pool: &PgPool) -> Fixture {
    let (_db, actor) = setup(pool).await;
    save(pool, actor, settings_request("inventory_first", "EUR"))
        .await
        .unwrap();
    let schema_id: i64 =
        sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'inventory_first'")
            .fetch_one(pool)
            .await
            .unwrap();
    let table_id: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = 'inventory_settings'",
    ).bind(schema_id).fetch_one(pool).await.unwrap();
    let (row_id, revision): (i64, i64) =
        sqlx::query_as("SELECT id, row_revision FROM inventory_settings WHERE schema_id = $1")
            .bind(schema_id)
            .fetch_one(pool)
            .await
            .unwrap();
    let pool_id = sqlx::query_scalar(
        "INSERT INTO inventory_pools (schema_id, item_table_id, item_row_id, base_unit, currency) VALUES ($1, $2, $3, 'kg', 'EUR') RETURNING id",
    ).bind(schema_id).bind(table_id).bind(row_id).fetch_one(pool).await.unwrap();
    let item = RecordIdentity { table_id, row_id };
    Fixture {
        operation: operation(pool, schema_id, actor).await,
        pool_id,
        pool: Pool {
            profile_id: schema_id,
            item,
            unit: "kg".into(),
            currency: iso::EUR,
            cutover: EffectiveTime::Date(Date::new(2026, 1, 1).unwrap()),
        },
        source: SourceDependency {
            deleted: false,
            source: item,
            revision,
        },
    }
}

#[sqlx::test(migrations = false)]
async fn staged_calculation_is_durable_idempotent_and_does_not_publish_stock(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    let first = calculation::stage(
        &mut tx,
        fixture.operation,
        fixture.pool_id,
        fixture.snapshot(50),
        fixture.dependencies(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    let retry = calculation::stage(
        &mut tx,
        fixture.operation,
        fixture.pool_id,
        fixture.snapshot(50),
        fixture.dependencies(),
    )
    .await
    .unwrap();
    assert_eq!(retry.id, first.id);
    assert_eq!(retry.state, CalculationState::Ready);
    assert_eq!(retry.impact["accounting_effects"][0]["kind"], "receipt");
    assert_eq!(
        retry.impact["accounting_effects"][0]["carrying_delta"]["amount"],
        "50.00"
    );
    assert_eq!(
        retry.snapshot.saved_projection(),
        first.snapshot.saved_projection()
    );
    calculation::check_preview_current(&mut tx, &retry)
        .await
        .unwrap();
    assert_eq!(
        calculation::stage(
            &mut tx,
            fixture.operation,
            fixture.pool_id,
            fixture.snapshot(60),
            fixture.dependencies()
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::AlreadyExists
    );
    tx.rollback().await.unwrap();
    let active: Option<i64> =
        sqlx::query_scalar("SELECT active_calculation_id FROM inventory_pools WHERE id = $1")
            .bind(fixture.pool_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(active.is_none());
    for table in [
        "inventory_events",
        "inventory_quantity_contributions",
        "inventory_accounting_obligations",
    ] {
        let count: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(count, 0);
    }
    let mut connection = pool.acquire().await.unwrap();
    assert!(
        calculation::historical(
            &mut connection,
            fixture.operation.schema_id,
            fixture.pool_id,
            HistoricalRevision::Recorded(first.id),
            fixture.pool.cutover
        )
        .await
        .is_err()
    );
}

#[sqlx::test(migrations = false)]
async fn rolled_back_preview_leaves_no_calculation(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    let calculated = calculation::stage(
        &mut tx,
        fixture.operation,
        fixture.pool_id,
        fixture.snapshot(50),
        fixture.dependencies(),
    )
    .await
    .unwrap();
    tx.rollback().await.unwrap();
    let mut connection = pool.acquire().await.unwrap();
    assert_eq!(
        calculation::load(
            &mut connection,
            fixture.operation.schema_id,
            fixture.pool_id,
            calculated.id
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::NotFound
    );
}

#[sqlx::test(migrations = false)]
async fn preview_rejects_changed_source_policy_and_pool_generation(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    let calculated = calculation::stage(
        &mut tx,
        fixture.operation,
        fixture.pool_id,
        fixture.snapshot(50),
        fixture.dependencies(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "UPDATE inventory_settings SET row_revision = row_revision + 1 WHERE schema_id = $1",
    )
    .bind(fixture.operation.schema_id)
    .execute(&mut *tx)
    .await
    .unwrap();
    assert_eq!(
        calculation::check_preview_current(&mut tx, &calculated)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO inventory_policy_revisions (schema_id, settings_id, source_revision, policy_version, fingerprint, snapshot, accepted_by)
         SELECT schema_id, settings_id, source_revision, policy_version, fingerprint, snapshot, accepted_by FROM inventory_policy_revisions WHERE id = $1",
    ).bind(calculated.policy_revision_id).execute(&mut *tx).await.unwrap();
    assert_eq!(
        calculation::check_preview_current(&mut tx, &calculated)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(
        "UPDATE inventory_pools SET generation = 1, active_calculation_id = $1 WHERE id = $2",
    )
    .bind(calculated.id)
    .bind(fixture.pool_id)
    .execute(&mut *tx)
    .await
    .unwrap();
    assert_eq!(
        calculation::check_preview_current(&mut tx, &calculated)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    calculation::check_preview_current(&mut tx, &calculated)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn concurrent_retries_save_one_calculation(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let run = || async {
        let mut tx = pool.begin().await.unwrap();
        let result = calculation::stage(
            &mut tx,
            fixture.operation,
            fixture.pool_id,
            fixture.snapshot(50),
            fixture.dependencies(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        result.id
    };
    let (first, second) = tokio::join!(run(), run());
    assert_eq!(first, second);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM inventory_calculations")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

#[sqlx::test(migrations = false)]
async fn retained_calculations_are_profile_scoped_and_detect_corruption(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let other_profile: i64 =
        sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'inventory_second'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let wrong_actor = Operation {
        actor_id: Uuid::new_v4(),
        ..fixture.operation
    };
    assert_eq!(
        calculation::stage(
            &mut tx,
            wrong_actor,
            fixture.pool_id,
            fixture.snapshot(50),
            fixture.dependencies()
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::NotFound
    );
    let calculated = calculation::stage(
        &mut tx,
        fixture.operation,
        fixture.pool_id,
        fixture.snapshot(50),
        fixture.dependencies(),
    )
    .await
    .unwrap();
    assert_eq!(
        calculation::load(&mut tx, other_profile, fixture.pool_id, calculated.id)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    sqlx::query("UPDATE inventory_calculations SET dependencies = $1 WHERE id = $2")
        .bind(json!({ "sources": [], "bindings": [], "quantity_target_ids": [] }))
        .bind(calculated.id)
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(
        calculation::load(
            &mut tx,
            fixture.operation.schema_id,
            fixture.pool_id,
            calculated.id
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::DataLoss
    );
    tx.rollback().await.unwrap();
}

// Activation here is only a fixture for historical reads, not a posting service.
pub(super) async fn activate_fixture(pool: &PgPool, calculation: &calculation::Calculation) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("UPDATE inventory_calculations SET state = 'superseded' WHERE id = $1")
        .bind(calculation.previous_id)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE inventory_calculations SET state = 'active', activated_at = now() WHERE id = $1",
    )
    .bind(calculation.id)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("UPDATE inventory_pools SET generation = generation + 1, active_calculation_id = $1 WHERE id = $2").bind(calculation.id).bind(calculation.pool_id).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn historical_reads_select_original_or_latest_without_overwriting_prior_results(
    pool: PgPool,
) {
    let fixture = fixture(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    let original = calculation::stage(
        &mut tx,
        fixture.operation,
        fixture.pool_id,
        fixture.snapshot(50),
        fixture.dependencies(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    activate_fixture(&pool, &original).await;
    let correction = operation(
        &pool,
        fixture.operation.schema_id,
        fixture.operation.actor_id,
    )
    .await;
    let mut tx = pool.begin().await.unwrap();
    let revision = ReceiptCostRevision {
        id: 1,
        receipt: EventId(1),
        previous_revision: None,
        portions: vec![CostPortion {
            quantity: dec!(10),
            total: IsoMoney::from_decimal(dec!(60), iso::EUR),
            finality: CostFinality::Final,
        }],
        reason: "Final supplier cost".into(),
        mode: CorrectionMode::RestateHistory,
    };
    let corrected = Snapshot::calculate(Inputs::new(
        fixture.pool.clone(),
        original.snapshot.inputs().events().to_vec(),
        vec![revision],
    ))
    .unwrap()
    .0;
    let latest = calculation::stage(
        &mut tx,
        correction,
        fixture.pool_id,
        corrected,
        fixture.dependencies(),
    )
    .await
    .unwrap();
    assert_eq!(latest.previous_id, Some(original.id));
    assert_eq!(latest.impact["remaining_carrying_delta"]["amount"], "10.00");
    assert_eq!(latest.impact["physical"], json!([]));
    tx.commit().await.unwrap();
    activate_fixture(&pool, &latest).await;
    let mut connection = pool.acquire().await.unwrap();
    let (_, before) = calculation::historical(
        &mut connection,
        fixture.operation.schema_id,
        fixture.pool_id,
        HistoricalRevision::Recorded(original.id),
        fixture.pool.cutover,
    )
    .await
    .unwrap();
    let (id, after) = calculation::historical(
        &mut connection,
        fixture.operation.schema_id,
        fixture.pool_id,
        HistoricalRevision::LatestCorrected,
        fixture.pool.cutover,
    )
    .await
    .unwrap();
    assert_eq!(id, latest.id);
    assert_eq!(*before.carrying.amount(), dec!(50));
    assert_eq!(*after.carrying.amount(), dec!(60));
    assert_eq!(before.physical, after.physical);
}

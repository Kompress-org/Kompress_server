use common::proto::komp_ac::accounting as book;
use jiff::civil::Date;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

use super::accounting::{self, BusinessDate};
use super::accounting_tests::{correction, setup};
use super::operation_model::OperationState;
use super::operation_tests::{context, issue, movements, post, receipt};
use super::recognition::{self, Request};

fn request(obligation_ids: Vec<i64>) -> Request {
    Request {
        obligation_ids,
        date: BusinessDate(Date::new(2026, 1, 10).unwrap()),
        reason: "Accepted expense recognition".into(),
        adjustment: None,
    }
}

async fn pending(pool: &PgPool, schema_id: i64) -> Vec<i64> {
    sqlx::query_scalar("SELECT id FROM inventory_accounting_obligations WHERE schema_id = $1 AND state = 'pending' ORDER BY id")
        .bind(schema_id).fetch_all(pool).await.unwrap()
}

#[sqlx::test(migrations = false)]
async fn deferred_recognition_retries_once_and_retains_original_cost_evidence(pool: PgPool) {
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
    let (_, corrected) = post(
        &pool,
        &fixture,
        correction(&fixture, original.prepared.pools[0].events[0].event.id),
    )
    .await;
    let accepted = pending(&pool, fixture.operation.schema_id).await;
    let input = request(accepted.clone());
    let key = Uuid::new_v4();
    let preview = recognition::prepare(&pool, &context(&fixture), key, input.clone())
        .await
        .unwrap();
    let retry = recognition::prepare(&pool, &context(&fixture), key, input.clone())
        .await
        .unwrap();
    assert_eq!(
        (preview.run_id, &preview.fingerprint),
        (retry.run_id, &retry.fingerprint)
    );
    let mut changed = input;
    changed.reason = "Different accepted reason".into();
    assert_eq!(
        recognition::prepare(&pool, &context(&fixture), key, changed)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
    assert_eq!(
        recognition::apply(&pool, &context(&fixture), preview.run_id, "wrong")
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let result = recognition::apply(
        &pool,
        &context(&fixture),
        preview.run_id,
        &preview.fingerprint,
    )
    .await
    .unwrap();
    assert_eq!(result.items.len(), 4);
    assert_eq!(
        recognition::apply(
            &pool,
            &context(&fixture),
            preview.run_id,
            &preview.fingerprint
        )
        .await
        .unwrap(),
        result
    );
    assert!(pending(&pool, fixture.operation.schema_id).await.is_empty());
    let asset: Decimal = sqlx::query_scalar("SELECT SUM(CASE line.side WHEN 'debit' THEN line.amount ELSE -line.amount END) FROM journal_lines line JOIN ledger_accounts account ON account.id = line.account_ref WHERE line.schema_id = $1 AND account.full_path = '100' AND line.deleted = FALSE")
        .bind(fixture.operation.schema_id).fetch_one(&pool).await.unwrap();
    assert_eq!(asset, dec!(24));
    let generation: (i64, i64) = sqlx::query_as("SELECT generation, active_calculation_id FROM inventory_pools WHERE schema_id = $1 AND id = $2")
        .bind(fixture.operation.schema_id).bind(fixture.pool_id).fetch_one(&pool).await.unwrap();
    assert_eq!(
        generation,
        (
            corrected.pools[0].generation,
            corrected.pools[0].calculation_id
        )
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM quantity_ledger WHERE name = 'managed_stock'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    let retained: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM inventory_accounting_obligations WHERE schema_id = $1 AND state = 'posted' AND evidence->>'state' = 'pending' AND recognition_date = '2026-01-10'")
        .bind(fixture.operation.schema_id).fetch_one(&pool).await.unwrap();
    assert_eq!(retained, 4);
    let displayed = recognition::get_preview(&pool, &context(&fixture), preview.run_id)
        .await
        .unwrap();
    assert_eq!(displayed.state, OperationState::Applied);
    assert!(
        recognition::cancel(
            &pool,
            &context(&fixture),
            preview.run_id,
            "Cannot undo accounting this way"
        )
        .await
        .is_err()
    );
}

#[sqlx::test(migrations = false)]
async fn changed_costs_invalidate_recognition_and_require_the_complete_pending_chain(pool: PgPool) {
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
    let initial = pending(&pool, fixture.operation.schema_id).await;
    let preview = recognition::prepare(
        &pool,
        &context(&fixture),
        Uuid::new_v4(),
        request(initial.clone()),
    )
    .await
    .unwrap();
    post(
        &pool,
        &fixture,
        correction(&fixture, original.prepared.pools[0].events[0].event.id),
    )
    .await;
    let error = recognition::apply(
        &pool,
        &context(&fixture),
        preview.run_id,
        &preview.fingerprint,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("all pending corrections"));
    assert!(
        recognition::prepare(&pool, &context(&fixture), Uuid::new_v4(), request(initial))
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    recognition::cancel(
        &pool,
        &context(&fixture),
        preview.run_id,
        "Replaced by corrected costs",
    )
    .await
    .unwrap();
    recognition::cancel(
        &pool,
        &context(&fixture),
        preview.run_id,
        "Retry cancellation",
    )
    .await
    .unwrap();
    assert_eq!(
        recognition::get_preview(&pool, &context(&fixture), preview.run_id)
            .await
            .unwrap()
            .state,
        OperationState::Cancelled
    );
    assert_eq!(pending(&pool, fixture.operation.schema_id).await.len(), 4);
    let fresh = recognition::prepare(
        &pool,
        &context(&fixture),
        Uuid::new_v4(),
        request(pending(&pool, fixture.operation.schema_id).await),
    )
    .await
    .unwrap();
    recognition::apply(&pool, &context(&fixture), fresh.run_id, &fresh.fingerprint)
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
async fn competing_recognition_runs_cannot_post_the_same_obligations(pool: PgPool) {
    let fixture = setup(&pool, true).await;
    post(
        &pool,
        &fixture,
        movements(&fixture, vec![receipt(1, dec!(10), dec!(50))]),
    )
    .await;
    let input = request(pending(&pool, fixture.operation.schema_id).await);
    let first = recognition::prepare(&pool, &context(&fixture), Uuid::new_v4(), input.clone())
        .await
        .unwrap();
    let second = recognition::prepare(&pool, &context(&fixture), Uuid::new_v4(), input)
        .await
        .unwrap();
    let actor = context(&fixture);
    let (first_result, second_result) = tokio::join!(
        recognition::apply(&pool, &actor, first.run_id, &first.fingerprint),
        recognition::apply(&pool, &actor, second.run_id, &second.fingerprint),
    );
    assert_ne!(first_result.is_ok(), second_result.is_ok());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM inventory_recognition_items")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

#[sqlx::test(migrations = false)]
async fn failure_in_later_recognition_rolls_back_earlier_journals_and_all_states(pool: PgPool) {
    let fixture = setup(&pool, true).await;
    post(
        &pool,
        &fixture,
        movements(
            &fixture,
            vec![receipt(1, dec!(10), dec!(50)), issue(2, dec!(6))],
        ),
    )
    .await;
    let ids = pending(&pool, fixture.operation.schema_id).await;
    let preview = recognition::prepare(
        &pool,
        &context(&fixture),
        Uuid::new_v4(),
        request(ids.clone()),
    )
    .await
    .unwrap();
    crate::modules::accounting::post_journal_for_actor(
        &pool,
        book::PostJournalRequest {
            profile_name: "inventory_first".into(),
            journal_name: accounting::journal_name(ids[1]).unwrap(),
            currency: "EUR".into(),
            accounting_date: "2026-01-10".into(),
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
        recognition::apply(
            &pool,
            &context(&fixture),
            preview.run_id,
            &preview.fingerprint
        )
        .await
        .is_err()
    );
    assert_eq!(pending(&pool, fixture.operation.schema_id).await, ids);
    assert_eq!(
        recognition::get_preview(&pool, &context(&fixture), preview.run_id)
            .await
            .unwrap()
            .state,
        OperationState::Ready
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM inventory_recognition_items")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

#[sqlx::test(migrations = false)]
async fn recognition_checks_actor_profile_and_business_date(pool: PgPool) {
    let fixture = setup(&pool, true).await;
    post(
        &pool,
        &fixture,
        movements(&fixture, vec![receipt(2, dec!(10), dec!(50))]),
    )
    .await;
    let input = request(pending(&pool, fixture.operation.schema_id).await);
    let mut too_early = input.clone();
    too_early.date = BusinessDate(Date::new(2026, 1, 1).unwrap());
    assert_eq!(
        recognition::prepare(&pool, &context(&fixture), Uuid::new_v4(), too_early)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    let preview = recognition::prepare(&pool, &context(&fixture), Uuid::new_v4(), input)
        .await
        .unwrap();
    let mut actor = context(&fixture);
    actor.profile_name = "inventory_second";
    assert!(
        recognition::get_preview(&pool, &actor, preview.run_id)
            .await
            .is_err()
    );
    actor.profile_name = "inventory_first";
    actor.actor_id = Uuid::new_v4();
    assert_eq!(
        recognition::apply(&pool, &actor, preview.run_id, &preview.fingerprint)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    assert_eq!(pending(&pool, fixture.operation.schema_id).await.len(), 1);
}

#[sqlx::test(migrations = false)]
async fn corrections_after_recognition_create_only_new_pending_deltas(pool: PgPool) {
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
    let first = recognition::prepare(
        &pool,
        &context(&fixture),
        Uuid::new_v4(),
        request(pending(&pool, fixture.operation.schema_id).await),
    )
    .await
    .unwrap();
    recognition::apply(&pool, &context(&fixture), first.run_id, &first.fingerprint)
        .await
        .unwrap();
    post(
        &pool,
        &fixture,
        correction(&fixture, original.prepared.pools[0].events[0].event.id),
    )
    .await;
    let amounts: Vec<Decimal> = sqlx::query_scalar("SELECT amount FROM inventory_accounting_obligations WHERE schema_id = $1 AND state = 'pending' ORDER BY id")
        .bind(fixture.operation.schema_id).fetch_all(&pool).await.unwrap();
    assert_eq!(amounts, vec![dec!(10), dec!(-6)]);
    let second = recognition::prepare(
        &pool,
        &context(&fixture),
        Uuid::new_v4(),
        request(pending(&pool, fixture.operation.schema_id).await),
    )
    .await
    .unwrap();
    recognition::apply(
        &pool,
        &context(&fixture),
        second.run_id,
        &second.fingerprint,
    )
    .await
    .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        4
    );
    assert!(pending(&pool, fixture.operation.schema_id).await.is_empty());
}

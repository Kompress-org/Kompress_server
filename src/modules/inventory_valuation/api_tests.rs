use common::proto::kompress::{
    inventory_valuation as wire, table_definition as td, tables_data as data,
};
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use rust_decimal_macros::dec;
use sqlx::PgPool;
use std::collections::HashMap;
use uuid::Uuid;

use super::configuration_tests::{save, settings_request};
use super::model::*;
use super::operation_model::{EventDraft, ManualRequest, OperationKind, PoolChange};
use super::{api, api_contract, operations};
use crate::capabilities::contracts::OperationContext;
use crate::column_types::money::IsoMoney;
use jiff::civil::Date;

pub(super) async fn setup(pool: &PgPool) -> (OperationContext<'static>, wire::CreatePoolRequest) {
    let (db, _) = super::configuration_tests::setup(pool).await;
    let actor: Uuid = sqlx::query_scalar("INSERT INTO users (username, role, phone_country) VALUES ('inventory_operator', 'accountant', 'SK') RETURNING id")
        .fetch_one(pool).await.unwrap();
    for action in ["read", "insert", "update", "delete"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:inventory_first/*', $1)")
            .bind(action).execute(pool).await.unwrap();
    }
    match crate::auth::rbac::init_rbac(pool).await {
        Ok(()) => {}
        Err(crate::auth::error::AuthError::ConfigError(message))
            if message == "RBAC already initialized" =>
        {
            crate::auth::rbac::reload(pool).await.unwrap()
        }
        Err(error) => panic!("{error}"),
    }
    save(pool, actor, settings_request("inventory_first", "EUR"))
        .await
        .unwrap();
    let schema: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'inventory_first'")
        .fetch_one(pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    crate::ledgers::numeric::provision_quantity_ledger_system_table(
        &mut tx,
        schema,
        "inventory_first",
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    sqlx::query("CREATE SCHEMA IF NOT EXISTS inventory_first")
        .execute(pool)
        .await
        .unwrap();
    crate::table_definition::post_table_definition(
        &db,
        td::PostTableDefinitionRequest {
            profile_name: "inventory_first".into(),
            table_name: "items".into(),
            columns: vec![
                td::ColumnDefinition {
                    name: "Label".into(),
                    field_type: "text".into(),
                    ..Default::default()
                },
                td::ColumnDefinition {
                    name: "stock".into(),
                    field_type: "numeric".into(),
                    quantity_ledger: true,
                    ..Default::default()
                },
            ],
            row_display_columns: vec!["Label".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let table: i64 = sqlx::query_scalar("SELECT id FROM active_table_definitions WHERE schema_id = (SELECT id FROM schemas WHERE name = 'inventory_first') AND table_name = 'items'")
        .fetch_one(pool).await.unwrap();
    let row = save(
        pool,
        actor,
        data::PostTableDataRequest {
            profile_name: "inventory_first".into(),
            table_name: "items".into(),
            data: HashMap::from([(
                "Label".into(),
                Value {
                    kind: Some(Kind::Text("Stock item".into())),
                },
            )]),
        },
    )
    .await
    .unwrap();
    (
        OperationContext {
            actor_id: actor,
            role: "accountant",
            profile_name: "inventory_first",
        },
        wire::CreatePoolRequest {
            profile_name: "inventory_first".into(),
            request_key: Uuid::new_v4().to_string(),
            item: Some(wire::RecordReference {
                table_id: table.to_string(),
                row_id: row.inserted_id.to_string(),
            }),
            unit: "kg".into(),
            ledger_name: "public_stock".into(),
            existing_quantity: "0".into(),
            quantity_type: wire::StockQuantityType::Decimal as i32,
            reason: "Accept inventory control for this stock".into(),
            column_target: None,
        },
    )
}

fn entry_draft(day: i8, quantity: rust_decimal::Decimal, amount: Option<rust_decimal::Decimal>) -> EventDraft {
    EventDraft {
        reserved_id: None,
        replaces: None,
        effective: EffectiveTime::Date(Date::new(2026, 1, day).unwrap()),
        sequence: 1,
        movement: match amount {
            Some(total) => Movement::Receipt {
                location: Location::Unlocated,
                portions: vec![CostPortion {
                    quantity,
                    total: IsoMoney::from_decimal(total, rusty_money::iso::EUR),
                    finality: CostFinality::Final,
                }],
            },
            None => Movement::Issue {
                location: Location::Unlocated,
                quantity,
                kind: OutgoingKind::Delivery,
            },
        },
        external_identity: None,
        accounting_date: None,
    }
}

async fn accept_manual(
    pool: &PgPool,
    actor: &OperationContext<'_>,
    request: ManualRequest,
) -> wire::OperationPreview {
    let preview = operations::prepare(pool, actor, Uuid::new_v4(), request)
        .await
        .unwrap();
    let result = api::preview(pool, actor, preview.clone()).await.unwrap();
    operations::apply(pool, actor, preview.operation_id, &preview.fingerprint)
        .await
        .unwrap();
    result
}

async fn accept(
    pool: &PgPool,
    actor: &OperationContext<'_>,
    input: wire::PreviewRequest,
) -> wire::OperationPreview {
    let key = api_contract::key(&input.request_key).unwrap();
    let preview = operations::prepare(pool, actor, key, api_contract::request(input).unwrap())
        .await
        .unwrap();
    let result = api::preview(pool, actor, preview.clone()).await.unwrap();
    operations::apply(pool, actor, preview.operation_id, &preview.fingerprint)
        .await
        .unwrap();
    result
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn public_stock_flow_creates_previews_posts_and_explains_corrected_and_recorded_history(
    pool: PgPool,
) {
    let (actor, creation) = setup(&pool).await;
    let stock = api::create_pool(&pool, &actor, creation.clone())
        .await
        .unwrap();
    assert_eq!(
        api::create_pool(&pool, &actor, creation).await.unwrap().id,
        stock.id
    );
    let pool_id: i64 = stock.id.parse().unwrap();
    let original = accept_manual(
        &pool,
        &actor,
        ManualRequest {
            kind: OperationKind::PostMovements,
            reason: "Receive and deliver".into(),
            pools: vec![PoolChange {
                corrections: vec![],
                pool_id,
                events: vec![
                    entry_draft(1, dec!(10), Some(dec!(50))),
                    entry_draft(2, dec!(6), None),
                ],
                costs: vec![],
            }],
        },
    )
    .await;
    assert_eq!(original.pools[0].after.as_ref().unwrap().carrying, "20.00");
    assert_eq!(
        original.pools[0].movements[0]
            .after
            .as_ref()
            .unwrap()
            .carrying,
        "30.00"
    );
    let receipt = &original.pools[0].events[0].event_id;
    let corrected = accept(
        &pool,
        &actor,
        wire::PreviewRequest {
            profile_name: actor.profile_name.into(),
            request_key: Uuid::new_v4().to_string(),
            kind: wire::OperationKind::AcceptCosts as i32,
            reason: "Final freight cost".into(),
            pools: vec![wire::PoolChange {
                pool_id: stock.id.clone(),
                costs: vec![wire::CostCorrection {
                    receipt_event_id: receipt.clone(),
                    previous_revision_id: String::new(),
                    portions: vec![wire::CostPortion {
                        quantity: "10".into(),
                        total: Some(common::proto::kompress::common::Money { amount: "60".into(), currency: "EUR".into() }),
                        finality: wire::Finality::Final as i32,
                        ..Default::default()
                    }],
                    reason: "Additional acquisition charge".into(),
                    mode: wire::CorrectionMode::RestateHistory as i32,
                }],
            }],
        },
    )
    .await;
    assert_eq!(corrected.pools[0].after.as_ref().unwrap().carrying, "24.00");
    let query = wire::PositionRequest {
        profile_name: actor.profile_name.into(),
        pool_id: stock.id.clone(),
        calculation_id: String::new(),
        cutoff: None,
    };
    let current = api::position(&pool, &actor, query.clone()).await.unwrap();
    assert_eq!(current.remaining.as_ref().unwrap().carrying, "24.00");
    assert_eq!(current.physical[0].quantity, "4");
    assert_eq!(
        current.movements[1].allocations[0]
            .amounts
            .as_ref()
            .unwrap()
            .carrying,
        "36.00"
    );
    let recorded = api::position(
        &pool,
        &actor,
        wire::PositionRequest {
            calculation_id: original.pools[0].calculation_id.clone(),
            ..query.clone()
        },
    )
    .await
    .unwrap();
    assert_eq!(recorded.remaining.as_ref().unwrap().carrying, "20.00");
    let workspace = api::workspace(&pool, &actor).await.unwrap();
    assert_eq!(workspace.pools.len(), 1);
    assert_eq!(workspace.operations.len(), 2);
    assert!(
        workspace
            .item_tables
            .iter()
            .any(|table| table.name == "items")
    );
    let mut cross_profile = OperationContext {
        actor_id: actor.actor_id,
        role: actor.role,
        profile_name: "inventory_second",
    };
    assert!(
        api::position(&pool, &cross_profile, query.clone())
            .await
            .is_err()
    );
    cross_profile.profile_name = actor.profile_name;
    cross_profile.actor_id = Uuid::new_v4();
    assert_eq!(
        api::position(&pool, &cross_profile, query)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn public_opening_adoption_attaches_existing_quantity_without_reposting_it(pool: PgPool) {
    let (actor, mut creation) = setup(&pool).await;
    let mut missing_source = creation.clone();
    missing_source.ledger_name.clear();
    assert_eq!(
        api::create_pool(&pool, &actor, missing_source)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    let mut tx = pool.begin().await.unwrap();
    crate::ledgers::numeric::ledger::post_quantity_entry_in_transaction(
        &mut tx,
        crate::ledgers::numeric::QuantityEntry {
            source: None,
            corrects_entry_id: None,
            profile_name: actor.profile_name.into(),
            name: creation.ledger_name.clone(),
            kind: crate::ledgers::numeric::QuantityKind::Decimal,
            unit: "kg".into(),
            change: crate::ledgers::numeric::QuantityChange::Add(dec!(10)),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    creation.existing_quantity = "9".into();
    assert!(
        api::create_pool(&pool, &actor, creation.clone())
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM stock_pools")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    creation.existing_quantity = "10".into();
    let stock = api::create_pool(&pool, &actor, creation).await.unwrap();
    let pool_id: i64 = stock.id.parse().unwrap();
    let effective = EffectiveTime::Date(Date::new(2026, 1, 1).unwrap());
    let opening = EventDraft {
        reserved_id: None,
        replaces: None,
        effective,
        sequence: 1,
        movement: Movement::Opening {
            location: Location::Unlocated,
            portions: vec![CostPortion {
                quantity: dec!(10),
                total: IsoMoney::from_decimal(dec!(50), rusty_money::iso::EUR),
                finality: CostFinality::Final,
            }],
            mode: OpeningMode::AttachExistingQuantity,
            acquisition_order: EffectiveOrder {
                time: effective,
                sequence: 1,
                event: EventId(0),
            },
        },
        external_identity: None,
        accounting_date: None,
    };
    accept_manual(
        &pool,
        &actor,
        ManualRequest {
            kind: OperationKind::Opening,
            reason: "Existing quantities with opening cost".into(),
            pools: vec![PoolChange {
                corrections: vec![],
                pool_id,
                events: vec![opening],
                costs: vec![],
            }],
        },
    )
    .await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM quantity_ledger WHERE name = 'public_stock'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
}

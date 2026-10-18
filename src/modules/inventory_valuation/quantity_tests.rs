use crate::quantity_ledger::QuantityAmount;
use sqlx::PgPool;

#[sqlx::test(migrations = false)]
async fn inventory_adoption_does_not_block_erp_quantities(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    let entry = crate::quantity_ledger::post_quantity_entry(
        &pool,
        crate::quantity_ledger::PostQuantityEntry {
            profile_name: actor.profile_name.into(),
            name: stock.ledger_name,
            quantity_type: crate::quantity_ledger::QuantityType::Decimal,
            unit: "kg".into(),
            change: crate::quantity_ledger::QuantityChange::Subtract(QuantityAmount::Quantity(rust_decimal::Decimal::ONE)),
        },
    )
    .await
    .unwrap();
    assert_eq!(entry.balance, QuantityAmount::Quantity(-rust_decimal::Decimal::ONE));
}

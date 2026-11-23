use sqlx::PgPool;

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn inventory_adoption_does_not_block_erp_quantities(pool: PgPool) {
    let (actor, setup) = super::api_tests::setup(&pool).await;
    let stock = super::api::create_pool(&pool, &actor, setup).await.unwrap();
    let entry = crate::ledgers::numeric::post_quantity_entry(
        &pool,
        crate::ledgers::numeric::QuantityEntry {
            source: None,
            corrects_entry_id: None,
            profile_name: actor.profile_name.into(),
            name: stock.ledger_name,
            kind: crate::ledgers::numeric::QuantityKind::Decimal,
            unit: "kg".into(),
            change: crate::ledgers::numeric::QuantityChange::Subtract(rust_decimal::Decimal::ONE),
        },
    )
    .await
    .unwrap();
    assert_eq!(entry.balance, -rust_decimal::Decimal::ONE);
}

use server::db::DatabaseContext;
use crate::common::{setup_isolated_db, test_profile_name};
use rust_decimal_macros::dec;
use server::quantity_ledger::{
    PostQuantityEntry, QuantityChange, QuantityType, get_current_quantity, post_quantity_entry,
    provision_quantity_ledger_system_table,
};
use sqlx::Row;
use tonic::Code;

async fn setup_quantity_ledger() -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_one(&pool)
        .await
        .expect("quantity test profile must exist");
    let mut tx = pool
        .begin()
        .await
        .expect("quantity provisioning transaction must start");
    provision_quantity_ledger_system_table(&mut tx, schema_id, &profile_name)
        .await
        .expect("quantity ledger must be provisioned");
    tx.commit()
        .await
        .expect("quantity provisioning must commit");
    (pool, profile_name)
}

fn entry(
    profile_name: &str,
    name: &str,
    quantity_type: QuantityType,
    unit: &str,
    change: QuantityChange,
) -> PostQuantityEntry {
    PostQuantityEntry {
        profile_name: profile_name.to_string(),
        name: name.to_string(),
        quantity_type,
        unit: unit.to_string(),
        change,
    }
}

#[tokio::test]
#[serial]
async fn quantity_entries_keep_running_balance_in_one_system_table() {
    let (pool, profile_name) = setup_quantity_ledger().await;

    let first = post_quantity_entry(
        &pool,
        entry(
            &profile_name,
            "steel",
            QuantityType::Decimal,
            "kg",
            QuantityChange::Add(dec!(100)),
        ),
    )
    .await
    .expect("first quantity addition must post");
    assert_eq!(first.balance, dec!(100));

    let second = post_quantity_entry(
        &pool,
        entry(
            &profile_name,
            "steel",
            QuantityType::Decimal,
            "kg",
            QuantityChange::Subtract(dec!(20)),
        ),
    )
    .await
    .expect("quantity subtraction must post");
    assert_eq!(second.balance, dec!(80));
    assert_eq!(second.subtract, Some(dec!(20)));
    assert_eq!(second.add, None);

    let current = get_current_quantity(&pool, &profile_name, "steel")
        .await
        .expect("current quantity must be readable");
    assert_eq!(current.id, second.id);
    assert_eq!(current.balance, dec!(80));

    let metadata = sqlx::query(
        r#"SELECT definition.table_kind, definition.row_display_columns
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = 'quantity_ledger'"#,
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("quantity ledger metadata must exist");
    assert_eq!(metadata.get::<String, _>("table_kind"), "system");
    assert_eq!(
        metadata.get::<Vec<String>, _>("row_display_columns"),
        ["name"]
    );

    let indexed_jobs = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM search_index_outbox WHERE profile_name = $1 AND table_name = 'quantity_ledger'",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("quantity search jobs must be countable");
    assert_eq!(indexed_jobs, 0);
}

#[tokio::test]
#[serial]
async fn quantity_name_cannot_mix_units_or_types() {
    let (pool, profile_name) = setup_quantity_ledger().await;
    post_quantity_entry(
        &pool,
        entry(
            &profile_name,
            "stock",
            QuantityType::Integer,
            "piece",
            QuantityChange::Add(dec!(10)),
        ),
    )
    .await
    .expect("initial quantity must post");

    for invalid in [
        entry(
            &profile_name,
            "stock",
            QuantityType::Integer,
            "box",
            QuantityChange::Add(dec!(1)),
        ),
        entry(
            &profile_name,
            "stock",
            QuantityType::Decimal,
            "piece",
            QuantityChange::Add(dec!(1)),
        ),
    ] {
        let error = post_quantity_entry(&pool, invalid)
            .await
            .expect_err("mixing quantity definitions must fail");
        assert_eq!(error.code(), Code::FailedPrecondition);
    }
}

#[tokio::test]
#[serial]
async fn concurrent_first_entries_do_not_lose_a_change() {
    let (pool, profile_name) = setup_quantity_ledger().await;
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let pool = pool.clone();
        let profile_name = profile_name.clone();
        tasks.push(tokio::spawn(async move {
            post_quantity_entry(
                &pool,
                entry(
                    &profile_name,
                    "concurrent",
                    QuantityType::Integer,
                    "piece",
                    QuantityChange::Add(dec!(1)),
                ),
            )
            .await
        }));
    }
    for task in tasks {
        task.await
            .expect("quantity task must complete")
            .expect("concurrent quantity addition must post");
    }

    let current = get_current_quantity(&pool, &profile_name, "concurrent")
        .await
        .expect("concurrent quantity must exist");
    assert_eq!(current.balance, dec!(8));
}

#[tokio::test]
#[serial]
async fn money_precision_failure_preserves_the_previous_ledger_entry() {
    let (pool, profile_name) = setup_quantity_ledger().await;
    let initial = post_quantity_entry(&pool, entry(
        &profile_name, "exact-money", QuantityType::Money, "EUR",
        QuantityChange::Add(dec!(792281625142643375935439503.35)),
    )).await.unwrap();
    let error = post_quantity_entry(&pool, entry(
        &profile_name, "exact-money", QuantityType::Money, "EUR",
        QuantityChange::Add(dec!(0.01)),
    )).await.unwrap_err();
    assert_eq!(error.code(), Code::OutOfRange);
    let current = get_current_quantity(&pool, &profile_name, "exact-money").await.unwrap();
    assert_eq!(current.id, initial.id);
    assert_eq!(current.balance, initial.balance);
    assert_eq!(current.unit, "EUR");
}

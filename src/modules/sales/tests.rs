use super::{model, storage};
use common::proto::komp_ac::sales as api;
use common::proto::komp_ac::table_definition::{
    ModuleScope, SetModuleConfigurationRequest, module_scope,
};
use sqlx::PgPool;

async fn enable(pool: &PgPool, profile: &str, enabled: bool) {
    crate::capabilities::runtime::configuration::set_configuration(
        &crate::db::DatabaseContext::uncached(pool.clone()),
        SetModuleConfigurationRequest {
            scope: Some(ModuleScope {
                target: Some(module_scope::Target::ProfileName(profile.into())),
            }),
            enabled_modules: if enabled {
                vec![super::ID.into()]
            } else {
                Vec::new()
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
async fn history_survives_disable_and_profile_boundaries_are_preserved(pool: PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    sqlx::query("INSERT INTO schemas (name) VALUES ('sales_first'), ('sales_second')")
        .execute(&pool)
        .await
        .unwrap();
    let absent: bool = sqlx::query_scalar("SELECT to_regclass('sales_first.sales_quotes') IS NULL")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(absent);
    enable(&pool, "sales_first", true).await;
    enable(&pool, "sales_second", true).await;
    let mut tx = pool.begin().await.unwrap();
    let schema = storage::scope(&mut tx, "sales_first").await.unwrap();
    storage::lock(&mut tx, schema).await.unwrap();
    let mut quote = api::Sale {
        kind: api::SaleKind::Quote as i32,
        state: api::SaleState::Draft as i32,
        customer: Some(api::Party {
            name: "Customer".into(),
            ..Default::default()
        }),
        date: "2026-09-28".into(),
        currency: "EUR".into(),
        lines: vec![api::Line {
            description: "Service".into(),
            quantity: "1".into(),
            unit_price: "100".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    model::validate(&mut quote).unwrap();
    storage::persist(&mut tx, "sales_first", &mut quote)
        .await
        .unwrap();
    let actor = uuid::Uuid::new_v4();
    let operation = uuid::Uuid::new_v4().to_string();
    storage::remember(
        &mut tx,
        "sales_first",
        &operation,
        actor,
        b"request",
        &quote,
    )
    .await
    .unwrap();
    assert_eq!(
        storage::replay(&mut tx, "sales_first", &operation, actor, b"request")
            .await
            .unwrap()
            .unwrap()
            .id,
        quote.id
    );
    assert!(
        storage::replay(&mut tx, "sales_first", &operation, actor, b"different")
            .await
            .is_err()
    );
    assert!(
        storage::replay(
            &mut tx,
            "sales_first",
            &operation,
            uuid::Uuid::new_v4(),
            b"request"
        )
        .await
        .is_err()
    );
    assert!(
        storage::get(&mut tx, "sales_second", &quote.id)
            .await
            .is_err()
    );
    quote.terms = "New draft terms".into();
    storage::persist(&mut tx, "sales_first", &mut quote)
        .await
        .unwrap();
    assert_eq!(
        storage::version(&mut tx, "sales_first", &quote.id, "1")
            .await
            .unwrap()
            .terms,
        ""
    );
    tx.commit().await.unwrap();
    enable(&pool, "sales_first", false).await;
    let mut tx = pool.begin().await.unwrap();
    assert!(storage::scope(&mut tx, "sales_first").await.is_err());
    tx.rollback().await.unwrap();
    enable(&pool, "sales_first", true).await;
    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        storage::get(&mut tx, "sales_first", &quote.id)
            .await
            .unwrap()
            .terms,
        "New draft terms"
    );
}

#[test]
fn sales_installs_no_business_record_observers() {
    use crate::capabilities::contracts::Capability;
    let module = super::SalesCapability;
    assert!(module.migrations().is_none());
    assert!(module.profile_migrations().is_some());
    assert!(module.row_write_tables().is_empty());
    assert!(module.column_types().is_empty());
    assert!(module.retain_rows_on_deactivation());
}

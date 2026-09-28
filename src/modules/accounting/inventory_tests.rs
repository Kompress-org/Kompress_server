use common::proto::komp_ac::accounting::{
    AccountingPeriodType, CloseAccountingPeriodRequest, ConfigureAccountingPeriodRequest,
    ConfigureClosingPeriodRequest,
};
use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::tables_data::PostTableDataRequest;
use jiff::civil::Date;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::PgPool;
use uuid::Uuid;

use crate::capabilities::contracts::OperationContext;
use crate::column_types::money::IsoMoney;

use super::inventory::*;

struct Fixture {
    schema_id: i64,
    actor: Uuid,
    annual: i64,
    asset: i64,
    clearing: i64,
    expense: i64,
}
fn date(month: i8, day: i8) -> Date {
    Date::new(2026, month, day).unwrap()
}
fn context(fixture: &Fixture) -> OperationContext<'static> {
    OperationContext {
        actor_id: fixture.actor,
        role: "superadmin",
        profile_name: "inventory_books",
    }
}
fn posting(asset: i64, offset: i64, amount: Decimal) -> InventoryPosting {
    InventoryPosting {
        accounts: InventoryAccountPair { asset, offset },
        carrying_delta: IsoMoney::from_decimal(amount, rusty_money::iso::EUR),
        description: "Accepted inventory correction".into(),
    }
}

async fn fixture(pool: &PgPool) -> Fixture {
    crate::db::MIGRATOR.run(pool).await.unwrap();
    crate::db::migrate_modules(pool, &["accounting".into()])
        .await
        .unwrap();
    let schema_id = sqlx::query_scalar("INSERT INTO schemas (name, accounting_currency) VALUES ('inventory_books', 'EUR') RETURNING id")
        .fetch_one(pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    crate::quantity_ledger::provision_quantity_ledger_system_table(
        &mut tx,
        schema_id,
        "inventory_books",
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    sqlx::query("INSERT INTO profile_modules (scope_name, module_id) VALUES ('inventory_books', 'accounting')").execute(pool).await.unwrap();
    let db = crate::db::DatabaseContext::uncached(pool.clone());
    crate::table_definition::post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: "inventory_books".into(),
            table_name: "accounts".into(),
            accounting_currency: "EUR".into(),
            columns: vec![ColumnDefinition {
                name: "code".into(),
                field_type: "account".into(),
                ..Default::default()
            }],
            row_display_columns: vec!["code".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let annual = super::periods::configure_accounting_period(
        pool,
        ConfigureAccountingPeriodRequest {
            profile_name: "inventory_books".into(),
            period_start: "2026-01-01".into(),
            period_type: AccountingPeriodType::Year.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .id;
    let (indexer, _receiver) = tokio::sync::mpsc::channel::<crate::search::IndexCommand>(8);
    for code in ["100", "200", "300"] {
        crate::tables_data::post_table_data(
            &db,
            PostTableDataRequest {
                profile_name: "inventory_books".into(),
                table_name: "accounts".into(),
                data: std::collections::HashMap::from([(
                    "code".into(),
                    prost_types::Value {
                        kind: Some(prost_types::value::Kind::StringValue(code.into())),
                    },
                )]),
                inventory_review: None,
            },
            &indexer,
        )
        .await
        .unwrap();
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
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(pool)
        .await
        .unwrap();
    let accounts: Vec<i64> = sqlx::query_scalar("SELECT id FROM ledger_accounts WHERE schema_id = $1 AND full_path IN ('100', '200', '300') ORDER BY full_path")
        .bind(schema_id).fetch_all(pool).await.unwrap();
    assert_eq!(accounts.len(), 3);
    Fixture {
        schema_id,
        actor,
        annual,
        asset: accounts[0],
        clearing: accounts[1],
        expense: accounts[2],
    }
}

#[sqlx::test(migrations = false)]
async fn signed_inventory_deltas_post_balanced_accounts_in_the_callers_transaction(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let policy = InventoryPeriodPolicy::RequireOpen;
    let mut tx = pool.begin().await.unwrap();
    let recognition =
        resolve_inventory_recognition(&mut tx, fixture.schema_id, date(1, 15), &policy)
            .await
            .unwrap();
    let changes = [
        posting(fixture.asset, fixture.clearing, dec!(10)),
        posting(fixture.asset, fixture.expense, dec!(-6)),
    ];
    let id = post_inventory_changes(
        &mut tx,
        &context(&fixture),
        "INVDELTA",
        &recognition,
        &policy,
        &changes,
    )
    .await
    .unwrap()
    .unwrap();
    let totals: (Decimal, Decimal, Decimal) = sqlx::query_as("SELECT total_debit, total_credit, balance FROM general_ledger WHERE schema_id = $1 AND id = $2")
        .bind(fixture.schema_id).bind(id).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(totals, (dec!(16), dec!(16), Decimal::ZERO));
    let asset: Decimal = sqlx::query_scalar("SELECT SUM(CASE side WHEN 'debit' THEN amount ELSE -amount END) FROM journal_lines WHERE schema_id = $1 AND journal_entry_id = $2 AND account_ref = $3")
        .bind(fixture.schema_id).bind(id).bind(fixture.asset).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(asset, dec!(4));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    tx.rollback().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM journal_lines")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );

    let mut tx = pool.begin().await.unwrap();
    let id = post_inventory_changes(
        &mut tx,
        &context(&fixture),
        "INVDELTA",
        &recognition,
        &policy,
        &changes,
    )
    .await
    .unwrap()
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM journal_lines WHERE journal_entry_id = $1"
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap(),
        4
    );
}

#[sqlx::test(migrations = false)]
async fn closed_period_requires_explicit_open_date_and_never_reopens_history(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let mut periods = Vec::new();
    for start in ["2026-01-01", "2026-02-01"] {
        periods.push(
            super::periods::configure_closing_period(
                &pool,
                ConfigureClosingPeriodRequest {
                    financial_year_id: fixture.annual,
                    period_start: start.into(),
                    period_type: AccountingPeriodType::Month.into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .id,
        );
    }
    let mut tx = pool.begin().await.unwrap();
    let stale = resolve_inventory_recognition(
        &mut tx,
        fixture.schema_id,
        date(1, 15),
        &InventoryPeriodPolicy::RequireOpen,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    super::periods::close_accounting_period(
        &pool,
        CloseAccountingPeriodRequest {
            period_id: periods[0],
            ..Default::default()
        },
        fixture.actor,
    )
    .await
    .unwrap();
    let policy = InventoryPeriodPolicy::CurrentOpenAdjustment {
        date: date(2, 5),
        reason: "Accepted late purchase cost".into(),
    };
    let mut tx = pool.begin().await.unwrap();
    assert!(
        resolve_inventory_recognition(
            &mut tx,
            fixture.schema_id,
            date(1, 15),
            &InventoryPeriodPolicy::RequireOpen
        )
        .await
        .is_err()
    );
    let changes = [posting(fixture.asset, fixture.clearing, dec!(4))];
    assert!(
        post_inventory_changes(
            &mut tx,
            &context(&fixture),
            "STALE",
            &stale,
            &policy,
            &changes
        )
        .await
        .is_err()
    );
    let recognition =
        resolve_inventory_recognition(&mut tx, fixture.schema_id, date(1, 15), &policy)
            .await
            .unwrap();
    assert_eq!(recognition.effective_date, date(1, 15));
    assert_eq!(recognition.posting_date, date(2, 5));
    assert_eq!(recognition.posting_period_id, periods[1]);
    assert_eq!(
        recognition.adjustment_reason.as_deref(),
        Some("Accepted late purchase cost")
    );
    let id = post_inventory_changes(
        &mut tx,
        &context(&fixture),
        "ADJUST",
        &recognition,
        &policy,
        &changes,
    )
    .await
    .unwrap()
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT accounting_period_id FROM general_ledger WHERE id = $1"
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap(),
        periods[1]
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM accounting_periods WHERE id = $1")
            .bind(periods[0])
            .fetch_one(&pool)
            .await
            .unwrap(),
        "closed"
    );
}

#[sqlx::test(migrations = false)]
async fn zero_delta_bad_mapping_currency_and_actor_never_create_partial_journals(pool: PgPool) {
    let fixture = fixture(&pool).await;
    let policy = InventoryPeriodPolicy::RequireOpen;
    let mut tx = pool.begin().await.unwrap();
    let recognition =
        resolve_inventory_recognition(&mut tx, fixture.schema_id, date(1, 15), &policy)
            .await
            .unwrap();
    let zero = [posting(fixture.asset, fixture.clearing, Decimal::ZERO)];
    assert!(
        post_inventory_changes(
            &mut tx,
            &context(&fixture),
            "ZERO",
            &recognition,
            &policy,
            &zero
        )
        .await
        .unwrap()
        .is_none()
    );
    let bad = [
        posting(fixture.asset, fixture.clearing, dec!(10)),
        posting(fixture.asset, i64::MAX, dec!(2)),
    ];
    assert!(
        post_inventory_changes(
            &mut tx,
            &context(&fixture),
            "BAD",
            &recognition,
            &policy,
            &bad
        )
        .await
        .is_err()
    );
    let mut foreign = posting(fixture.asset, fixture.clearing, dec!(10));
    foreign.carrying_delta = IsoMoney::from_decimal(dec!(10), rusty_money::iso::USD);
    assert!(
        post_inventory_changes(
            &mut tx,
            &context(&fixture),
            "FX",
            &recognition,
            &policy,
            &[foreign]
        )
        .await
        .is_err()
    );
    let wrong_role = OperationContext {
        actor_id: fixture.actor,
        role: "guest",
        profile_name: "inventory_books",
    };
    assert_eq!(
        post_inventory_changes(&mut tx, &wrong_role, "AUTH", &recognition, &policy, &zero)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    tx.commit().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM general_ledger")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM journal_lines")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}

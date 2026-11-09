use crate::common::{setup_isolated_db, setup_isolated_db_with_max_connections, test_profile_name};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use server::db::DatabaseContext;
use server::ledgers::numeric::{
    MoneyChange, MoneyEntry, QuantityChange, QuantityEntry, QuantityKind, get_current_money,
    get_current_quantity, post_money_entry, post_quantity_entry,
};
use server::column_types::money_from_decimal;
use sqlx::Row;
use tonic::Code;

async fn setup_quantity_ledger() -> (DatabaseContext, String) {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    (pool, profile_name)
}

fn entry(
    profile_name: &str,
    name: &str,
    kind: QuantityKind,
    unit: &str,
    change: QuantityChange,
) -> QuantityEntry {
    QuantityEntry {
        source: None,
        corrects_entry_id: None,
        profile_name: profile_name.to_string(),
        name: name.to_string(),
        kind,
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
            QuantityKind::Decimal,
            "kg",
            QuantityChange::Add(dec!(100)),
        ),
    )
    .await
    .expect("first quantity addition must post");
    assert_eq!(first.balance, dec!(100));
    assert_eq!(first.source, None);

    let second = post_quantity_entry(
        &pool,
        entry(
            &profile_name,
            "steel",
            QuantityKind::Decimal,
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
    assert_eq!(current.source, None);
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
    assert_ne!(metadata.get::<String, _>("table_kind"), "dynamic");
    assert_eq!(
        metadata.get::<Vec<String>, _>("row_display_columns"),
        ["name"]
    );

    let storage = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT binding.storage FROM table_storage_bindings binding
         JOIN table_definitions definition ON definition.id = binding.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = 'quantity_ledger'",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(storage["relation"], "quantity_ledger");
    assert_eq!(storage["row_scope"]["kind"], "profile");
    assert_eq!(storage["row_scope"]["column"], "schema_id");
    assert_ne!(storage["schema"], profile_name);
    let local_storage: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename = 'quantity_ledger')",
    ).bind(&profile_name).fetch_one(&pool).await.unwrap();
    assert!(!local_storage);

    let indexed_jobs = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM search_index_outbox WHERE profile_name = $1 AND table_name = 'quantity_ledger'",
    )
    .bind(&profile_name)
    .fetch_one(&pool)
    .await
    .expect("quantity search jobs must be countable");
    assert_eq!(indexed_jobs, 2);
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
            QuantityKind::Integer,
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
            QuantityKind::Integer,
            "box",
            QuantityChange::Add(dec!(1)),
        ),
        entry(
            &profile_name,
            "stock",
            QuantityKind::Decimal,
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
async fn money_entries_keep_currency_and_share_the_quantity_namespace() {
    let (pool, profile_name) = setup_quantity_ledger().await;
    let eur = |amount| money_from_decimal(amount, "EUR").unwrap();
    let money_entry = |name: &str, change| MoneyEntry {
        source: None,
        corrects_entry_id: None,
        profile_name: profile_name.clone(),
        name: name.to_string(),
        change,
    };
    let first = post_money_entry(&pool, money_entry("cash", MoneyChange::Add(eur(dec!(10)))))
        .await
        .unwrap();
    assert_eq!(first.add, Some(eur(dec!(10))));
    assert_eq!(first.source, None);
    assert_eq!(first.subtract, None);
    let second = post_money_entry(
        &pool,
        money_entry("cash", MoneyChange::Subtract(eur(dec!(12.50)))),
    )
    .await
    .unwrap();
    assert_eq!(second.balance, eur(dec!(-2.50)));
    assert_eq!(second.subtract, Some(eur(dec!(12.50))));
    assert_eq!(second.add, None);
    assert_eq!(
        get_current_money(&pool, &profile_name, "cash").await.unwrap(),
        second
    );
    assert_eq!(
        get_current_quantity(&pool, &profile_name, "cash")
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        post_money_entry(
            &pool,
            money_entry(
                "cash",
                MoneyChange::Add(money_from_decimal(dec!(1), "USD").unwrap()),
            ),
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    let quantity = |name| {
        entry(
            &profile_name,
            name,
            QuantityKind::Decimal,
            "EUR",
            QuantityChange::Add(dec!(1)),
        )
    };
    assert_eq!(
        post_quantity_entry(&pool, quantity("cash"))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    post_quantity_entry(&pool, quantity("stock")).await.unwrap();
    assert_eq!(
        get_current_money(&pool, &profile_name, "stock")
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        post_money_entry(&pool, money_entry("stock", MoneyChange::Add(eur(dec!(1)))))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
}

#[tokio::test]
#[serial]
async fn concurrent_first_entries_do_not_lose_a_change() {
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Barrier;
    use tokio::task::JoinSet;

    const WRITERS: usize = 8;
    let pool = setup_isolated_db_with_max_connections(WRITERS as u32 + 2).await;
    let profile_name = test_profile_name(&pool).await;
    let ledger_table = "quantity_ledger";
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {ledger_table} IN SHARE MODE"
    )))
    .execute(&mut *blocker)
    .await
    .expect("ledger inserts must wait until every writer is contending");

    let barrier = Arc::new(Barrier::new(WRITERS));
    let mut tasks = JoinSet::new();
    for _ in 0..WRITERS {
        let pool = pool.clone();
        let profile_name = profile_name.clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            barrier.wait().await;
            post_quantity_entry(
                &pool,
                entry(
                    &profile_name,
                    "concurrent",
                    QuantityKind::Integer,
                    "piece",
                    QuantityChange::Add(dec!(1)),
                ),
            )
            .await
        });
    }

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let waiting = sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND wait_event_type = 'Lock'
                   AND pid <> pg_backend_pid()",
            )
            .fetch_one(&pool)
            .await
            .expect("contending quantity writers must be observable");
            if waiting == WRITERS as i64 {
                break;
            }
            if let Some(result) = tasks.try_join_next() {
                panic!(
                    "quantity writer completed before lock contention was established: {result:?}"
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every quantity writer must contend before inserts are released");

    blocker.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(result) = tasks.join_next().await {
            result
                .expect("quantity task must complete")
                .expect("concurrent quantity addition must post");
        }
    })
    .await
    .expect("concurrent quantity additions must finish");

    let history = sqlx::query_as::<_, (Option<Decimal>, Option<Decimal>, Decimal)>(
        sqlx::AssertSqlSafe(format!(
            "SELECT added_amount, subtracted_amount, balance FROM {ledger_table} WHERE name = $1 ORDER BY id",
        )),
    )
    .bind("concurrent")
    .fetch_all(&pool)
    .await
    .expect("every concurrent quantity change must be persisted");
    let expected = (1..=WRITERS)
        .map(|balance| (Some(dec!(1)), None, Decimal::from(balance as u32)))
        .collect::<Vec<_>>();
    assert_eq!(history, expected);

    let current = get_current_quantity(&pool, &profile_name, "concurrent")
        .await
        .expect("concurrent quantity must exist");
    assert_eq!(current.balance, Decimal::from(WRITERS as u32));
}

#[tokio::test]
#[serial]
async fn money_balance_follows_rusty_money_rounding_at_decimal_precision_limit() {
    let (pool, profile_name) = setup_quantity_ledger().await;
    let initial = post_money_entry(
        &pool,
        MoneyEntry {
            source: None,
            corrects_entry_id: None,
            profile_name: profile_name.clone(),
            name: "exact-money".to_string(),
            change: MoneyChange::Add(
                money_from_decimal(dec!(792281625142643375935439503.35), "EUR").unwrap(),
            ),
        },
    )
    .await
    .unwrap();
    let rounded = post_money_entry(
        &pool,
        MoneyEntry {
            source: None,
            corrects_entry_id: None,
            profile_name: profile_name.clone(),
            name: "exact-money".to_string(),
            change: MoneyChange::Add(money_from_decimal(dec!(0.01), "EUR").unwrap()),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        rounded.balance,
        money_from_decimal(dec!(792281625142643375935439503.4), "EUR").unwrap()
    );
    let current = get_current_money(&pool, &profile_name, "exact-money")
        .await
        .unwrap();
    assert_ne!(current.id, initial.id);
    assert_eq!(current.id, rounded.id);
    assert_eq!(current.balance, rounded.balance);
    assert_eq!(current.balance.currency().iso_alpha_code, "EUR");
}

#[tokio::test]
#[serial]
async fn shared_quantity_storage_isolates_profiles_and_search_jobs() {
    let (pool, first_profile) = setup_quantity_ledger().await;
    let second_profile = format!("quantity_other_{}", uuid::Uuid::new_v4().simple());
    server::table_definition::create_profile(&pool, &second_profile, Some("EUR"))
        .await
        .unwrap();
    for (profile, amount) in [(&first_profile, dec!(10)), (&second_profile, dec!(25))] {
        post_quantity_entry(
            &pool,
            entry(
                profile,
                "stock",
                QuantityKind::Integer,
                "piece",
                QuantityChange::Add(amount),
            ),
        )
        .await
        .unwrap();
    }
    for (profile, expected) in [(&first_profile, dec!(10)), (&second_profile, dec!(25))] {
        assert_eq!(
            get_current_quantity(&pool, profile, "stock")
                .await
                .unwrap()
                .balance,
            expected
        );
        let table_id: i64 = sqlx::query_scalar(
            "SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = 'quantity_ledger'",
        ).bind(profile).fetch_one(&pool).await.unwrap();
        let source = server::catalog::shared::table_source::load(&*pool, table_id)
            .await
            .unwrap();
        let balances: Vec<Decimal> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT balance FROM {} ledger",
            source.read_sql(),
        )))
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(balances, vec![expected]);
        let jobs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM search_index_outbox WHERE profile_name = $1 AND table_name = 'quantity_ledger'",
        ).bind(profile).fetch_one(&pool).await.unwrap();
        assert_eq!(jobs, 1);
    }
}

#[tokio::test]
#[serial]
async fn corrections_require_an_original_in_the_same_stream_and_profile() {
    let (pool, profile_name) = setup_quantity_ledger().await;
    let posting = |profile: &str, name: &str, corrects_entry_id| {
        let mut posting = entry(profile, name, QuantityKind::Integer, "unit", QuantityChange::Add(dec!(1)));
        posting.corrects_entry_id = corrects_entry_id;
        posting
    };
    let original = post_quantity_entry(&pool, posting(&profile_name, "stock", None)).await.unwrap();
    assert_eq!(original.corrects_entry_id, None);
    let correction = post_quantity_entry(&pool, posting(&profile_name, "stock", Some(original.id))).await.unwrap();
    assert_eq!(correction.corrects_entry_id, Some(original.id));
    assert_eq!(get_current_quantity(&pool, &profile_name, "stock").await.unwrap(), correction);
    for invalid in [
        posting(&profile_name, "stock", Some(correction.id)),
        posting(&profile_name, "other", Some(original.id)),
        posting(&profile_name, "stock", Some(i64::MAX)),
    ] {
        assert_eq!(post_quantity_entry(&pool, invalid).await.unwrap_err().code(), Code::InvalidArgument);
    }
    let other_profile = format!("correction_other_{}", uuid::Uuid::new_v4().simple());
    server::table_definition::create_profile(&pool, &other_profile, Some("EUR")).await.unwrap();
    assert_eq!(
        post_quantity_entry(&pool, posting(&other_profile, "stock", Some(original.id))).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    let money = |corrects_entry_id| MoneyEntry {
        source: None,
        corrects_entry_id,
        profile_name: profile_name.clone(),
        name: "cash".to_string(),
        change: MoneyChange::Add(money_from_decimal(dec!(1), "EUR").unwrap()),
    };
    let original = post_money_entry(&pool, money(None)).await.unwrap();
    let correction = post_money_entry(&pool, money(Some(original.id))).await.unwrap();
    assert_eq!(correction.corrects_entry_id, Some(original.id));
    assert_eq!(get_current_money(&pool, &profile_name, "cash").await.unwrap(), correction);
    for id in [correction.id, i64::MAX] {
        assert_eq!(post_money_entry(&pool, money(Some(id))).await.unwrap_err().code(), Code::InvalidArgument);
    }
}

#[tokio::test]
#[serial]
async fn quantity_ledger_rejects_raw_mutation_and_truncation() {
    let (pool, profile_name) = setup_quantity_ledger().await;
    let original = post_quantity_entry(
        &pool,
        entry(&profile_name, "stock", QuantityKind::Integer, "unit", QuantityChange::Add(dec!(80))),
    ).await.unwrap();
    for statement in [
        "UPDATE quantity_ledger SET balance = 0",
        "DELETE FROM quantity_ledger",
        "UPDATE quantity_ledger SET balance = balance WHERE FALSE",
        "DELETE FROM quantity_ledger WHERE FALSE",
        "TRUNCATE quantity_ledger CASCADE",
    ] {
        let mut tx = pool.begin().await.unwrap();
        let error = sqlx::query(sqlx::AssertSqlSafe(statement.to_string()))
            .execute(&mut *tx).await.unwrap_err();
        assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("55000"));
        tx.rollback().await.unwrap();
    }
    assert_eq!(get_current_quantity(&pool, &profile_name, "stock").await.unwrap(), original);
}

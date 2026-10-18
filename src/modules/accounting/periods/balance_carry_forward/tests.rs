use super::*;

fn money(value: i64, scale: u32) -> IsoMoney {
    money_from_decimal(Decimal::new(value, scale), "EUR").unwrap()
}

fn foreign(value: i64, currency: &str) -> IsoMoney {
    money_from_decimal(Decimal::new(value, 0), currency).unwrap()
}

fn path(segments: &[&str]) -> Vec<String> {
    segments
        .iter()
        .map(|segment| (*segment).to_string())
        .collect()
}

#[test]
fn direct_balances_separate_parent_from_child() {
    let aggregates = BTreeMap::from([
        (path(&["311"]), money(13_000, 0)),
        (path(&["311", "10"]), money(10_000, 0)),
    ]);

    let direct = direct_account_balances(&aggregates).unwrap();

    assert_eq!(direct[&path(&["311"])], money(3_000, 0));
    assert_eq!(direct[&path(&["311", "10"])], money(10_000, 0));
}

#[test]
fn direct_balances_separate_three_hierarchy_levels() {
    let aggregates = BTreeMap::from([
        (path(&["311"]), money(12_000, 0)),
        (path(&["311", "10"]), money(7_000, 0)),
        (path(&["311", "10", "01"]), money(2_000, 0)),
    ]);

    let direct = direct_account_balances(&aggregates).unwrap();

    assert_eq!(direct[&path(&["311"])], money(5_000, 0));
    assert_eq!(direct[&path(&["311", "10"])], money(5_000, 0));
    assert_eq!(direct[&path(&["311", "10", "01"])], money(2_000, 0));
}

#[test]
fn direct_balances_reject_a_child_without_its_parent() {
    let aggregates = BTreeMap::from([(path(&["311", "10"]), money(10_000, 0))]);

    let error = direct_account_balances(&aggregates).unwrap_err();

    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(
        error
            .message()
            .starts_with("Internal server error (reference: ")
    );
    assert!(!error.message().contains("missing its parent"));
}

#[test]
fn carry_forward_rejects_mixed_currency_hierarchies_even_for_zero() {
    let balances = BTreeMap::from([
        (path(&["311"]), money(100, 0)),
        (path(&["311", "01"]), foreign(0, "USD")),
    ]);
    assert!(direct_account_balances(&balances).is_err());
    assert!(roll_up_direct_balances(&balances).is_err());
}

#[test]
fn carry_forward_uses_decimal_precision_and_preserves_balance_on_currency_mismatch() {
    let maximum = money_from_decimal(
        Decimal::from_str_exact("792281625142643375935439503.35").unwrap(),
        "EUR",
    )
    .unwrap();
    let mut balances = BTreeMap::from([(path(&["311"]), maximum)]);
    add_money_balance(&mut balances, &path(&["311"]), money(1, 2)).unwrap();
    let rounded = balances[&path(&["311"])];
    assert_eq!(*rounded.amount(), Decimal::from_str_exact("792281625142643375935439503.4").unwrap());
    assert!(add_money_balance(&mut balances, &path(&["311"]), foreign(0, "USD")).is_err());
    assert_eq!(balances[&path(&["311"])], rounded);
}

#[test]
fn denomination_keys_cannot_relabel_money() {
    let mut balances = BTreeMap::new();
    assert!(
        add_denomination_balance(&mut balances, &(path(&["311"]), "CZK".into()), money(1, 0))
            .is_err()
    );
    assert!(balances.is_empty());
}

#[sqlx::test(migrations = false)]
async fn frozen_carry_forward_reads_keep_both_money_dimensions(pool: sqlx::PgPool) {
    let row = sqlx::query("SELECT ARRAY['311','01']::text[] AS account_segments, 'EUR'::text AS currency, 12.345::numeric AS closing_balance, 'CZK'::text AS denomination_currency, 250.001::numeric AS closing_quantity")
        .fetch_one(&pool).await.unwrap();
    let book = read_closed_book_balance(&row, "EUR").unwrap();
    let denomination = read_closed_denomination_balance(&row).unwrap();
    assert_eq!(book.account_segments, path(&["311", "01"]));
    assert_eq!(book.balance, money(12345, 3));
    assert_eq!(denomination.account_segments, book.account_segments);
    assert_eq!(*denomination.balance.amount(), Decimal::new(250001, 3));
    assert_eq!(denomination.balance.currency().iso_alpha_code, "CZK");
    assert!(read_closed_book_balance(&row, "USD").is_err());

    let row = sqlx::query("SELECT ARRAY['311']::text[] AS account_segments, 'EUR'::text AS currency, 792281625142643375935439503.36::numeric AS closing_balance, 'AAA'::text AS denomination_currency, 0::numeric AS closing_quantity")
        .fetch_one(&pool).await.unwrap();
    assert!(read_closed_book_balance(&row, "EUR").is_err());
    assert!(read_closed_denomination_balance(&row).is_err());
}

#[test]
fn closed_balances_reject_currency_outside_the_profiles_book_currency() {
    let rows = vec![
        ClosedBalanceRow {
            account_segments: path(&["311"]),
            balance: money(1, 0),
        },
        ClosedBalanceRow {
            account_segments: path(&["321"]),
            balance: foreign(1, "USD"),
        },
    ];

    let error = ensure_closed_balance_currency(42, "EUR", &rows).unwrap_err();

    assert_eq!(error.code(), tonic::Code::DataLoss);
    let detail = std::error::Error::source(&error).unwrap().to_string();
    assert!(error.message().contains("reference: "));
    assert!(detail.contains("period 42"));
    assert!(detail.contains("USD"));
    assert!(detail.contains("EUR"));
}

#[test]
fn explicit_mappings_require_matching_denomination_currencies() {
    for (source, target, allowed) in [
        ("EUR", "EUR", true),
        ("CZK", "CZK", true),
        ("EUR", "CZK", false),
        ("CZK", "EUR", false),
    ] {
        let result = ensure_matching_denomination_currency(
            &path(&["source"]),
            source,
            &path(&["target"]),
            target,
        );
        if allowed {
            result.expect("matching denomination currencies must be accepted");
        } else {
            let error = result.expect_err("different denomination currencies must be rejected");
            assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        }
    }
}

#[sqlx::test(migrations = false)]
async fn carry_periods_require_accounting_in_each_profile_even_when_it_is_a_default(
    pool: sqlx::PgPool,
) {
    crate::db::migrate(&pool).await.unwrap();
    sqlx::query("INSERT INTO module_defaults (module_id) VALUES ('accounting')")
        .execute(&pool)
        .await
        .unwrap();
    for name in ["carry_source", "carry_target"] {
        let schema_id: i64 = sqlx::query_scalar(
            "INSERT INTO schemas (name, accounting_currency) VALUES ($1, 'EUR') RETURNING id",
        )
        .bind(name)
        .fetch_one(&pool)
        .await
        .unwrap();
        let period_id: i64 = sqlx::query_scalar(
            "INSERT INTO accounting_periods (schema_id, period_start, period_end, period_type)
             VALUES ($1, '2026-01-01', '2026-01-31', 'month') RETURNING id",
        )
        .bind(schema_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let mut tx = pool.begin().await.unwrap();
        let error = load_period_context(&mut tx, period_id).await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains(name));
        tx.rollback().await.unwrap();
        sqlx::query(
            "INSERT INTO profile_modules (scope_name, module_id) VALUES ($1, 'accounting')",
        )
        .bind(name)
        .execute(&pool)
        .await
        .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(
            load_period_context(&mut tx, period_id)
                .await
                .unwrap()
                .profile_name,
            name
        );
        tx.rollback().await.unwrap();
        let error = crate::capabilities::runtime::configuration::set_configuration(
            &crate::db::DatabaseContext::uncached(pool.clone()),
            common::proto::komp_ac::table_definition::SetModuleConfigurationRequest {
                data_access_updates: Vec::new(),
                scope: Some(common::proto::komp_ac::table_definition::ModuleScope {
                    target: Some(
                        common::proto::komp_ac::table_definition::module_scope::Target::ProfileName(
                            name.into(),
                        ),
                    ),
                }),
                enabled_modules: Vec::new(),
                accounting_currency: String::new(),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
}

use super::*;

fn money(value: i64, scale: u32) -> IsoMoney {
    money_from_decimal(Decimal::new(value, scale), "EUR").unwrap()
}

fn foreign(value: i64, currency: &str) -> IsoMoney {
    money_from_decimal(Decimal::new(value, 0), currency).unwrap()
}

fn path(numbers: &[&str]) -> AccountNumber {
    AccountNumber::parse(&numbers.concat()).unwrap()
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
    let (account_number, currency, closing_balance, denomination_currency, closing_quantity): (
        AccountNumber,
        String,
        StoredDecimal,
        String,
        StoredDecimal,
    ) = sqlx::query_as("SELECT '31101'::text, 'EUR'::text, 12.345::numeric, 'CZK'::text, 250.001::numeric")
        .fetch_one(&pool).await.unwrap();
    let book = read_closed_book_balance(account_number.clone(), &currency, closing_balance, "EUR").unwrap();
    let denomination = read_closed_denomination_balance(account_number.clone(), &denomination_currency, closing_quantity).unwrap();
    assert_eq!(book.account_number, path(&["311", "01"]));
    assert_eq!(book.balance, money(12345, 3));
    assert_eq!(denomination.account_number, book.account_number);
    assert_eq!(*denomination.balance.amount(), Decimal::new(250001, 3));
    assert_eq!(denomination.balance.currency().iso_alpha_code, "CZK");
    assert!(read_closed_book_balance(account_number, &currency, closing_balance, "USD").is_err());

    let overflow: Result<StoredDecimal, _> = sqlx::query_scalar("SELECT 792281625142643375935439503.36::numeric")
        .fetch_one(&pool).await;
    assert!(overflow.is_err());
    let (account_number, denomination_currency, closing_quantity): (AccountNumber, String, StoredDecimal) =
        sqlx::query_as("SELECT '311'::text, 'AAA'::text, 0::numeric")
            .fetch_one(&pool).await.unwrap();
    assert!(read_closed_denomination_balance(account_number, &denomination_currency, closing_quantity).is_err());
}

#[test]
fn closed_balances_reject_currency_outside_the_profiles_book_currency() {
    let rows = vec![
        ClosedBalanceRow {
            account_number: path(&["311"]),
            balance: money(1, 0),
        },
        ClosedBalanceRow {
            account_number: path(&["321"]),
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
            &path(&["311"]),
            source,
            &path(&["315"]),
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
            "INSERT INTO periods (schema_id, period_start, period_end, period_type)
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
            common::proto::kompress::table_definition::SetModuleConfigurationRequest {
                data_access_updates: Vec::new(),
                scope: Some(common::proto::kompress::table_definition::ModuleScope {
                    target: Some(
                        common::proto::kompress::table_definition::module_scope::Target::ProfileName(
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

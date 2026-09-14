use super::*;

fn money(value: i64, scale: u32) -> IsoMoney {
    money_from_decimal(Decimal::new(value, scale), "EUR").unwrap()
}

fn foreign(value: i64, currency: &str) -> IsoMoney {
    money_from_decimal(Decimal::new(value, 0), currency).unwrap()
}

fn path(segments: &[&str]) -> Vec<String> {
    segments.iter().map(|segment| (*segment).to_string()).collect()
}

fn transfer_row() -> TransferRow {
    TransferRow {
        account_segments: path(&["311", "01"]),
        source_book_balance: money(1_000, 0),
        source_book_currency: "EUR".to_string(),
        source_denomination_quantity: Some(foreign(25_000, "CZK")),
        source_denomination_currency: Some("CZK".to_string()),
        target_period_id: 2,
        target_account_segments: path(&["311", "01"]),
        target_book_balance: money(1_000, 0),
        target_book_currency: "EUR".to_string(),
        target_denomination_quantity: Some(foreign(25_000, "CZK")),
        target_denomination_currency: Some("CZK".to_string()),
    }
}

#[test]
fn transfer_script_output_changes_only_the_target_connector() {
    let mut row = transfer_row();

    apply_transfer_script_output(
        &mut row,
        TRANSFER_TARGET_BOOK_BALANCE_COLUMN,
        "1041.39",
    )
    .unwrap();

    assert_eq!(row.source_book_balance, money(1_000, 0));
    assert_eq!(row.target_book_balance, money(104_139, 2));
    assert_eq!(
        row.target_denomination_quantity,
        Some(foreign(25_000, "CZK"))
    );
}

#[test]
fn transfer_row_exposes_both_frozen_dimensions_to_steel() {
    let definition = AccountingTransferDefinition {
        table_definition_id: 1,
        schema_id: 1,
        profile_name: "test_profile".to_string(),
        table_name: "transfers".to_string(),
        source_period_physical_column: "11".to_string(),
        source_account_physical_column: "12".to_string(),
        source_book_balance_physical_column: "13".to_string(),
        source_book_currency_physical_column: "14".to_string(),
        source_denomination_quantity_physical_column: "15".to_string(),
        source_denomination_currency_physical_column: "16".to_string(),
        target_period_physical_column: "21".to_string(),
        target_account_physical_column: "22".to_string(),
        target_book_balance_physical_column: "23".to_string(),
        target_book_currency_physical_column: "24".to_string(),
        target_denomination_quantity_physical_column: "25".to_string(),
        target_denomination_currency_physical_column: "26".to_string(),
    };
    let values = transfer_row_values(&definition, 1, &transfer_row()).unwrap();

    let expected = HashMap::from([
        ("11", "1"), ("12", r#"["311","01"]"#),
        ("13", "1000"), ("14", "EUR"), ("15", "25000"), ("16", "CZK"),
        ("21", "2"), ("22", r#"["311","01"]"#),
        ("23", "1000"), ("24", "EUR"), ("25", "25000"), ("26", "CZK"),
    ]).into_iter().map(|(key, value)| (key.to_string(), value.to_string())).collect();
    assert_eq!(values.into_inner(), expected);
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
    let aggregates = BTreeMap::from([(
        path(&["311", "10"]),
        money(10_000, 0),
    )]);

    let error = direct_account_balances(&aggregates).unwrap_err();

    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(error.message().starts_with("Internal server error (reference: "));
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
fn carry_forward_precision_failure_preserves_existing_balance() {
    let maximum = money_from_decimal(Decimal::from_str_exact("792281625142643375935439503.35").unwrap(), "EUR").unwrap();
    let mut balances = BTreeMap::from([(path(&["311"]), maximum)]);
    assert!(add_money_balance(&mut balances, &path(&["311"]), money(1, 2)).is_err());
    assert_eq!(balances[&path(&["311"])], maximum);
    assert!(add_money_balance(&mut balances, &path(&["311"]), foreign(0, "USD")).is_err());
    assert_eq!(balances[&path(&["311"])], maximum);
}

#[test]
fn denomination_keys_and_transfer_metadata_cannot_relabel_money() {
    let mut balances = BTreeMap::new();
    assert!(add_denomination_balance(&mut balances, &(path(&["311"]), "CZK".into()), money(1, 0)).is_err());
    assert!(balances.is_empty());
    let mut row = transfer_row();
    validate_transfer_money(&row).unwrap();
    row.target_book_currency = "USD".into();
    assert!(validate_transfer_money(&row).is_err());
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
        ClosedBalanceRow { account_segments: path(&["311"]), balance: money(1, 0) },
        ClosedBalanceRow { account_segments: path(&["321"]), balance: foreign(1, "USD") },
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

#[test]
fn parent_mapping_preserves_descendant_path() {
    let mappings = vec![(path(&["311"]), path(&["315"]))];

    assert_eq!(
        translated_target_path(&path(&["311", "01"]), &mappings),
        Some(path(&["315", "01"]))
    );
    assert_eq!(
        translated_target_path(&path(&["602"]), &mappings),
        None
    );
}

#[test]
fn denomination_coverage_is_checked_independently_from_book_balances() {
    let balances = BTreeMap::from([
        ((path(&["311", "01"]), "CZK".to_string()), foreign(26_000, "CZK")),
        ((path(&["321", "01"]), "USD".to_string()), foreign(0, "USD")),
    ]);

    let uncovered = uncovered_denomination_balances(&balances, &[]);

    assert_eq!(uncovered.len(), 1);
    assert_eq!(uncovered[0].0.0, path(&["311", "01"]));
    assert_eq!(uncovered[0].0.1, "CZK");
    assert_eq!(uncovered[0].1, foreign(26_000, "CZK"));
}

#[sqlx::test(migrations = false)]
async fn carry_periods_require_accounting_in_each_profile_even_when_it_is_a_default(pool: sqlx::PgPool) {
    crate::db::migrate(&pool).await.unwrap();
    sqlx::query("INSERT INTO module_defaults (module_id) VALUES ('accounting')")
        .execute(&pool).await.unwrap();
    for name in ["carry_source", "carry_target"] {
        let schema_id: i64 = sqlx::query_scalar(
            "INSERT INTO schemas (name, accounting_currency) VALUES ($1, 'EUR') RETURNING id",
        ).bind(name).fetch_one(&pool).await.unwrap();
        let period_id: i64 = sqlx::query_scalar(
            "INSERT INTO accounting_periods (schema_id, period_start, period_end, period_type)
             VALUES ($1, '2026-01-01', '2026-01-31', 'month') RETURNING id",
        ).bind(schema_id).fetch_one(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let error = load_period_context(&mut tx, period_id).await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(error.message().contains(name));
        tx.rollback().await.unwrap();
        sqlx::query("INSERT INTO profile_modules (scope_name, module_id) VALUES ($1, 'accounting')")
            .bind(name).execute(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(load_period_context(&mut tx, period_id).await.unwrap().profile_name, name);
        tx.rollback().await.unwrap();
        let error = crate::capabilities::runtime::configuration::set_configuration(
            &crate::db::DatabaseContext::uncached(pool.clone()),
            common::proto::komp_ac::table_definition::SetModuleConfigurationRequest {
                data_access_updates: Vec::new(),
                scope: Some(common::proto::komp_ac::table_definition::ModuleScope {
                    target: Some(common::proto::komp_ac::table_definition::module_scope::Target::ProfileName(name.into())),
                }),
                enabled_modules: Vec::new(), accounting_currency: String::new(),
            },
        ).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
}

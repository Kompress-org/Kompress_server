use super::*;

fn path(segments: &[&str]) -> Vec<String> {
    segments.iter().map(|segment| (*segment).to_string()).collect()
}

fn transfer_row() -> TransferRow {
    TransferRow {
        account_segments: path(&["311", "01"]),
        source_book_balance: Decimal::new(1_000, 0),
        source_book_currency: "EUR".to_string(),
        source_denomination_quantity: Some(Decimal::new(25_000, 0)),
        source_denomination_currency: Some("CZK".to_string()),
        target_period_id: 2,
        target_account_segments: path(&["311", "01"]),
        target_book_balance: Decimal::new(1_000, 0),
        target_book_currency: "EUR".to_string(),
        target_denomination_quantity: Some(Decimal::new(25_000, 0)),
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

    assert_eq!(row.source_book_balance, Decimal::new(1_000, 0));
    assert_eq!(row.target_book_balance, Decimal::new(104_139, 2));
    assert_eq!(
        row.target_denomination_quantity,
        Some(Decimal::new(25_000, 0))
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
        (path(&["311"]), Decimal::new(13_000, 0)),
        (path(&["311", "10"]), Decimal::new(10_000, 0)),
    ]);

    let direct = direct_account_balances(&aggregates).unwrap();

    assert_eq!(direct[&path(&["311"])], Decimal::new(3_000, 0));
    assert_eq!(direct[&path(&["311", "10"])], Decimal::new(10_000, 0));
}

#[test]
fn direct_balances_separate_three_hierarchy_levels() {
    let aggregates = BTreeMap::from([
        (path(&["311"]), Decimal::new(12_000, 0)),
        (path(&["311", "10"]), Decimal::new(7_000, 0)),
        (path(&["311", "10", "01"]), Decimal::new(2_000, 0)),
    ]);

    let direct = direct_account_balances(&aggregates).unwrap();

    assert_eq!(direct[&path(&["311"])], Decimal::new(5_000, 0));
    assert_eq!(direct[&path(&["311", "10"])], Decimal::new(5_000, 0));
    assert_eq!(direct[&path(&["311", "10", "01"])], Decimal::new(2_000, 0));
}

#[test]
fn direct_balances_reject_a_child_without_its_parent() {
    let aggregates = BTreeMap::from([(
        path(&["311", "10"]),
        Decimal::new(10_000, 0),
    )]);

    let error = direct_account_balances(&aggregates).unwrap_err();

    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(error.message().starts_with("Internal server error (reference: "));
    assert!(!error.message().contains("missing its parent"));
}

#[test]
fn closed_balances_reject_currency_outside_the_profiles_book_currency() {
    let rows = vec![
        (path(&["311"]), "EUR".to_string(), Decimal::ONE),
        (path(&["321"]), "USD".to_string(), Decimal::ONE),
    ];

    let error = ensure_closed_balance_currency(42, "EUR", &rows).unwrap_err();

    assert_eq!(error.code(), tonic::Code::DataLoss);
    assert!(error.message().contains("period 42"));
    assert!(error.message().contains("USD"));
    assert!(error.message().contains("EUR"));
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
        ((path(&["311", "01"]), "CZK".to_string()), Decimal::new(26_000, 0)),
        ((path(&["321", "01"]), "USD".to_string()), Decimal::ZERO),
    ]);

    let uncovered = uncovered_denomination_balances(&balances, &[]);

    assert_eq!(uncovered.len(), 1);
    assert_eq!(uncovered[0].0.0, path(&["311", "01"]));
    assert_eq!(uncovered[0].0.1, "CZK");
    assert_eq!(uncovered[0].1, Decimal::new(26_000, 0));
}

use common::field_type::FieldType;
use common::proto::komp_ac::table_definition::MoneyRounding;
use jiff::civil::Date;
use rust_decimal::Decimal;
use tonic::Code;

use super::{engine, model::*};
use crate::column_types::money::{IsoMoney, money_from_strings, parse_decimal_exact};

fn decimal(value: &str) -> Decimal {
    parse_decimal_exact(value).unwrap()
}

fn money(value: &str, currency: &str) -> IsoMoney {
    money_from_strings(currency, value).unwrap()
}

fn date(value: &str) -> Date {
    value.parse::<Date>().unwrap()
}

fn customer() -> RecordIdentity {
    RecordIdentity::new(20, 7).unwrap()
}

fn input(quantity: &str) -> PricingInput {
    PricingInput {
        item: RecordIdentity::new(10, 1).unwrap(),
        customer: Some(customer()),
        quantity: decimal(quantity),
        date: date("2026-10-15"),
    }
}

fn entry(id: i64, customer: Option<RecordIdentity>, quantity: &str, amount: &str) -> PriceEntry {
    PriceEntry {
        id,
        item: input("1").item,
        customer,
        minimum_quantity: decimal(quantity),
        unit_price: money(amount, "EUR"),
        validity: Validity::default(),
    }
}

fn list(entries: Vec<PriceEntry>) -> PriceListRevision {
    PriceListRevision {
        list_id: 1,
        revision: 1,
        publication: Publication::Published,
        currency: "EUR".into(),
        validity: Validity::default(),
        entries,
    }
}

fn policy() -> Policy {
    Policy {
        selection: SelectionStrategy::CustomerThenQuantity,
        missing: MissingPricePolicy::AllowManual,
        manual: ManualPricePolicy::Allowed,
        require_manual_reason: false,
        rounding: MoneyRounding::None,
    }
}

fn selected(list: &PriceListRevision, input: PricingInput) -> SelectedPrice {
    let PriceSelection::Matched(selected) =
        engine::select(list, input, policy().selection).unwrap()
    else {
        panic!("expected a matching price");
    };
    selected
}

#[test]
fn customer_agreement_wins_over_cheaper_general_quantity_price() {
    let entries = vec![
        entry(1, None, "1", "50"),
        entry(2, None, "10", "40"),
        entry(3, Some(customer()), "1", "42"),
    ];
    let first = selected(&list(entries.clone()), input("12"));
    let mut reversed = entries;
    reversed.reverse();
    let second = selected(&list(reversed), input("12"));
    assert_eq!(first.entry_id, 3);
    assert_eq!(second.entry_id, first.entry_id);
    assert_eq!(*first.unit_price.amount(), decimal("42"));
    assert!(first.customer_specific);
    assert_eq!(first.list_id, 1);
    assert_eq!(first.list_revision, 1);
}

#[test]
fn highest_qualifying_threshold_is_inclusive_and_supports_fractional_quantities() {
    let list = list(vec![
        entry(1, None, "0.1", "50"),
        entry(2, None, "2.5", "45"),
        entry(3, None, "10", "40"),
    ]);
    for (quantity, expected) in [
        ("0.1", 1),
        ("2.4999999999999999999999999999", 1),
        ("2.5", 2),
        ("9.99", 2),
        ("10", 3),
    ] {
        let price = selected(&list, input(quantity));
        assert_eq!(price.entry_id, expected);
        assert!(price.minimum_quantity <= decimal(quantity));
    }
    assert!(matches!(
        engine::select(&list, input("0.01"), policy().selection).unwrap(),
        PriceSelection::NoMatch
    ));
}

#[test]
fn customer_and_item_identity_include_the_table() {
    let list = list(vec![entry(1, Some(customer()), "1", "42")]);
    let mut other = input("1");
    other.customer = Some(RecordIdentity::new(21, customer().row_id).unwrap());
    assert!(matches!(
        engine::select(&list, other, policy().selection).unwrap(),
        PriceSelection::NoMatch
    ));
    other = input("1");
    other.item.table_id += 1;
    assert!(matches!(
        engine::select(&list, other, policy().selection).unwrap(),
        PriceSelection::NoMatch
    ));
    other = input("1");
    other.customer = None;
    assert!(matches!(
        engine::select(&list, other, policy().selection).unwrap(),
        PriceSelection::NoMatch
    ));
}

#[test]
fn list_and_entry_validity_both_apply_with_inclusive_end_dates() {
    let mut list = list(vec![entry(1, None, "1", "50")]);
    list.validity = Validity {
        from: Some(date("2026-10-01")),
        until: Some(date("2026-10-31")),
    };
    list.entries[0].validity = Validity {
        from: Some(date("2026-10-10")),
        until: Some(date("2026-11-01")),
    };
    for (on, matches) in [
        ("2026-09-30", false),
        ("2026-10-01", false),
        ("2026-10-10", true),
        ("2026-10-31", true),
        ("2026-11-01", false),
    ] {
        let mut input = input("1");
        input.date = date(on);
        assert_eq!(
            matches!(
                engine::select(&list, input, policy().selection).unwrap(),
                PriceSelection::Matched(_)
            ),
            matches
        );
    }
}

#[test]
fn draft_and_retired_lists_never_supply_a_price() {
    let mut list = list(vec![entry(1, None, "1", "50")]);
    for state in [Publication::Draft, Publication::Retired] {
        list.publication = state;
        assert!(matches!(
            engine::select(&list, input("1"), policy().selection).unwrap(),
            PriceSelection::NoMatch
        ));
    }
}

#[test]
fn publication_rejects_ambiguous_entries_even_if_their_prices_are_equal() {
    let list = list(vec![entry(1, None, "1", "50"), entry(2, None, "1.0", "50")]);
    let error = engine::validate_revision(&list).unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert!(error.message().contains("1 and 2"));
}

#[test]
fn adjacent_price_dates_must_not_share_the_inclusive_boundary() {
    let mut list = list(vec![entry(1, None, "1", "50"), entry(2, None, "1", "55")]);
    list.entries[0].validity.until = Some(date("2026-10-31"));
    list.entries[1].validity.from = Some(date("2026-11-01"));
    engine::validate_revision(&list).unwrap();
    list.entries[1].validity.from = Some(date("2026-10-31"));
    assert!(engine::validate_revision(&list).is_err());
}

#[test]
fn publication_only_considers_overlap_inside_the_list_validity() {
    let mut list = list(vec![entry(1, None, "1", "50"), entry(2, None, "1", "55")]);
    list.validity = Validity {
        from: Some(date("2026-10-01")),
        until: Some(date("2026-10-31")),
    };
    list.entries[0].validity.until = Some(date("2026-10-10"));
    list.entries[1].validity.from = Some(date("2026-10-11"));
    engine::validate_revision(&list).unwrap();
    list.entries[1].validity.from = Some(date("2026-11-01"));
    assert!(engine::validate_revision(&list).is_err());
}

#[test]
fn invalid_entry_values_and_currency_mismatches_are_rejected() {
    for amount in ["-0.01", "-10"] {
        assert!(engine::validate_revision(&list(vec![entry(1, None, "1", amount)])).is_err());
    }
    for minimum in ["0", "-1"] {
        assert!(engine::validate_revision(&list(vec![entry(1, None, minimum, "50")])).is_err());
    }
    let mut list = list(vec![entry(1, None, "1", "50")]);
    list.entries[0].unit_price = money("50", "USD");
    assert!(engine::validate_revision(&list).is_err());
    list.entries[0].unit_price = money("50", "EUR");
    list.entries[0].validity = Validity {
        from: Some(date("2026-11-01")),
        until: Some(date("2026-10-31")),
    };
    assert!(engine::validate_revision(&list).is_err());
    for quantity in ["0", "-1"] {
        assert!(input(quantity).validate().is_err());
    }
}

#[test]
fn missing_and_explicit_zero_prices_are_different() {
    assert!(engine::accept(policy(), None, Acceptance::Suggested, "EUR").is_err());
    let zero = engine::accept(
        policy(),
        None,
        Acceptance::Manual {
            unit_price: money("0", "EUR"),
            reason: "Free sample",
        },
        "EUR",
    )
    .unwrap();
    assert!(zero.unit_price.is_zero());
    assert_eq!(zero.origin, PriceOrigin::Manual);
    assert_eq!(zero.reason.as_deref(), Some("Free sample"));
    let free = selected(&list(vec![entry(1, None, "1", "0")]), input("1"));
    assert!(free.unit_price.is_zero());
}

#[test]
fn manual_acceptance_records_the_agreed_price_without_mutating_the_suggestion() {
    let suggestion = money("42", "EUR");
    let accepted = engine::accept(
        policy(),
        Some(suggestion),
        Acceptance::Manual {
            unit_price: money("40", "EUR"),
            reason: "  Agreed by phone  ",
        },
        "EUR",
    )
    .unwrap();
    assert_eq!(*accepted.unit_price.amount(), decimal("40"));
    assert_eq!(*suggestion.amount(), decimal("42"));
    assert_eq!(accepted.reason.as_deref(), Some("Agreed by phone"));
    assert_eq!(accepted.origin, PriceOrigin::Manual);
}

#[test]
fn matching_and_manual_price_policies_are_independent() {
    let mut policy = policy();
    policy.missing = MissingPricePolicy::RequireMatch;
    let manual = Acceptance::Manual {
        unit_price: money("40", "EUR"),
        reason: "",
    };
    assert!(engine::accept(policy, None, manual, "EUR").is_err());
    assert!(engine::accept(policy, Some(money("42", "EUR")), manual, "EUR").is_ok());
    policy.manual = ManualPricePolicy::Forbidden;
    assert_eq!(
        engine::accept(policy, Some(money("42", "EUR")), manual, "EUR")
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert!(
        engine::accept(
            policy,
            Some(money("42", "EUR")),
            Acceptance::Suggested,
            "EUR"
        )
        .is_ok()
    );
}

#[test]
fn keep_agreed_price_is_an_explicit_manual_decision() {
    let kept = engine::accept(
        policy(),
        Some(money("38", "EUR")),
        Acceptance::Retain {
            unit_price: money("40", "EUR"),
            reason: "Existing agreement",
        },
        "EUR",
    )
    .unwrap();
    assert_eq!(kept.origin, PriceOrigin::Retained);
    assert_eq!(*kept.unit_price.amount(), decimal("40"));
}

#[test]
fn required_manual_reasons_and_currency_are_enforced() {
    let mut policy = policy();
    policy.require_manual_reason = true;
    assert!(
        engine::accept(
            policy,
            None,
            Acceptance::Manual {
                unit_price: money("40", "EUR"),
                reason: "  "
            },
            "EUR"
        )
        .is_err()
    );
    assert!(
        engine::accept(
            policy,
            None,
            Acceptance::Manual {
                unit_price: money("40", "USD"),
                reason: "Agreement"
            },
            "EUR"
        )
        .is_err()
    );
    assert!(
        engine::accept(
            policy,
            Some(money("40", "USD")),
            Acceptance::Suggested,
            "EUR"
        )
        .is_err()
    );
}

#[test]
fn pricing_uses_central_money_rounding_and_never_silently_rounds_manual_prices() {
    let mut policy = policy();
    policy.rounding = MoneyRounding::HalfUp;
    for (currency, amount, expected) in [
        ("EUR", "12.345", "12.35"),
        ("JPY", "12.5", "13"),
        ("KWD", "12.3455", "12.346"),
    ] {
        let accepted = engine::accept(
            policy,
            Some(money(amount, currency)),
            Acceptance::Suggested,
            currency,
        )
        .unwrap();
        assert_eq!(*accepted.unit_price.amount(), decimal(expected));
        assert!(
            engine::accept(
                policy,
                None,
                Acceptance::Manual {
                    unit_price: money(amount, currency),
                    reason: ""
                },
                currency
            )
            .is_err()
        );
        assert!(
            engine::accept(
                policy,
                None,
                Acceptance::Manual {
                    unit_price: money(expected, currency),
                    reason: ""
                },
                currency
            )
            .is_ok()
        );
    }
}

#[test]
fn domain_choices_reject_unknown_values_instead_of_using_display_labels() {
    assert_eq!(
        Publication::parse("published").unwrap().as_str(),
        "published"
    );
    assert_eq!(
        SelectionStrategy::parse("customer_then_quantity")
            .unwrap()
            .as_str(),
        "customer_then_quantity"
    );
    assert_eq!(
        MissingPricePolicy::parse("allow_manual").unwrap().as_str(),
        "allow_manual"
    );
    assert_eq!(
        ManualPricePolicy::parse("forbidden").unwrap().as_str(),
        "forbidden"
    );
    assert_eq!(PriceOrigin::parse("retained").unwrap().as_str(), "retained");
    for invalid in ["", "Published", "Best price", "unknown"] {
        assert!(Publication::parse(invalid).is_err());
        assert!(SelectionStrategy::parse(invalid).is_err());
        assert!(MissingPricePolicy::parse(invalid).is_err());
        assert!(ManualPricePolicy::parse(invalid).is_err());
    }
}

#[test]
fn customer_list_assignment_is_dated_and_falls_back_only_when_unassigned() {
    let assignments = vec![CustomerAssignment {
        id: 1,
        customer: customer(),
        list_id: 20,
        validity: Validity {
            from: Some(date("2026-10-01")),
            until: Some(date("2026-10-31")),
        },
    }];
    assert_eq!(
        engine::select_list(&assignments, Some(customer()), date("2026-10-15"), Some(10)).unwrap(),
        Some(20)
    );
    assert_eq!(
        engine::select_list(&assignments, Some(customer()), date("2026-11-01"), Some(10)).unwrap(),
        Some(10)
    );
    assert_eq!(
        engine::select_list(&assignments, None, date("2026-10-15"), Some(10)).unwrap(),
        Some(10)
    );
    assert_eq!(
        engine::select_list(&assignments, None, date("2026-10-15"), None).unwrap(),
        None
    );
}

#[test]
fn overlapping_customer_assignments_never_pick_an_arbitrary_list() {
    let assignments = vec![
        CustomerAssignment {
            id: 1,
            customer: customer(),
            list_id: 10,
            validity: Validity::default(),
        },
        CustomerAssignment {
            id: 2,
            customer: customer(),
            list_id: 20,
            validity: Validity::default(),
        },
    ];
    assert_eq!(
        engine::select_list(&assignments, Some(customer()), date("2026-10-15"), Some(30))
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
}

#[test]
fn published_snapshot_is_independent_of_later_draft_edits() {
    let mut draft = list(vec![entry(1, None, "1", "50")]);
    let snapshot = super::snapshot::RevisionSnapshot::capture(&draft).unwrap();
    let (value, fingerprint) = snapshot.encode().unwrap();
    draft.entries[0].unit_price = money("99", "EUR");
    draft.validity.until = Some(date("2026-01-01"));
    let restored = super::snapshot::RevisionSnapshot::decode(value, &fingerprint)
        .unwrap()
        .restore()
        .unwrap();
    assert_eq!(
        *selected(&restored, input("1")).unit_price.amount(),
        decimal("50")
    );
}

#[test]
fn snapshot_fingerprint_is_canonical_but_changes_with_price_or_identity() {
    let original = list(vec![
        entry(1, None, "1", "50.00"),
        entry(2, None, "10", "45"),
    ]);
    let fingerprint = |list: &PriceListRevision| {
        super::snapshot::RevisionSnapshot::capture(list)
            .unwrap()
            .encode()
            .unwrap()
            .1
    };
    let expected = fingerprint(&original);
    let mut reordered = original.clone();
    reordered.entries.reverse();
    reordered.entries[1].unit_price = money("50", "EUR");
    assert_eq!(fingerprint(&reordered), expected);
    reordered.entries[1].unit_price = money("50.01", "EUR");
    assert_ne!(fingerprint(&reordered), expected);
    let mut different = original;
    different.entries[0].item.table_id += 1;
    assert_ne!(fingerprint(&different), expected);
}

#[test]
fn corrupt_snapshots_are_rejected_instead_of_reconstructed_from_current_prices() {
    let snapshot =
        super::snapshot::RevisionSnapshot::capture(&list(vec![entry(1, None, "1", "50")])).unwrap();
    let (mut value, fingerprint) = snapshot.encode().unwrap();
    assert!(super::snapshot::RevisionSnapshot::decode(value.clone(), "wrong").is_err());
    value["entries"][0]["unit_price"] = serde_json::json!("49");
    assert_eq!(
        super::snapshot::RevisionSnapshot::decode(value.clone(), &fingerprint)
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    value["entries"][0]["unit_price"] = serde_json::json!("NaN");
    assert_eq!(
        super::snapshot::RevisionSnapshot::decode(value, &fingerprint)
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
}

#[test]
fn source_column_mapping_uses_metadata_identity_after_alias_changes() {
    use super::source::{SourceColumn, column};
    let mut columns = vec![SourceColumn {
        id: 8,
        physical: "3".into(),
        alias: "Unit price".into(),
        field_type: FieldType::Money,
        currency: Some("EUR".into()),
        target_table: None,
        version_column: None,
    }];
    columns[0].alias = "3".into();
    let price = column(&columns, 8).unwrap();
    assert_eq!(price.physical, "3");
    price.require_type(&[FieldType::Money]).unwrap();
    assert!(price.require_link().is_err());
    assert!(column(&columns, 3).is_err());
    assert!(column(&columns, 9).is_err());
}
#[test]
fn unrelated_list_edits_do_not_publish_another_revision() {
    use super::configuration::should_publish;
    use super::model::Publication;
    use crate::capabilities::contracts::RowMutation;

    assert!(!should_publish(
        RowMutation::Update,
        None,
        Publication::Published
    ));
    assert!(!should_publish(
        RowMutation::Update,
        Some(Publication::Published),
        Publication::Published
    ));
    assert!(should_publish(
        RowMutation::Update,
        Some(Publication::Draft),
        Publication::Published
    ));
    assert!(should_publish(
        RowMutation::Insert,
        None,
        Publication::Published
    ));
    assert!(!should_publish(
        RowMutation::Update,
        Some(Publication::Published),
        Publication::Draft
    ));
}

#[test]
fn pricing_input_evidence_compares_values_without_decimal_scale_noise() {
    use super::evaluation::InputEvidence;

    let original = InputEvidence::capture(input("10.00"), "EUR");
    assert_eq!(original, InputEvidence::capture(input("10"), "EUR"));
    let mut stored = serde_json::to_value(&original).unwrap();
    stored["quantity"] = "10.00".into();
    assert_eq!(original, serde_json::from_value::<InputEvidence>(stored).unwrap());
    assert_ne!(original, InputEvidence::capture(input("10.01"), "EUR"));
    assert_ne!(original, InputEvidence::capture(input("10"), "USD"));
    let mut changed = input("10");
    changed.customer = None;
    assert_ne!(original, InputEvidence::capture(changed, "EUR"));
}

#[test]
fn pricing_choices_have_stable_fingerprints_and_reject_conflicting_choices() {
    use super::options::{BindingChoice, PriceChoice, SaveOptions};

    let choice = |id| BindingChoice {
        binding_id: id,
        choice: PriceChoice::Manual {
            reason: "Agreed on call".into(),
            fingerprint: None,
        },
        conversion_options: None,
    };
    let forward = SaveOptions {
        choices: vec![choice(1), choice(2)],
    };
    let reverse = SaveOptions {
        choices: vec![choice(2), choice(1)],
    };
    assert_eq!(
        forward.fingerprint().unwrap(),
        reverse.fingerprint().unwrap()
    );
    assert!(
        SaveOptions {
            choices: vec![choice(1), choice(1)]
        }
        .validate()
        .is_err()
    );
    let changed = SaveOptions {
        choices: vec![
            BindingChoice {
                binding_id: 1,
                choice: PriceChoice::Keep {
                    reason: "Agreed on call".into(),
                    fingerprint: None,
                },
                conversion_options: None,
            },
            choice(2),
        ],
    };
    assert_ne!(
        forward.fingerprint().unwrap(),
        changed.fingerprint().unwrap()
    );
}

#[test]
fn priced_accounting_save_requires_both_modules_and_preserves_both_options() {
    use super::options::{BindingChoice, PriceChoice, SaveOptions};
    use crate::capabilities::{RowOptions, RowOptionsRequest, registry};

    let accounting = RowOptionsRequest::Accounting(
        crate::currency_conversion::CurrencyConversionOptions::default(),
    )
    .prepare();
    let original_fingerprint = accounting.fingerprint().to_vec();
    let pricing = SaveOptions {
        choices: vec![BindingChoice {
            binding_id: 1,
            choice: PriceChoice::Manual {
                reason: String::new(),
                fingerprint: None,
            },
            conversion_options: None,
        }],
    };
    let combined = RowOptions::with_pricing(Some(accounting), pricing).unwrap();
    assert!(combined.values().accounting.is_some());
    assert!(combined.values().pricing.is_some());
    assert_ne!(combined.fingerprint(), original_fingerprint.as_slice());
    for modules in [
        vec!["pricing".into()],
        vec!["accounting".into()],
        Vec::new(),
    ] {
        assert!(
            registry()
                .selected(&modules)
                .unwrap()
                .validate_row_options(Some(combined.values()))
                .is_err()
        );
    }
    registry()
        .selected(&["pricing".into(), "accounting".into()])
        .unwrap()
        .validate_row_options(Some(combined.values()))
        .unwrap();
}

#[test]
fn public_pricing_choices_reject_unknown_and_contradictory_operations() {
    use super::options::{PriceChoice, SaveOptions};
    use common::proto::komp_ac::pricing::{PricingChoice, PricingChoiceKind};

    let input = PricingChoice {
        binding_id: 1,
        kind: PricingChoiceKind::Manual as i32,
        reason: "Customer agreement".into(),
        ..Default::default()
    };
    let options = SaveOptions::from_proto(vec![input.clone()]).unwrap();
    assert!(
        matches!(&options.choices[0].choice, PriceChoice::Manual { reason, .. } if reason == "Customer agreement")
    );
    assert!(
        SaveOptions::from_proto(vec![PricingChoice {
            kind: -1,
            ..input.clone()
        }])
        .is_err()
    );
    assert!(
        SaveOptions::from_proto(vec![PricingChoice {
            fingerprint: "a".repeat(64),
            ..input.clone()
        }])
        .is_ok()
    );
    assert!(
        SaveOptions::from_proto(vec![PricingChoice {
            fingerprint: "invalid".into(),
            ..input.clone()
        }])
        .is_err()
    );
    assert!(
        SaveOptions::from_proto(vec![PricingChoice {
            kind: PricingChoiceKind::Suggestion as i32,
            fingerprint: "a".repeat(64),
            ..input.clone()
        }])
        .is_err()
    );
    assert!(
        SaveOptions::from_proto(vec![PricingChoice {
            kind: PricingChoiceKind::Keep as i32,
            reason: String::new(),
            ..input
        }])
        .is_ok()
    );
}

#[test]
fn pricing_transport_preserves_exact_amounts_and_typed_outcomes() {
    use common::proto::komp_ac::common::Money;
    use common::proto::komp_ac::pricing::{PricePreview, PricingOutcome};
    use prost::Message;

    let preview = PricePreview {
        binding_id: 1,
        outcome: PricingOutcome::Suggested as i32,
        suggested_price: Some(Money {
            amount: "123456789012345678.123456789".into(),
            currency: "KWD".into(),
        }),
        fingerprint: "b".repeat(64),
        ..Default::default()
    };
    assert_eq!(
        PricePreview::decode(preview.encode_to_vec().as_slice()).unwrap(),
        preview
    );
    let json = serde_json::to_value(&preview).unwrap();
    assert_eq!(
        json["suggested_price"]["amount"],
        "123456789012345678.123456789"
    );
    assert_eq!(
        serde_json::from_value::<PricePreview>(json).unwrap(),
        preview
    );
}

fn portable_pricing_setup(source: i64, list: i64, policy: i64) -> serde_json::Value {
    let column = |table: &str, alias: &str| {
        serde_json::json!({
            "table": { "name": table, "global": false }, "alias": alias,
        })
    };
    serde_json::json!({
        "version": 1,
        "sources": [{ "key": source, "name": "Catalogue", "entries": { "name": "prices", "global": false },
            "assignments": null, "columns": {
                "list_column_id": column("prices", "list"), "item_column_id": column("prices", "product"),
                "quantity_column_id": column("prices", "minimum"), "price_column_id": column("prices", "price"),
            } }],
        "policies": [{ "key": policy, "name": "Standard", "policy": {
            "selection": "customer_then_quantity", "missing": "allow_manual", "manual": "allowed",
            "require_manual_reason": false, "rounding": "none",
        } }],
        "lists": [{ "key": list, "name": "Retail", "source": source,
            "valid_from": "2026-01-01", "valid_until": null }],
        "bindings": [{ "name": "Sale price", "source": source, "policy": policy, "default_list": list,
            "sales": { "name": "sales", "global": false }, "enabled": true, "columns": {
                "item_column_id": column("sales", "product"), "quantity_column_id": column("sales", "quantity"),
                "date_column_id": column("sales", "date"), "price_column_id": column("sales", "price"),
            } }],
    })
}

#[test]
fn portable_pricing_rekeys_local_references_without_database_identity() {
    use super::portable::Configuration;

    let decode = |value| {
        serde_json::from_value::<Configuration>(value)
            .unwrap()
            .canonical()
            .unwrap()
    };
    let first = decode(portable_pricing_setup(100, 200, 300));
    let copied = decode(portable_pricing_setup(7, 8, 9));
    assert_eq!(first, copied);
    assert_eq!(first.clone().canonical().unwrap(), first);
    let json = serde_json::to_value(first).unwrap();
    assert_eq!(json["bindings"][0]["default_list"], json["lists"][0]["key"]);
    assert!(json["lists"][0].get("publication").is_none());
    assert!(json.get("decisions").is_none());
}

#[test]
fn portable_pricing_rejects_broken_references_and_preserves_linked_field_paths() {
    use super::portable::Configuration;

    let validate = |value| {
        serde_json::from_value::<Configuration>(value)
            .unwrap()
            .canonical()
    };
    let base = portable_pricing_setup(1, 2, 3);
    let mut unknown_list = base.clone();
    unknown_list["bindings"][0]["default_list"] = 999.into();
    assert!(validate(unknown_list).is_err());
    let mut wrong_table = base.clone();
    wrong_table["bindings"][0]["columns"]["price_column_id"]["table"]["name"] = "other".into();
    assert!(validate(wrong_table).is_err());
    let mut reversed_dates = base.clone();
    reversed_dates["lists"][0]["valid_until"] = "2025-12-31".into();
    assert!(validate(reversed_dates).is_err());
    let mut duplicate = base.clone();
    duplicate["bindings"]
        .as_array_mut()
        .unwrap()
        .push(base["bindings"][0].clone());
    assert!(validate(duplicate).is_err());
    let mut indirect = base.clone();
    indirect["bindings"][0]["columns"]["date_column_id"]["table"]["name"] = "orders".into();
    assert!(validate(indirect.clone()).is_err());
    indirect["bindings"][0]["columns"]["date_link_column_id"] = serde_json::json!({
        "table": { "name": "sales", "global": false }, "alias": "order",
    });
    let configuration = validate(indirect).unwrap();
    assert!(
        configuration
            .table_references()
            .iter()
            .any(|table| table.name == "orders")
    );
    let mut unknown = base;
    unknown["lists"][0]["publication"] = "published".into();
    assert!(serde_json::from_value::<Configuration>(unknown).is_err());
}

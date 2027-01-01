use std::collections::BTreeSet;

use super::*;

fn module(id: &str) -> Module {
    *super::super::registry().entries.iter().find(|module| module.id() == id).expect("an installed module")
}

fn listed(id: &str, table: ExposedTable) -> DeclaredTable {
    DeclaredTable::listed(TableOwner::Module(module(id)), table)
}

fn names(reservation: Reservation) -> BTreeSet<&'static str> {
    installed().tables().iter().filter(|table| table.reservation() == reservation).map(DeclaredTable::name).collect()
}

#[test]
fn the_installed_modules_declare_their_tables_without_a_conflict() {
    assert_eq!(installed().conflict, None);
    installed().validate().unwrap();
}

/// A name that joins this list can already belong to a table somebody made. A
/// name that leaves it lets a user's table stand in the way of the module.
#[test]
fn the_reserved_names_are_exactly_these() {
    let mut expected = BTreeSet::from([
        "quantity_ledger",
        "ledger_accounts", "journal_books", "journal_lines", "journal_line_corrections", "periods", "period_balances",
        "denomination_balances", "book_approvals", "closing_accounts", "pl_rules", "pl_transfers", "fx_rules", "fx_runs",
        "transfer_settings", "transfer_policy_history", "rounding_accounts", "rounding_rules", "stock_rules", "stock_rule_versions",
        "se_periods", "se_cash_accounts", "se_cash_history", "se_categories", "se_category_history", "se_book_classes",
        "se_class_history", "se_form_lines", "se_form_parts", "se_form_history", "se_fx_rules", "se_fx_history", "se_postings",
        "se_posting_lines", "se_obligations", "se_stock", "se_stock_counts", "se_count_lines",
        "bank_links", "bank_sources", "bank_imports", "bank_statements", "bank_matches", "bank_runs",
        "carry_account_settings", "carry_account_rules", "carry_account_closing_rules", "carry_account_runs", "carry_account_rows",
        "carryovers", "carryover_lines", "carryover_conditions", "carryover_allocations",
        "stock_settings", "stock_inputs", "stock_input_versions", "stock_policy_versions", "stock_pools", "stock_jobs",
        "stock_moves", "stock_move_versions", "stock_calcs", "stock_targets", "stock_results", "cost_acceptances",
        "result_outputs", "result_uses",
        "post_templates", "post_inputs", "post_lines", "post_values", "post_runs",
        "price_rules", "price_lists", "price_links", "price_choices", "list_versions", "sources",
        "sales_rules", "sales_line_rules",
        "doc_runs", "conversions", "rate_evidence", "registry", "company_directory", "e_inbox", "legal_archive",
    ]);
    if cfg!(feature = "custom_eshop") {
        expected.extend(["shops", "shop_links", "shop_fields", "shop_syncs"]);
    }
    assert_eq!(names(Reservation::Reserved), expected);
    for name in expected {
        assert!(super::super::registry().reserved_table(name), "{name}");
    }
}

#[test]
fn the_other_names_are_kept_by_their_module_or_by_nobody() {
    let by_module = BTreeSet::from([
        "active_templates", "doc_bindings", "doc_snapshots", "doc_templates", "doc_versions",
        "doc_template_heads", "doc_template_releases", "doc_draft_cycles", "doc_issue_rules",
        "custom_rates", "rate_sources",
    ]);
    assert_eq!(names(Reservation::ByModule), by_module);
    assert_eq!(names(Reservation::Free), BTreeSet::from(["official_rates", "rate_imports"]));
    for name in by_module.iter().chain(&["official_rates", "rate_imports", "orders"]) {
        assert!(!super::super::registry().reserved_table(name), "{name}");
    }
    // The module still refuses them, whatever the case.
    for name in by_module {
        assert!(super::super::registry().validate_table_rename(&name.to_ascii_uppercase()).is_err(), "{name}");
    }
    super::super::registry().validate_table_rename("official_rates").unwrap();
}

/// A selection knows only the names of its own modules, and the core ones.
#[test]
fn a_selection_reserves_the_names_of_its_modules() {
    let pricing = super::super::registry().selected(&["pricing".into()]).unwrap();
    assert!(pricing.reserved_table("sources"));
    assert!(pricing.reserved_table("quantity_ledger"));
    assert!(!pricing.reserved_table("journal_lines"));
    assert_eq!(installed().reservation("pricing", "journal_lines"), Reservation::Free);
}

#[test]
fn a_new_table_says_which_module_it_belongs_to() {
    for (id, name) in [("pricing", "pricing_offers"), ("accounting", "accounting_notes"), ("single_entry_accounting", "se_notes"), ("documents", "doc_notes")] {
        assert_eq!(conflict_between(&[listed(id, ExposedTable::shared(name))]), None, "{name}");
    }
    for (id, name, namespace) in [
        ("pricing", "offers", "pricing"),
        ("pricing", "pricingoffers", "pricing"),
        // The old name of another module helps nobody else.
        ("pricing", "periods", "pricing"),
        ("accounting", "se_notes", "accounting"),
    ] {
        assert_eq!(
            conflict_between(&[listed(id, ExposedTable::shared(name))]),
            Some(DeclarationConflict::Unqualified { owner: module(id).id(), name: name.into(), namespace }),
        );
    }
    // The catalog name counts. The stored one can be anything.
    assert_eq!(conflict_between(&[listed("pricing", ExposedTable::shared("offers").named("pricing_offers"))]), None);
}

#[test]
fn every_old_name_is_still_declared_and_still_old() {
    for (storage, names) in legacy_names::LEGACY_NAMES {
        for name in *names {
            let table = installed().tables().iter()
                .find(|table| table.owner.storage_id() == *storage && table.name() == *name)
                .unwrap_or_else(|| panic!("{storage} no longer declares {name}"));
            assert!(table.missing_namespace().is_some(), "{name} names its module");
        }
    }
}

#[test]
fn one_name_and_one_storage_belong_to_one_declaration() {
    let offers = || ExposedTable::shared("pricing_offers");
    let twice = conflict_between(&[listed("pricing", offers()), listed("pricing", offers().named("pricing_offers"))]);
    assert_eq!(twice, Some(DeclarationConflict::NameTaken { first: "pricing", second: "pricing", name: "pricing_offers".into() }));
    let aliased = conflict_between(&[listed("pricing", offers()), listed("pricing", offers().named("pricing_deals"))]);
    assert_eq!(aliased, Some(DeclarationConflict::RelationTaken { first: "pricing", second: "pricing", relation: "pricing_offers".into() }));
    let between = conflict_between(&[listed("pricing", offers()), listed("accounting", offers().named("accounting_offers"))]);
    assert_eq!(between, Some(DeclarationConflict::RelationTaken { first: "pricing", second: "accounting", relation: "pricing_offers".into() }));
    // The same relation name in another schema is another table.
    let elsewhere = ExposedTable::in_schema("prices", "pricing_offers").named("pricing_deals");
    assert_eq!(conflict_between(&[listed("pricing", offers()), listed("pricing", elsewhere)]), None);
}

#[test]
fn modules_with_one_storage_declare_it_alike() {
    let runs = || ExposedTable::shared("carry_account_runs");
    assert_eq!(conflict_between(&[listed("carry_basic", runs()), listed("carry_exact", runs())]), None);
    let different = conflict_between(&[listed("carry_basic", runs()), listed("carry_exact", runs().display_by("id"))]);
    assert_eq!(different, Some(DeclarationConflict::NameTaken { first: "carry_basic", second: "carry_exact", name: "carry_account_runs".into() }));
}

#[test]
fn a_name_leaves_room_for_the_names_made_from_it() {
    use crate::catalog::shared::object_naming::{MAX_IDENTIFIER_LENGTH, foreign_key_index_name};

    let longest = format!("pricing_{}", "x".repeat(MAX_TABLE_NAME_LENGTH - "pricing_".len()));
    let longer = format!("{longest}x");
    assert_eq!(conflict_between(&[listed("pricing", ExposedTable::shared(longest.as_str()))]), None);
    let too_long = Some(DeclarationConflict::TooLong { owner: "pricing", name: longer.clone() });
    assert_eq!(conflict_between(&[listed("pricing", ExposedTable::shared(longer.as_str()))]), too_long);
    // A short catalog name does not save a relation that is too long.
    assert_eq!(conflict_between(&[listed("pricing", ExposedTable::shared(longer.as_str()).named("pricing_offers"))]), too_long);
    for malformed in ["pricing_Offers", "pricing-offers", "pricing_ceny_ž", ""] {
        assert_eq!(
            conflict_between(&[listed("pricing", ExposedTable::shared(malformed))]),
            Some(DeclarationConflict::Malformed { owner: "pricing", name: malformed.into() }),
        );
    }
    let columns = common::system_column::system_column_names().collect::<Vec<_>>();
    for table in installed().tables() {
        for column in &columns {
            assert!(foreign_key_index_name(table.name(), column).len() <= MAX_IDENTIFIER_LENGTH, "{}", table.name());
        }
    }
}

#[test]
fn rules_name_only_declared_tables() {
    for id in ["pricing", "documents"] {
        assert!(matches!(undeclared(&module(id), &[]), Some(DeclarationConflict::Undeclared { .. })), "{id}");
        assert_eq!(undeclared(&module(id), installed().tables()), None);
    }
    // A fixed policy of a table whose name anybody can take would reach their table.
    let free = listed("documents", ExposedTable::shared("doc_runs").reservation(Reservation::Free));
    assert_eq!(undeclared(&module("documents"), &[free]), Some(DeclarationConflict::Undeclared { owner: "documents", name: "doc_runs" }));
}

#[test]
fn a_declared_mistake_is_explained_without_its_details() {
    let status = TableCatalog {
        tables: Vec::new(),
        conflict: Some(DeclarationConflict::Undeclared { owner: "documents", name: "doc_runs" }),
    }.validate().unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(!status.message().contains("doc_runs"), "{}", status.message());
}

/// The blueprint adapter lists the accounting tables once more.
#[test]
fn the_accounting_blueprint_lists_the_declared_tables() {
    let declared = module("accounting").tables().iter().map(|table| table.name().to_owned()).collect::<BTreeSet<_>>();
    let listed = crate::modules::accounting::tables::CATALOG_TABLES.iter().map(|name| (*name).to_owned()).collect::<BTreeSet<_>>();
    assert_eq!(declared, listed);
}

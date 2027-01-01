//! Table names from before a name had to say which module it belongs to.
//!
//! They stay. A catalog name is saved in table definitions, permissions, links,
//! scripts, blueprints and the history of records, so a new one would break
//! what people already made. A new table takes the prefix of its module and
//! never joins this list. Where the stored name differs, use `.named()`.

/// By the id the module stores its tables under.
pub(super) const LEGACY_NAMES: &[(&str, &[&str])] = &[
    ("accounting", &[
        "ledger_accounts", "journal_books", "journal_lines", "journal_line_corrections", "periods", "period_balances",
        "denomination_balances", "book_approvals", "closing_accounts", "pl_rules", "pl_transfers", "fx_rules", "fx_runs",
        "transfer_settings", "transfer_policy_history", "rounding_accounts", "rounding_rules", "stock_rules", "stock_rule_versions",
    ]),
    ("bank_reconciliation", &["bank_links", "bank_sources", "bank_imports", "bank_statements", "bank_matches", "bank_runs"]),
    ("carry_accounts", &[
        "carry_account_settings", "carry_account_rules", "carry_account_closing_rules", "carry_account_runs", "carry_account_rows",
    ]),
    ("carry_manual", &["carryovers", "carryover_lines", "carryover_conditions", "carryover_allocations"]),
    ("companies", &["registry"]),
    ("documents", &["active_templates"]),
    ("einvoicing", &["e_inbox"]),
    #[cfg(feature = "custom_eshop")]
    ("eshop", &["shops", "shop_links", "shop_fields", "shop_syncs"]),
    ("exchange_rates", &["custom_rates", "rate_sources", "rate_evidence", "conversions", "official_rates", "rate_imports"]),
    ("inventory_valuation", &[
        "stock_settings", "stock_inputs", "stock_input_versions", "stock_policy_versions", "stock_pools", "stock_jobs",
        "stock_moves", "stock_move_versions", "stock_calcs", "stock_targets", "stock_results", "cost_acceptances",
        "result_outputs", "result_uses",
    ]),
    ("posting_templates", &["post_templates", "post_inputs", "post_lines", "post_values", "post_runs"]),
    ("pricing", &["price_rules", "price_lists", "price_links", "price_choices", "list_versions", "sources"]),
];

pub(super) fn contains(storage: &str, name: &str) -> bool {
    LEGACY_NAMES.iter().any(|(owner, names)| *owner == storage && names.contains(&name))
}

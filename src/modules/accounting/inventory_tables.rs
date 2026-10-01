use crate::catalog::module_tables::exposure::ExposedTable;

pub(super) const ACCOUNTING_RULES: &str = "inventory_accounting_rules";
pub(super) const ACCOUNTING_RULE_REVISIONS: &str = "inventory_accounting_rule_revisions";
pub(super) const ACCOUNTING_OBLIGATIONS: &str = "inventory_accounting_obligations";
pub(super) const RECOGNITION_RUNS: &str = "inventory_recognition_runs";
pub(super) const RECOGNITION_ITEMS: &str = "inventory_recognition_items";

pub(super) fn declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::shared(ACCOUNTING_RULES)
            .columns([
                "name",
                "effect",
                "binding_id",
                "asset_account_id",
                "offset_account_id",
                "recognition_trigger",
                "enabled",
            ])
            .catalog_managed()
            .display_by("name")
            .logical_type("effect", "inventory_accounting_effect")
            .logical_type("asset_account_id", "inventory_account_ref")
            .logical_type("offset_account_id", "inventory_account_ref")
            .logical_type("recognition_trigger", "inventory_recognition_trigger")
            .requires_module("inventory_valuation"),
        ExposedTable::shared(ACCOUNTING_RULE_REVISIONS)
            .columns(["rule_id", "source_revision", "fingerprint", "accepted_by"])
            .requires_module("inventory_valuation"),
        ExposedTable::shared(ACCOUNTING_OBLIGATIONS)
            .columns([
                "calculation_id",
                "event_id",
                "effect",
                "rule_id",
                "state",
                "recognition_date",
                "amount",
                "currency",
                "journal_id",
                "previous_obligation_id",
            ])
            .requires_module("inventory_valuation"),
        ExposedTable::shared(RECOGNITION_RUNS)
            .columns(["actor_id", "state", "applied_at"])
            .requires_module("inventory_valuation"),
        ExposedTable::shared(RECOGNITION_ITEMS)
            .columns(["run_id", "obligation_id", "journal_id"])
            .requires_module("inventory_valuation"),
    ]
}

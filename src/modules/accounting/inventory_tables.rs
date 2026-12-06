use common::field_type::AccountingField;
use crate::catalog::module_tables::exposure::ExposedTable;

pub(super) const ACCOUNTING_RULES: &str = "stock_rules";
pub(super) const ACCOUNTING_RULE_REVISIONS: &str = "stock_rule_versions";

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
            .logical_type("effect", AccountingField::InventoryAccountingEffect)
            .logical_type("asset_account_id", AccountingField::InventoryAccountRef)
            .logical_type("offset_account_id", AccountingField::InventoryAccountRef)
            .logical_type("recognition_trigger", AccountingField::InventoryRecognitionTrigger)
            .requires_module("inventory_valuation"),
        ExposedTable::shared(ACCOUNTING_RULE_REVISIONS)
            .columns(["rule_id", "source_revision", "fingerprint", "accepted_by"])
            .requires_module("inventory_valuation"),
    ]
}

use crate::catalog::module_tables::exposure::ExposedTable;
use common::field_type::AccountingField;

pub(super) const ALL: &[&str] = &[
    "carryovers",
    "carryover_lines",
    "carryover_conditions",
    "carryover_allocations",
];
pub(super) fn declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::shared(super::TRANSFERS)
            .columns(["source_period_id", "conversion_rate", "conversion_reason"])
            .catalog_managed()
            .display_by("source_period_id"),
        ExposedTable::shared(super::LINES)
            .columns([
                "transfer_id",
                "label",
                "kind",
                "group_by",
                "take",
                "take_amount",
                "take_quantity",
                "when_sign",
                "target_mode",
                "target_account",
                "counter_account",
                "rewrite_from",
            ])
            .catalog_managed()
            .link("transfer_id", super::TRANSFERS, "transfer_version")
            .link(
                "target_account",
                "ledger_accounts",
                "target_account_version",
            )
            .link(
                "counter_account",
                "ledger_accounts",
                "counter_account_version",
            )
            .logical_type("kind", AccountingField::CarryForwardLineKind)
            .logical_type("group_by", AccountingField::CarryForwardGroupBy)
            .logical_type("take", AccountingField::CarryForwardTake)
            .logical_type("when_sign", AccountingField::CarryForwardWhen)
            .logical_type("target_mode", AccountingField::CarryForwardTargetMode)
            .display_columns(["label", "target_account"]),
        ExposedTable::shared(super::CONDITIONS)
            .columns(["line_id", "attribute", "operator", "value"])
            .catalog_managed()
            .link("line_id", super::LINES, "line_version")
            .logical_type("attribute", AccountingField::CarryForwardAttribute)
            .logical_type("operator", AccountingField::CarryForwardOperator)
            .display_columns(["attribute", "operator", "value"]),
        ExposedTable::shared(super::ALLOCATIONS)
            .columns([
                "transfer_id",
                "line_id",
                "source_account",
                "source_amount",
                "share",
                "target_account",
                "amount",
                "quantity",
                "quantity_currency",
            ])
            .created_at("stored_at")
            .display_by("target_account"),
    ]
}

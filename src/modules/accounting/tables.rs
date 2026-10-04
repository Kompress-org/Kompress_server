use crate::catalog::module_tables::exposure::ExposedTable;
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) const CATALOG_TABLES: &[&str] = &[
    "inventory_accounting_rules", "inventory_accounting_rule_revisions", "inventory_accounting_obligations",
    "inventory_recognition_runs", "inventory_recognition_items",
    "ledger_accounts", "general_ledger", "journal_lines", "accounting_periods",
    "accounting_period_balances", "accounting_period_denomination_balances",
    "accounting_profile_approvals", "journal_line_corrections", "accounting_revaluation_runs",
    "accounting_profit_loss_transfer_runs", "profit_loss_transfer_rules", "currency_revaluation_rules",
    "accounting_transfer_policy", "accounting_transfer_policy_history",
    "accounting_transfer_settings", "accounting_closing_accounts",
    "accounting_cash_rounding_accounts", "accounting_cash_rounding_rules",
];

pub(crate) fn declarations() -> Vec<ExposedTable> {
    let mut tables = vec![
        ExposedTable::shared("ledger_accounts").columns([
            "segment", "full_path", "parent_account_id", "denomination_currency",
            "debit", "credit", "subaccount_debit", "subaccount_credit",
            "closed", "open", "total", "denomination_balance",
        ]).display_by("full_path"),
        ExposedTable::shared(super::cash_rounding::ACCOUNTS)
            .columns(["gain_account", "loss_account"]).catalog_managed()
            .link("gain_account", "ledger_accounts", "gain_account_version")
            .link("loss_account", "ledger_accounts", "loss_account_version"),
        ExposedTable::shared(super::cash_rounding::RULES)
            .columns(["table_id", "amount_due_column_id", "amount_due_link_column_id",
                "amount_paid_column_id", "payment_method_column_id", "increment", "enabled"])
            .catalog_managed().logical_type("table_id", "accounting_table_ref")
            .logical_type("amount_due_column_id", "accounting_column_ref")
            .logical_type("amount_due_link_column_id", "accounting_column_ref")
            .logical_type("amount_paid_column_id", "accounting_column_ref")
            .logical_type("payment_method_column_id", "accounting_column_ref"),
        ExposedTable::shared(super::transfer_policy::TABLE)
            .columns(super::transfer_policy::COLUMNS.iter().copied()).catalog_managed(),
        ExposedTable::shared(super::transfer_policy::LEGACY_TABLE)
            .columns(super::transfer_policy::LEGACY_COLUMNS.iter().copied()).catalog_managed(),
        ExposedTable::shared(super::periods::profit_loss::CLOSING_ACCOUNTS)
            .columns(["account"]).catalog_managed()
            .link("account", "ledger_accounts", "account_version").display_by("account"),
        ExposedTable::shared("accounting_transfer_policy_history")
            .columns(["policy", "changed_by", "changed_at"]).created_at("changed_at"),
        ExposedTable::shared(super::periods::profit_loss_setup::TABLE)
            .columns(["result_account"])
            .catalog_managed()
            .link("result_account", "ledger_accounts", "result_account_version")
            .display_by("result_account"),
        ExposedTable::shared(super::periods::revaluation_setup::TABLE)
            .columns([
                "account", "mode", "reason", "adjustment_account", "gain_account",
                "loss_account", "policy", "rate_source", "period",
            ])
            .catalog_managed()
            .logical_type("mode", "account_revaluation_mode")
            .logical_type("policy", "account_revaluation_policy")
            .logical_type("rate_source", "account_revaluation_source")
            .logical_type("period", "account_revaluation_period")
            .link("account", "ledger_accounts", "account_version")
            .link("adjustment_account", "ledger_accounts", "adjustment_account_version")
            .link("gain_account", "ledger_accounts", "gain_account_version")
            .link("loss_account", "ledger_accounts", "loss_account_version")
            .display_columns(["account", "mode"]),
        ExposedTable::shared("general_ledger").columns([
            "journal_name", "currency", "description", "accounting_period_id",
            "total_debit", "total_credit", "active_line_count", "balance",
            "closed", "closed_at", "closed_by",
        ]).display_by("journal_name"),
        ExposedTable::shared("journal_lines").columns([
            "journal_entry_id", "line_number", "source_table_definition_id",
            "source_record_id", "source_row_revision", "source_component", "account_ref", "side",
            "amount", "description", "deleted_at", "original_amount",
            "original_currency", "conversion_evidence_id", "conversion_table_definition_id",
        ]).alias("account_ref", "Account path").display_columns(["journal_entry_id", "line_number"]),
        ExposedTable::shared("accounting_periods").columns([
            "period_start", "period_end", "period_type", "status", "previous_period_id",
            "closed_at", "closed_by", "updated_at",
        ]).display_columns(["period_start", "period_end"]),
        ExposedTable::shared("accounting_period_balances").columns([
            "period_id", "account_segments", "currency", "opening_balance",
            "period_debit", "period_credit", "closing_balance",
        ]).display_columns(["period_id", "account_segments"]),
        ExposedTable::shared("accounting_period_denomination_balances").columns([
            "period_id", "account_segments", "denomination_currency", "opening_quantity",
            "period_debit_quantity", "period_credit_quantity", "closing_quantity",
        ]).display_columns(["period_id", "account_segments"]),
        ExposedTable::shared("accounting_profile_approvals")
            .columns(["approved_at", "approved_by_user_id"]).created_at("approved_at"),
        ExposedTable::shared("journal_line_corrections").columns([
            "journal_id", "original_line_id", "replacement_line_id", "reason", "corrected_by_user_id",
        ]).display_columns(["journal_id", "original_line_id"]),
        ExposedTable::shared("accounting_profit_loss_transfer_runs").columns([
            "period_id", "journal_id", "reversal_journal_id", "evidence", "policy_snapshot",
            "created_by", "reversed_at", "reversed_by",
        ]).display_by("period_id"),
        ExposedTable::shared("accounting_revaluation_runs").columns([
            "period_id", "journal_id", "reversal_journal_id", "evidence",
            "created_by", "reversed_at", "reversed_by",
        ]).display_by("period_id"),
    ];
    tables.extend(super::inventory_tables::declarations());
    tables
}

pub(super) async fn register(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile: &str,
) -> Result<(), Status> {
    if profile == crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME {
        return Ok(());
    }
    let selected = crate::capabilities::for_profile_on(&mut **tx, profile).await?;
    for table in declarations() {
        if table.required_modules().any(|module_id| !selected.contains(module_id)) {
            continue;
        }
        crate::catalog::module_tables::registration::register_exposed(
            tx, "accounting", schema_id, profile, &table,
        ).await?;
    }
    Ok(())
}

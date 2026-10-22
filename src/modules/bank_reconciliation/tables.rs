use common::field_type::BankReconciliationField;
use crate::catalog::module_tables::exposure::ExposedTable;

pub(super) const BINDINGS: &str = "bank_bindings";
pub(super) const SOURCES: &str = "bank_binding_sources";
pub(super) const EDITABLE: &[&str] = &[BINDINGS, SOURCES];
pub(super) const ALL: &[&str] = &[
    BINDINGS,
    SOURCES,
    "bank_imports",
    "bank_statements",
    "bank_matches",
    "bank_reconciliation_runs",
];

pub(super) fn declarations() -> Vec<ExposedTable> {
    let bindings = ExposedTable::shared(BINDINGS)
        .columns([
            "name",
            "bank",
            "account_table_id",
            "account_row_id",
            "iban_column_id",
            "currency_column_id",
            "account_link_column_id",
            "ledger_start_date",
            "ledger_opening_balance",
        ])
        .catalog_managed()
        .logical_type("bank", BankReconciliationField::Bank)
        .logical_type("account_table_id", BankReconciliationField::TableRef)
        .logical_type("iban_column_id", BankReconciliationField::ColumnRef)
        .logical_type("currency_column_id", BankReconciliationField::ColumnRef)
        .logical_type("account_link_column_id", BankReconciliationField::ColumnRef)
        .display_by("name");
    let mut sources = ExposedTable::shared(SOURCES)
        .columns([
            "binding_id",
            "kind",
            "table_id",
            "amount_column_id",
            "credit_column_id",
            "date_column_id",
            "reference_column_id",
            "counterparty_column_id",
            "account_column_id",
            "currency_column_id",
            "flow",
        ])
        .catalog_managed()
        .link("binding_id", BINDINGS, "binding_version")
        .logical_type("kind", BankReconciliationField::SourceKind)
        .logical_type("table_id", BankReconciliationField::TableRef)
        .logical_type("flow", BankReconciliationField::Flow)
        .display_columns(["binding_id", "kind"]);
    for column in [
        "amount_column_id",
        "credit_column_id",
        "date_column_id",
        "reference_column_id",
        "counterparty_column_id",
        "account_column_id",
        "currency_column_id",
    ] {
        sources = sources.logical_type(column, BankReconciliationField::ColumnRef);
    }
    vec![
        bindings,
        sources,
        ExposedTable::shared("bank_imports")
            .columns(["filename", "sha256", "committed", "committed_at"])
            .display_by("filename"),
        ExposedTable::shared("bank_statements")
            .columns(["bank_reference", "from_date", "to_date"])
            .display_by("bank_reference"),
        ExposedTable::shared("bank_matches").columns(["entry_id", "kind", "state"]),
        ExposedTable::shared("bank_reconciliation_runs").columns(["binding_id", "actor"]),
    ]
}

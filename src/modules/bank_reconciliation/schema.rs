use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;

pub(super) const BANK: &str = "bank_reconciliation_bank";
pub(super) const SOURCE_KIND: &str = "bank_reconciliation_source_kind";
pub(super) const FLOW: &str = "bank_reconciliation_flow";
pub(super) const TABLE_REF: &str = "bank_reconciliation_table_ref";
pub(super) const COLUMN_REF: &str = "bank_reconciliation_column_ref";

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(BANK),
    ColumnTypeSpec::generated(SOURCE_KIND),
    ColumnTypeSpec::generated(FLOW),
    ColumnTypeSpec::generated(TABLE_REF),
    ColumnTypeSpec::generated(COLUMN_REF),
];

pub(super) fn storage_type(field_type: &str) -> Option<&'static str> {
    match field_type.to_ascii_lowercase().as_str() {
        TABLE_REF | COLUMN_REF => Some("BIGINT"),
        BANK | SOURCE_KIND | FLOW => Some("TEXT"),
        _ => None,
    }
}

/// Values parsed by `model::bank_code`, `model::kind_code` and `model::flow_code`.
pub(super) fn intrinsic_options(field_type: &str) -> Option<IntrinsicOptions> {
    let values: &'static [&'static str] = match field_type.to_ascii_lowercase().as_str() {
        BANK => &[
            "vub",
            "slsp",
            "tatra",
            "csob",
            "unicredit",
            "fio",
            "prima",
            "other",
        ],
        SOURCE_KIND => &["payment", "invoice", "ledger"],
        FLOW => &["signed", "incoming", "outgoing", "debit_credit"],
        _ => return None,
    };
    Some(IntrinsicOptions {
        values,
        case_insensitive: false,
    })
}

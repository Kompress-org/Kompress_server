use common::field_type::{FieldType, BankReconciliationField};
use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(FieldType::BankReconciliation(BankReconciliationField::Bank)),
    ColumnTypeSpec::generated(FieldType::BankReconciliation(BankReconciliationField::SourceKind)),
    ColumnTypeSpec::generated(FieldType::BankReconciliation(BankReconciliationField::Flow)),
    ColumnTypeSpec::generated(FieldType::BankReconciliation(BankReconciliationField::TableRef)),
    ColumnTypeSpec::generated(FieldType::BankReconciliation(BankReconciliationField::ColumnRef)),
];

pub(super) fn storage_type(field_type: &FieldType) -> Option<Storage> {
    let FieldType::BankReconciliation(kind) = field_type else {
        return None;
    };
    match kind {
        BankReconciliationField::TableRef | BankReconciliationField::ColumnRef => Some(Storage::BigInt),
        BankReconciliationField::Bank
        | BankReconciliationField::SourceKind
        | BankReconciliationField::Flow => Some(Storage::Text),
    }
}

/// Values parsed by `model::bank_code`, `model::kind_code` and `model::flow_code`.
pub(super) fn intrinsic_options(field_type: &FieldType) -> Option<IntrinsicOptions> {
    let FieldType::BankReconciliation(kind) = field_type else {
        return None;
    };
    let values: &'static [&'static str] = match kind {
        BankReconciliationField::Bank => &[
            "vub",
            "slsp",
            "tatra",
            "csob",
            "unicredit",
            "fio",
            "prima",
            "other",
        ],
        BankReconciliationField::SourceKind => &["payment", "invoice", "ledger"],
        BankReconciliationField::Flow => &["signed", "incoming", "outgoing", "debit_credit"],
        BankReconciliationField::TableRef | BankReconciliationField::ColumnRef => return None,
    };
    Some(IntrinsicOptions {
        values,
        case_insensitive: false,
    })
}

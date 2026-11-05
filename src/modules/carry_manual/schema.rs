use crate::column_types::registry::ColumnTypeSpec;
use common::field_type::{AccountingField, FieldType};
pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::CarryForwardLineKind)),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::CarryForwardGroupBy)),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::CarryForwardTake)),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::CarryForwardWhen)),
    ColumnTypeSpec::generated(FieldType::Accounting(
        AccountingField::CarryForwardTargetMode,
    )),
    ColumnTypeSpec::generated(FieldType::Accounting(
        AccountingField::CarryForwardAttribute,
    )),
    ColumnTypeSpec::generated(FieldType::Accounting(AccountingField::CarryForwardOperator)),
];

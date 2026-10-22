use common::field_type::{FieldType, SalesField};
use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(FieldType::Sales(SalesField::DocumentKind)),
    ColumnTypeSpec::generated(FieldType::Sales(SalesField::TableRef)),
    ColumnTypeSpec::generated(FieldType::Sales(SalesField::ColumnRef)),
];

pub(super) fn storage_type(field_type: &FieldType) -> Option<&'static str> {
    let FieldType::Sales(kind) = field_type else {
        return None;
    };
    match kind {
        SalesField::TableRef | SalesField::ColumnRef => Some("BIGINT"),
        SalesField::DocumentKind => Some("TEXT"),
    }
}

pub(super) fn intrinsic_options(field_type: &FieldType) -> Option<IntrinsicOptions> {
    let FieldType::Sales(kind) = field_type else {
        return None;
    };
    match kind {
        SalesField::DocumentKind => Some(IntrinsicOptions {
            values: super::model::KINDS,
            case_insensitive: false,
        }),
        SalesField::TableRef | SalesField::ColumnRef => None,
    }
}

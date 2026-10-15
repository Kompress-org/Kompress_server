use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated("sales_document_kind"),
    ColumnTypeSpec::generated("sales_table_ref"),
    ColumnTypeSpec::generated("sales_column_ref"),
];

pub(super) fn storage_type(field_type: &str) -> Option<&'static str> {
    match field_type.to_ascii_lowercase().as_str() {
        "sales_table_ref" | "sales_column_ref" => Some("BIGINT"),
        "sales_document_kind" => Some("TEXT"),
        _ => None,
    }
}

pub(super) fn intrinsic_options(field_type: &str) -> Option<IntrinsicOptions> {
    field_type
        .eq_ignore_ascii_case("sales_document_kind")
        .then_some(IntrinsicOptions {
            values: super::model::KINDS,
            case_insensitive: false,
        })
}

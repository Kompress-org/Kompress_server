use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated("posting_template_table_ref"),
    ColumnTypeSpec::generated("posting_template_column_ref"),
    ColumnTypeSpec::generated("posting_template_input_kind"),
    ColumnTypeSpec::generated("posting_template_side"),
];

pub(super) fn storage_type(field_type: &str) -> Option<&'static str> {
    match field_type.to_ascii_lowercase().as_str() {
        "posting_template_table_ref" | "posting_template_column_ref" => Some("BIGINT"),
        "posting_template_input_kind" | "posting_template_side" => Some("TEXT"),
        _ => None,
    }
}

pub(super) fn intrinsic_options(field_type: &str) -> Option<IntrinsicOptions> {
    let values: &'static [&'static str] = match field_type.to_ascii_lowercase().as_str() {
        "posting_template_input_kind" => super::model::InputKind::STORED,
        "posting_template_side" => &["debit", "credit"],
        _ => return None,
    };
    Some(IntrinsicOptions {
        values,
        case_insensitive: false,
    })
}

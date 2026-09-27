use crate::capabilities::contracts::IntrinsicOptions;
use crate::column_types::registry::ColumnTypeSpec;

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated("pricing_publication"),
    ColumnTypeSpec::generated("pricing_selection_strategy"),
    ColumnTypeSpec::generated("pricing_missing_policy"),
    ColumnTypeSpec::generated("pricing_manual_policy"),
    ColumnTypeSpec::generated("pricing_rounding"),
    ColumnTypeSpec::generated("pricing_origin"),
    ColumnTypeSpec::generated("pricing_table_ref"),
    ColumnTypeSpec::generated("pricing_column_ref"),
];

pub(super) fn storage_type(field_type: &str) -> Option<&'static str> {
    match field_type.to_ascii_lowercase().as_str() {
        "pricing_table_ref" | "pricing_column_ref" => Some("BIGINT"),
        "pricing_publication"
        | "pricing_selection_strategy"
        | "pricing_missing_policy"
        | "pricing_manual_policy"
        | "pricing_rounding"
        | "pricing_origin" => Some("TEXT"),
        _ => None,
    }
}

pub(super) fn intrinsic_options(field_type: &str) -> Option<IntrinsicOptions> {
    let values: &'static [&'static str] = match field_type.to_ascii_lowercase().as_str() {
        "pricing_publication" => &["draft", "published", "retired"],
        "pricing_selection_strategy" => &["customer_then_quantity"],
        "pricing_missing_policy" => &["allow_manual", "require_match"],
        "pricing_manual_policy" => &["allowed", "forbidden"],
        "pricing_rounding" => &["none", "half_up"],
        "pricing_origin" => &["rule", "manual", "retained"],
        _ => return None,
    };
    Some(IntrinsicOptions {
        values,
        case_insensitive: false,
    })
}

use crate::capabilities::contracts::IntrinsicOptions;
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;

pub(super) const CONNECTIONS: &str = "eshop_connections";
pub(super) const BINDINGS: &str = "eshop_bindings";
pub(super) const FIELDS: &str = "eshop_binding_fields";
pub(super) const RECORDS: &str = "eshop_records";
pub(super) const EDITABLE: &[&str] = &[BINDINGS, FIELDS];
pub(super) const ALL: &[&str] = &[CONNECTIONS, BINDINGS, FIELDS, RECORDS];

const TABLE_REF: &str = "eshop_table_ref";
const COLUMN_REF: &str = "eshop_column_ref";
const CONVERSION: &str = "eshop_conversion";

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(TABLE_REF),
    ColumnTypeSpec::generated(COLUMN_REF),
    ColumnTypeSpec::generated(CONVERSION),
];

pub(super) fn storage_type(field_type: &str) -> Option<&'static str> {
    match field_type.to_ascii_lowercase().as_str() {
        TABLE_REF | COLUMN_REF => Some("BIGINT"),
        CONVERSION => Some("TEXT"),
        _ => None,
    }
}

pub(super) fn intrinsic_options(field_type: &str) -> Option<IntrinsicOptions> {
    field_type
        .eq_ignore_ascii_case(CONVERSION)
        .then_some(IntrinsicOptions {
            values: super::model::Conversion::VALUES,
            case_insensitive: false,
        })
}

/// The connection token and manifest stay private; the connection itself is
/// configured through `ConfigureConnection`. Bindings and their field rows are
/// ordinary catalog rows, checked against the manifest when written.
pub(super) fn declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::shared(CONNECTIONS)
            .columns(["endpoint", "instance_id", "cursor"])
            .display_by("endpoint"),
        ExposedTable::shared(BINDINGS)
            .columns(["resource", "table_id", "enabled"])
            .catalog_managed()
            .logical_type("table_id", TABLE_REF)
            .display_by("resource"),
        ExposedTable::shared(FIELDS)
            .columns(["binding_id", "field", "column_id", "conversion"])
            .catalog_managed()
            .link("binding_id", BINDINGS, "binding_version")
            .logical_type("column_id", COLUMN_REF)
            .logical_type("conversion", CONVERSION)
            .display_columns(["field", "column_id"]),
        ExposedTable::shared(RECORDS)
            .columns([
                "resource",
                "shop_key",
                "table_id",
                "row_id",
                "shop_revision",
            ])
            .display_by("shop_key"),
    ]
}

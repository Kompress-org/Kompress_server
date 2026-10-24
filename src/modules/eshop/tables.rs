use common::field_type::{FieldType, EshopField};
use crate::capabilities::contracts::IntrinsicOptions;
use crate::catalog::module_tables::exposure::ExposedTable;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;

pub(super) const CONNECTIONS: &str = "eshop_connections";
pub(super) const BINDINGS: &str = "eshop_bindings";
pub(super) const FIELDS: &str = "eshop_binding_fields";
pub(super) const RECORDS: &str = "eshop_records";
pub(super) const EDITABLE: &[&str] = &[BINDINGS, FIELDS];
pub(super) const ALL: &[&str] = &[CONNECTIONS, BINDINGS, FIELDS, RECORDS];

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] = &[
    ColumnTypeSpec::generated(FieldType::Eshop(EshopField::TableRef)),
    ColumnTypeSpec::generated(FieldType::Eshop(EshopField::ColumnRef)),
    ColumnTypeSpec::generated(FieldType::Eshop(EshopField::Conversion)),
];

pub(super) fn storage_type(field_type: &FieldType) -> Option<Storage> {
    let FieldType::Eshop(kind) = field_type else {
        return None;
    };
    match kind {
        EshopField::TableRef | EshopField::ColumnRef => Some(Storage::BigInt),
        EshopField::Conversion => Some(Storage::Text),
    }
}

pub(super) fn intrinsic_options(field_type: &FieldType) -> Option<IntrinsicOptions> {
    let FieldType::Eshop(kind) = field_type else {
        return None;
    };
    match kind {
        EshopField::Conversion => Some(IntrinsicOptions {
            values: super::model::Conversion::VALUES,
            case_insensitive: false,
        }),
        EshopField::TableRef | EshopField::ColumnRef => None,
    }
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
            .logical_type("table_id", EshopField::TableRef)
            .display_by("resource"),
        ExposedTable::shared(FIELDS)
            .columns(["binding_id", "field", "column_id", "conversion"])
            .catalog_managed()
            .link("binding_id", BINDINGS, "binding_version")
            .logical_type("column_id", EshopField::ColumnRef)
            .logical_type("conversion", EshopField::Conversion)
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

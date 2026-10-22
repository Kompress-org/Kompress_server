use common::field_type::SalesField;
use crate::catalog::module_tables::exposure::ExposedTable;

pub(super) const BINDINGS: &str = "sales_bindings";
pub(super) const LINES: &str = "sales_line_bindings";
pub(super) const ALL: &[&str] = &[BINDINGS, LINES];

pub(super) fn declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::shared(BINDINGS)
            .columns([
                "name",
                "table_id",
                "kind",
                "state_column_id",
                "customer_column_id",
                "total_column_id",
            ])
            .catalog_managed()
            .alias("name", "Name")
            .alias("table_id", "Document table")
            .alias("kind", "Workflow")
            .alias("state_column_id", "State column")
            .alias("customer_column_id", "Customer column")
            .alias("total_column_id", "Total column")
            .logical_type("table_id", SalesField::TableRef)
            .logical_type("kind", SalesField::DocumentKind)
            .logical_type("state_column_id", SalesField::ColumnRef)
            .logical_type("customer_column_id", SalesField::ColumnRef)
            .logical_type("total_column_id", SalesField::ColumnRef)
            .display_by("name"),
        ExposedTable::shared(LINES)
            .columns(["binding_id", "link_column_id"])
            .catalog_managed()
            .alias("binding_id", "Sales workflow")
            .alias("link_column_id", "Document link")
            .link("binding_id", BINDINGS, "binding_version")
            .logical_type("link_column_id", SalesField::ColumnRef),
    ]
}

use common::field_type::PricingField;
use crate::catalog::module_tables::exposure::ExposedTable;

pub(super) const POLICIES: &str = "price_rules";
pub(super) const SOURCES: &str = "sources";
pub(super) const LISTS: &str = "price_lists";
pub(super) const BINDINGS: &str = "price_links";
pub(super) const REVISIONS: &str = "list_versions";
pub(super) const DECISIONS: &str = "price_choices";
pub(super) const EDITABLE: &[&str] = &[POLICIES, SOURCES, LISTS, BINDINGS];
pub(super) const ALL: &[&str] = &[POLICIES, SOURCES, LISTS, BINDINGS, REVISIONS, DECISIONS];

pub(super) fn declarations() -> Vec<ExposedTable> {
    let policies = ExposedTable::shared(POLICIES)
        .setup()
        .columns([
            "name",
            "selection_strategy",
            "missing_price",
            "manual_price",
            "require_manual_reason",
            "rounding",
        ])
        .catalog_managed()
        .logical_type("selection_strategy", PricingField::SelectionStrategy)
        .logical_type("missing_price", PricingField::MissingPolicy)
        .logical_type("manual_price", PricingField::ManualPolicy)
        .logical_type("rounding", PricingField::Rounding)
        .display_by("name");
    let mut sources = ExposedTable::shared(SOURCES)
        .setup()
        .columns([
            "name",
            "entry_table_id",
            "list_column_id",
            "item_column_id",
            "customer_column_id",
            "quantity_column_id",
            "price_column_id",
            "valid_from_column_id",
            "valid_until_column_id",
            "assignment_table_id",
            "assignment_customer_column_id",
            "assignment_list_column_id",
            "assignment_from_column_id",
            "assignment_until_column_id",
        ])
        .catalog_managed()
        .logical_type("entry_table_id", PricingField::TableRef)
        .logical_type("assignment_table_id", PricingField::TableRef)
        .display_by("name");
    for column in [
        "list_column_id",
        "item_column_id",
        "customer_column_id",
        "quantity_column_id",
        "price_column_id",
        "valid_from_column_id",
        "valid_until_column_id",
        "assignment_customer_column_id",
        "assignment_list_column_id",
        "assignment_from_column_id",
        "assignment_until_column_id",
    ] {
        sources = sources.logical_type(column, PricingField::ColumnRef);
    }
    let lists = ExposedTable::shared(LISTS)
        .columns([
            "name",
            "source_id",
            "publication",
            "valid_from",
            "valid_until",
        ])
        .catalog_managed()
        .logical_type("publication", PricingField::Publication)
        .link("source_id", SOURCES, "source_version")
        .display_by("name");
    let mut bindings = ExposedTable::shared(BINDINGS)
        .setup()
        .columns([
            "name",
            "source_id",
            "policy_id",
            "default_list_id",
            "sale_table_id",
            "item_column_id",
            "customer_link_column_id",
            "customer_column_id",
            "quantity_column_id",
            "date_link_column_id",
            "date_column_id",
            "price_column_id",
            "enabled",
        ])
        .catalog_managed()
        .link("source_id", SOURCES, "source_version")
        .link("policy_id", POLICIES, "policy_version")
        .link("default_list_id", LISTS, "default_list_version")
        .logical_type("sale_table_id", PricingField::TableRef)
        .display_by("name");
    for column in [
        "item_column_id",
        "customer_link_column_id",
        "customer_column_id",
        "quantity_column_id",
        "date_link_column_id",
        "date_column_id",
        "price_column_id",
    ] {
        bindings = bindings.logical_type(column, PricingField::ColumnRef);
    }
    vec![
        policies,
        sources,
        lists,
        bindings,
        ExposedTable::shared(REVISIONS)
            .columns([
                "list_id",
                "list_name",
                "revision",
                "valid_from",
                "valid_until",
                "currency",
                "snapshot",
                "published_by",
            ])
            .display_columns(["list_name", "revision"]),
        ExposedTable::shared(DECISIONS)
            .columns([
                "binding_id",
                "sale_table_id",
                "sale_row_id",
                "sale_revision",
                "list_revision_id",
                "origin",
                "suggested_amount",
                "accepted_amount",
                "currency",
                "reason",
                "evidence",
                "selected_by",
            ])
            .logical_type("origin", PricingField::Origin)
            .display_columns([
                "sale_table_id",
                "sale_row_id",
                "accepted_amount",
                "currency",
            ]),
    ]
}

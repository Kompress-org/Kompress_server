use common::field_type::PostingTemplateField;
use crate::catalog::module_tables::exposure::ExposedTable;

pub(super) const TEMPLATES: &str = "post_templates";
pub(super) const INPUTS: &str = "post_inputs";
pub(super) const LINES: &str = "post_lines";
pub(super) const VALUES: &str = "post_values";
pub(super) const APPLICATIONS: &str = "post_runs";
pub(super) const EDITABLE: &[&str] = &[TEMPLATES, INPUTS, LINES, VALUES];
pub(super) const ALL: &[&str] = &[TEMPLATES, INPUTS, LINES, VALUES, APPLICATIONS];

pub(super) fn declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::shared(TEMPLATES)
            .columns(["name", "target_table_id", "active"])
            .catalog_managed()
            .logical_type("target_table_id", PostingTemplateField::TableRef)
            .display_by("name"),
        ExposedTable::shared(INPUTS)
            .columns([
                "template_id",
                "ordinal",
                "key",
                "label",
                "kind",
                "required",
                "target_column_id",
            ])
            .catalog_managed()
            .link("template_id", TEMPLATES, "template_version")
            .logical_type("kind", PostingTemplateField::InputKind)
            .logical_type("target_column_id", PostingTemplateField::ColumnRef)
            .display_columns(["template_id", "key"]),
        ExposedTable::shared(LINES)
            .columns([
                "template_id",
                "ordinal",
                "account",
                "account_input",
                "side",
                "amount_kind",
                "amount_input",
                "amount_rate",
                "amount_script",
                "when_input",
            ])
            .catalog_managed()
            .link("template_id", TEMPLATES, "template_version")
            .logical_type("side", PostingTemplateField::Side)
            .logical_type("amount_kind", PostingTemplateField::AmountKind)
            .display_columns(["template_id", "ordinal"]),
        ExposedTable::shared(VALUES)
            .columns(["template_id", "line_id", "column_id", "value"])
            .catalog_managed()
            .link("template_id", TEMPLATES, "template_version")
            .link("line_id", LINES, "line_version")
            .logical_type("column_id", PostingTemplateField::ColumnRef)
            .display_columns(["template_id", "column_id"]),
        ExposedTable::shared(APPLICATIONS)
            .columns(["template_id", "template_version", "actor_id"])
            .display_columns(["template_id", "template_version"]),
    ]
}

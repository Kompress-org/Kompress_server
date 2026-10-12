use crate::catalog::module_tables::exposure::ExposedTable;

pub(crate) fn declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::shared("enabled_document_templates")
            .columns([
                "template_id",
                "applied_template_version_id",
                "template_name",
                "input_table_name",
                "root_table_definition_id",
            ])
            .display_by("template_name"),
        ExposedTable::shared("document_runs").columns(["created_by", "updated_at", "archive_id"]),
        ExposedTable::shared("document_snapshots").columns([
            "document_run_id",
            "template_version_id",
            "data_sha256",
            "change_kind",
            "version_number",
            "created_by",
        ]),
        ExposedTable::shared("document_template_bindings").columns([
            "template_version_id",
            "field_path",
            "ordinal",
            "table_definition_id",
            "column_definition_id",
            "source_table_definition_id",
            "source_column_definition_id",
            "module_role",
        ]),
        ExposedTable::shared("document_archive")
            .columns([
                "document_run_id",
                "snapshot_id",
                "version_number",
                "template_version_id",
                "format",
                "data_sha256",
                "change_kind",
                "snapshot_created_at",
                "template_source_sha256",
                "renderer_version",
                "output_sha256",
                "finalized_by",
                "finalized_at",
            ])
            .created_at("finalized_at"),
    ]
}

pub(crate) fn global_declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::global("document_templates")
            .columns(["template_name", "format", "input_table_name", "created_by"])
            .display_by("template_name"),
        ExposedTable::global("document_template_versions")
            .columns([
                "template_id",
                "version_number",
                "source_sha256",
                "renderer_version",
                "created_by",
            ])
            .display_columns(["template_id", "version_number"]),
    ]
}

pub(crate) async fn reindex_configuration(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile: &str,
) -> Result<(), tonic::Status> {
    for name in ["enabled_document_templates", "document_template_bindings"] {
        crate::search::enqueue_table_search_reindex(tx, profile, name)
            .await
            .map_err(crate::error::internal)?;
    }
    Ok(())
}

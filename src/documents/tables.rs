use crate::catalog::module_tables::exposure::ExposedTable;
use crate::capabilities::contracts::{SystemAccess, SystemTablePolicy, TableGroup};

/// Every document format keeps its tables in the same storage.
pub(crate) const TABLE_GROUP: TableGroup = TableGroup::new(
    "documents",
    "Documents",
    &[("sk", "Dokumenty"), ("cs", "Dokumenty"), ("hu", "Dokumentumok")],
);

pub(crate) const RUNS: &str = "doc_runs";
const SNAPSHOTS: &str = "doc_snapshots";
pub(crate) const SYSTEM_TABLES: &[SystemTablePolicy] = &[SystemTablePolicy {
    name: RUNS,
    blocks_deactivation: true,
    access: SystemAccess::Locked,
    write_error: Some("server-a5ce4b4d1bd4"),
    delete_error: Some("server-a5ce4b4d1bd4"),
}];

pub(crate) fn declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::shared("active_templates")
            .columns([
                "template_id",
                "applied_template_version_id",
                "template_name",
                "input_table_name",
                "root_table_definition_id",
            ])
            .display_by("template_name"),
        ExposedTable::shared(RUNS).versioned().columns(["created_by", "updated_at", "finalized_at"]),
        ExposedTable::shared(SNAPSHOTS).columns([
            "document_run_id",
            "template_version_id",
            "data_sha256",
            "change_kind",
            "version_number",
            "created_by",
        ]),
        ExposedTable::shared("doc_bindings").columns([
            "template_version_id",
            "field_path",
            "ordinal",
            "table_definition_id",
            "column_definition_id",
            "source_table_definition_id",
            "source_column_definition_id",
            "module_role",
        ]),
    ]
}

/// A saved link can name a document issue or its exact snapshot, never a draft.
pub(crate) async fn require_issued_link(
    connection: &mut sqlx::PgConnection,
    source: &crate::catalog::shared::table_source::TableSource,
    id: i64,
    version: i64,
) -> Result<(), tonic::Status> {
    let Some(storage) = &source.storage else { return Ok(()) };
    let issued: bool = match storage.relation.as_str() {
        RUNS => sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM doc_draft_cycles
             WHERE schema_id = $1 AND document_run_id = $2 AND document_version = $3::BIGINT
               AND finalized_at IS NOT NULL AND discarded_at IS NULL)",
        ).bind(source.schema_id).bind(id).bind(version).fetch_one(connection).await,
        SNAPSHOTS => sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM doc_snapshots snapshot
                 JOIN doc_draft_cycles cycle ON cycle.schema_id = snapshot.schema_id
                   AND cycle.document_run_id = snapshot.document_run_id AND cycle.last_revision = snapshot.version_number
                 WHERE snapshot.schema_id = $1 AND snapshot.id = $2
                   AND cycle.finalized_at IS NOT NULL AND cycle.discarded_at IS NULL
             )",
        ).bind(source.schema_id).bind(id).fetch_one(connection).await,
        _ => return Ok(()),
    }.map_err(crate::error::internal)?;
    if !issued {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-document-link-draft"));
    }
    Ok(())
}

pub(crate) fn global_declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::shared("doc_templates").in_global_scope()
            .columns(["template_name", "format", "input_table_name", "created_by"])
            .display_by("template_name"),
        ExposedTable::shared("doc_versions").in_global_scope()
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
    for name in ["active_templates", "doc_bindings"] {
        crate::search::enqueue_table_search_reindex(tx, profile, name)
            .await
            .map_err(crate::error::internal)?;
    }
    Ok(())
}

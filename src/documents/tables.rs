use crate::catalog::table_spec::{
    ColumnSpec, ColumnType, DeletionPolicy, HistoryPolicy, NavigationPolicy, RowScope, StorageSpec,
    TableSpec,
};

pub(crate) const NAMES: &[&str] = &[
    "document_runs",
    "document_snapshots",
    "document_template_bindings",
    "document_archive",
];

pub(crate) fn declarations(profile: &str, control: &str) -> Vec<TableSpec> {
    use ColumnType::*;
    let local = |name: &str, columns: &[(&str, ColumnType)]| TableSpec {
        name: name.into(),
        storage: StorageSpec {
            schema: profile.into(),
            relation: name.into(),
            columns: columns
                .iter()
                .map(|(name, kind)| ColumnSpec::new(name, *kind))
                .collect(),
            row_scope: RowScope::All,
            deletion: DeletionPolicy::None,
            history: HistoryPolicy::CurrentOnly,
            navigation: NavigationPolicy::Direct,
            created_at: Some("created_at".into()),
        },
        row_display_columns: vec!["id".into()],
    };
    let runs = local(
        "document_runs",
        &[
            ("created_by", Uuid),
            ("updated_at", Timestamp),
            ("archive_id", BigInt),
        ],
    );
    let snapshots = local(
        "document_snapshots",
        &[
            ("document_run_id", BigInt),
            ("template_version_id", BigInt),
            ("data_sha256", Text),
            ("change_kind", Text),
            ("version_number", Integer),
            ("created_by", Uuid),
        ],
    );
    let bindings = local(
        "document_template_bindings",
        &[
            ("template_version_id", BigInt),
            ("field_path", Text),
            ("ordinal", Integer),
            ("table_definition_id", BigInt),
            ("column_definition_id", BigInt),
            ("source_table_definition_id", BigInt),
            ("source_column_definition_id", BigInt),
            ("accounting_role", Text),
        ],
    );
    let mut archive = local(
        "document_archive",
        &[
            ("document_run_id", BigInt),
            ("snapshot_id", BigInt),
            ("version_number", Integer),
            ("template_version_id", BigInt),
            ("format", Text),
            ("data_sha256", Text),
            ("change_kind", Text),
            ("snapshot_created_at", Timestamp),
            ("template_source_sha256", Text),
            ("renderer_version", Text),
            ("output_sha256", Text),
            ("finalized_by", Uuid),
            ("finalized_at", Timestamp),
        ],
    );
    archive.storage.schema = control.into();
    archive.storage.row_scope = RowScope::Profile {
        column: "schema_id".into(),
    };
    archive.storage.created_at = Some("finalized_at".into());
    vec![runs, snapshots, bindings, archive]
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

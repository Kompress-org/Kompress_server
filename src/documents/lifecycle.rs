use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::DocumentFormat;
use crate::capabilities::contracts::{
    DefinitionContext, DefinitionPhase, ModuleContext, ProfileCopyContext, ProfileCopyPhase,
};

pub(crate) const PROFILE_TABLES: &[&str] = &[
    "active_templates",
    "doc_bindings",
    "doc_runs",
    "doc_snapshots",
];

pub(crate) fn validate_table_name(name: &str) -> Result<(), Status> {
    if PROFILE_TABLES.contains(&common::alias::canonical_table_name(name).as_str())
        || ["doc_templates", "doc_versions", "doc_template_heads", "doc_template_releases", "doc_draft_cycles", "doc_issue_rules"]
            .contains(&common::alias::canonical_table_name(name).as_str())
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-dcef11d4bb50",
        ));
    }
    Ok(())
}

pub(crate) async fn activate(
    tx: &mut Transaction<'_, Postgres>,
    context: ModuleContext<'_>,
    format: DocumentFormat,
) -> Result<(), Status> {
    if context.global {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6ecbe945beaf",
        ));
    }
    format.require_on(&mut **tx, context.profile_name).await?;
    Ok(())
}

// The shared document tables exist only after the module was first switched on.
async fn installed(tx: &mut Transaction<'_, Postgres>) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT to_regclass('active_templates') IS NOT NULL")
        .fetch_one(&mut **tx).await.map_err(crate::error::internal)
}

/// A column that an attached template reads stays until the template is detached.
pub(crate) async fn guard_column_removal(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    physicals: &[&str],
) -> Result<(), Status> {
    if !installed(tx).await? {
        return Ok(());
    }
    let columns = sqlx::query_as::<_, (i64, String)>(
        "SELECT id, display_name FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = ANY($2)",
    ).bind(table).bind(physicals).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    match super::repo::column_use(tx, table, &columns).await? {
        Some((profile, template, column)) => Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition, "server-document-column-in-use",
            &[("column", column), ("template", template), ("profile", profile)],
        )),
        None => Ok(()),
    }
}

/// A table that a document template is built on or reads from stays until the
/// template stops using it.
pub(crate) async fn before_table_delete(
    tx: &mut Transaction<'_, Postgres>,
    phase: DefinitionPhase,
    table: DefinitionContext<'_>,
) -> Result<(), Status> {
    let Some(table_id) = table.table_definition_id else {
        return Ok(());
    };
    if phase != DefinitionPhase::BeforeDelete || !installed(tx).await? {
        return Ok(());
    }
    let used: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM active_templates WHERE root_table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_bindings WHERE table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_bindings WHERE source_table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_bindings b JOIN table_definition_columns c
                        ON c.id = ANY(b.later_column_ids) WHERE c.table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_issue_rules r JOIN table_definition_columns c
                        ON c.id = r.posting_column_id WHERE c.table_definition_id = $1)",
    ).bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if used {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-table-deletion-document",
        ));
    }
    Ok(())
}

/// An attached template is saved with the name of its main table, so the table
/// keeps that name until the template is detached.
pub(crate) async fn before_table_rename(
    tx: &mut Transaction<'_, Postgres>,
    phase: DefinitionPhase,
    table: DefinitionContext<'_>,
) -> Result<(), Status> {
    let Some(table_id) = table.table_definition_id else {
        return Ok(());
    };
    if phase != DefinitionPhase::BeforeRename || !installed(tx).await? {
        return Ok(());
    }
    let template = sqlx::query_scalar::<_, String>(
        "SELECT template_name FROM active_templates
         WHERE root_table_definition_id = $1 AND existing_tables IS NOT NULL ORDER BY template_name LIMIT 1",
    ).bind(table_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    match template {
        Some(template) => Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition, "server-document-table-in-use",
            &[("table", table.table_name.to_owned()), ("template", template)],
        )),
        None => Ok(()),
    }
}

pub(crate) async fn validate_deactivation(
    tx: &mut Transaction<'_, Postgres>,
    context: ModuleContext<'_>,
) -> Result<(), Status> {
    for name in PROFILE_TABLES {
        let table = *name;
        let has_rows: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {table} WHERE schema_id = $1)"
        )))
        .bind(context.schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if has_rows {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-2412ee846c21",
            ));
        }
    }
    Ok(())
}

pub(crate) async fn delete_profile(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let name: String = crate::catalog::repo::profiles::name_by_id(&mut **tx, schema_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::internal)?;
    validate_deactivation(
        tx,
        ModuleContext {
            schema_id,
            profile_name: &name,
            global: false,
        },
    )
    .await
}

pub(crate) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
    format: DocumentFormat,
) -> Result<(), Status> {
    if phase == ProfileCopyPhase::ProfileCreated || phase == ProfileCopyPhase::BeforeTables {
        return activate(
            tx,
            ModuleContext {
                schema_id: context.target_schema_id,
                profile_name: context.target_profile_name,
                global: false,
            },
            format,
        )
        .await;
    }
    if phase != ProfileCopyPhase::AfterTables {
        return Ok(());
    }
    format
        .require_on(&mut **tx, context.target_profile_name)
        .await?;
    let rows = sqlx::query_as::<_, (i64, i64, String, String, i64)>(
        "SELECT a.template_id, a.applied_template_version_id, a.template_name, a.input_table_name, a.root_table_definition_id
         FROM active_templates a JOIN doc_templates t ON t.id = a.template_id
         WHERE a.schema_id = $1 AND t.schema_id = doc_library_schema_id()",
    ).bind(context.source_schema_id).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    let shared = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_definitions WHERE is_global AND NOT deleted
           AND id IN (SELECT root_table_definition_id FROM active_templates WHERE schema_id = $1)",
    ).bind(context.source_schema_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for (template, version, name, input, root) in rows {
        // The copied year goes on with the same shared table.
        let is_shared = shared.contains(&root);
        let Some(target_root) = context.table_id_map.get(&root).or_else(|| is_shared.then_some(&root)) else {
            continue;
        };
        let attachment = super::repo::attachment(tx, context.source_schema_id, version).await?;
        for list in attachment.iter().filter(|_| !is_shared).flat_map(|tables| &tables.lists) {
            let table = super::blueprint::copied_table_id(tx, context.target_schema_id, &list.table_name).await?;
            // A table the profile already had can not link to one copied just now.
            if !context.table_id_map.values().any(|copied| *copied == table) {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition, "server-document-list-link",
                    &[("list", list.collection_path.clone()), ("table", list.table_name.clone()), ("column", list.parent_link.clone())],
                ));
            }
        }
        super::repo::ensure_enabled_template(
            tx,
            context.target_schema_id,
            template,
            version,
            &name,
            &input,
            *target_root,
            attachment.as_ref(),
        )
        .await?;
        super::blueprint::copy_bindings(tx, context, version, attachment.is_some()).await?;
        let writer = sqlx::query_scalar::<_, i64>(
            "SELECT c.table_definition_id FROM active_templates a
             JOIN doc_issue_rules r ON r.enabled_id = a.id
             JOIN table_definition_columns c ON c.id = r.posting_column_id
             WHERE a.schema_id = $1 AND a.template_id = $2",
        ).bind(context.source_schema_id).bind(template)
            .fetch_optional(&mut **tx).await.map_err(crate::error::database)?;
        if writer.is_some_and(|id| context.table_id_map.contains_key(&id))
            && let Some(rule) = super::issue::read(tx, context.source_schema_id, template).await?
        {
            super::issue::set(tx, context.target_schema_id, template, Some(&rule)).await?;
        }
    }
    super::tables::reindex_configuration(tx, context.target_profile_name).await?;
    Ok(())
}

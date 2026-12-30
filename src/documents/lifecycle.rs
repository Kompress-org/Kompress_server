use common::proto::kompress::document_data::{
    DocumentTemplateDeletionTable as DeletionTable, DocumentTemplateRetainedTable as RetainedTable,
};
use sqlx::{Postgres, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

use super::DocumentFormat;
use crate::catalog::shared::schema_qualifier::qualified_table_name;
use crate::catalog::shared::table_resolution::ResolvedTable;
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
        || ["doc_templates", "doc_versions", "doc_template_heads", "doc_template_releases", "doc_draft_cycles", "doc_issue_rules", "doc_table_use"]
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
        "SELECT EXISTS (SELECT 1 FROM active_templates WHERE root_table_definition_id = $1 AND template_id IS DISTINCT FROM $2)
             OR EXISTS (
                 SELECT 1 FROM doc_bindings b JOIN doc_versions v ON v.id = b.template_version_id
                 WHERE v.template_id IS DISTINCT FROM $2 AND (
                     b.table_definition_id = $1 OR b.source_table_definition_id = $1
                     OR EXISTS (SELECT 1 FROM table_definition_columns c WHERE c.id = ANY(b.later_column_ids) AND c.table_definition_id = $1)
                 )
             )
             OR EXISTS (SELECT 1 FROM doc_issue_rules r JOIN table_definition_columns c
                        ON c.id IN (r.posting_column_id, r.state_column_id, r.link_column_id)
                        WHERE c.table_definition_id = $1)",
    ).bind(table_id).bind(table.preview_template_removal)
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
    let rows = sqlx::query!("SELECT template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id FROM active_templates WHERE schema_id = $1", context.source_schema_id)
        .fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let shared = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_definitions WHERE is_global AND NOT deleted
           AND id IN (SELECT root_table_definition_id FROM active_templates WHERE schema_id = $1)",
    ).bind(context.source_schema_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for row in rows {
        let root: i64 = row.root_table_definition_id;
        // The copied year goes on with the same shared table.
        let is_shared = shared.contains(&root);
        let Some(target_root) = context.table_id_map.get(&root).or_else(|| is_shared.then_some(&root)) else {
            continue;
        };
        let version: i64 = row.applied_template_version_id;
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
        let owned = sqlx::query_scalar::<_, Vec<i64>>(
            "SELECT generated_table_ids FROM active_templates WHERE schema_id = $1 AND template_id = $2",
        ).bind(context.source_schema_id).bind(row.template_id)
            .fetch_one(&mut **tx).await.map_err(crate::error::database)?;
        let created = owned.iter().filter_map(|id| context.table_id_map.get(id).copied()).collect::<Vec<_>>();
        super::repo::ensure_enabled_template(
            tx,
            context.target_schema_id,
            row.template_id,
            version,
            &row.template_name,
            &row.input_table_name,
            *target_root,
            attachment.as_ref(),
            &created,
        )
        .await?;
        super::blueprint::copy_bindings(tx, context, version, attachment.is_some()).await?;
        let writer = sqlx::query_scalar::<_, i64>(
            "SELECT c.table_definition_id FROM active_templates a
             JOIN doc_issue_rules r ON r.enabled_id = a.id
             JOIN table_definition_columns c ON c.id = r.posting_column_id
             WHERE a.schema_id = $1 AND a.template_id = $2",
        ).bind(context.source_schema_id).bind(row.template_id)
            .fetch_optional(&mut **tx).await.map_err(crate::error::database)?;
        if writer.is_some_and(|id| context.table_id_map.contains_key(&id))
            && let Some(rule) = super::issue::read(tx, context.source_schema_id, row.template_id).await?
        {
            super::issue::set(tx, context.target_schema_id, row.template_id, Some(&rule)).await?;
        }
    }
    super::tables::reindex_configuration(tx, context.target_profile_name).await?;
    Ok(())
}

fn resolved(table: &DeletionTable) -> ResolvedTable {
    ResolvedTable {
        schema_id: table.schema_id,
        schema_name: table.profile_name.clone(),
        table_definition_id: table.table_definition_id,
        table_name: table.table_name.clone(),
        is_global: false,
    }
}

/// Candidates have already passed the whole-template ownership and history checks.
/// A missing key is ineligible. An empty scope is an uninstalled library entry.
pub(super) async fn deletion_scopes(
    tx: &mut Transaction<'_, Postgres>,
    candidates: HashSet<i64>,
) -> Result<HashMap<i64, Vec<DeletionTable>>, Status> {
    use common::proto::kompress::table_definition::TableDeletionBlockerKind as Blocker;
    use crate::table_definition::operations::table_deletion_plan;

    let mut scopes = candidates.into_iter().map(|id| (id, Vec::new())).collect::<HashMap<_, _>>();
    if scopes.is_empty() {
        return Ok(scopes);
    }
    let rows = sqlx::query_as::<_, (i64, i64, i64, String, String, i64, i64, bool)>(
        "SELECT a.template_id, d.id, s.id, s.name, d.table_name, d.row_revision, a.applied_template_version_id,
                physical.relkind IS DISTINCT FROM 'r' OR physical.relispartition
                OR NOT EXISTS (
                    SELECT 1 FROM pg_trigger tr WHERE tr.tgrelid = physical.oid
                      AND tr.tgfoid = 'record_document_table_use()'::regprocedure AND tr.tgenabled IN ('O', 'A')
                      AND tr.tgargs = convert_to(d.id::text, 'UTF8') || decode('00', 'hex')
                )
                OR EXISTS (SELECT 1 FROM pg_inherits WHERE inhparent = physical.oid OR inhrelid = physical.oid)
                OR EXISTS (
                    SELECT 1 FROM pg_depend dep WHERE dep.refclassid = 'pg_class'::regclass
                      AND dep.refobjid = physical.oid AND dep.classid = 'pg_rewrite'::regclass
                )
                OR EXISTS (
                    SELECT 1 FROM pg_constraint fk WHERE fk.contype = 'f' AND fk.confrelid = physical.oid
                      AND NOT EXISTS (
                          SELECT 1 FROM table_definitions owner
                          WHERE owner.id = ANY(a.generated_table_ids)
                            AND to_regclass(format('%I.%I', s.name, owner.table_name)) = fk.conrelid
                      )
                )
                OR EXISTS (SELECT 1 FROM table_row_data_changes WHERE table_definition_id = d.id)
                OR EXISTS (SELECT 1 FROM table_temporal_raw_values WHERE table_definition_id = d.id)
                OR EXISTS (SELECT 1 FROM table_data_post_idempotency WHERE profile_name = s.name AND table_name = d.table_name AND inserted_id IS NOT NULL)
                OR EXISTS (
                    SELECT 1 FROM table_data_import_staged_rows r JOIN table_data_imports i ON i.id = r.import_id
                    WHERE i.profile_name = s.name AND r.table_name = d.table_name
                )
                OR EXISTS (SELECT 1 FROM role_permissions WHERE object = 'data:' || s.name || '/' || d.table_name)
         FROM active_templates a
         JOIN table_definitions d ON d.id = ANY(a.generated_table_ids)
         JOIN schemas s ON s.id = d.schema_id
         LEFT JOIN pg_class physical ON physical.oid = to_regclass(format('%I.%I', s.name, d.table_name))
         WHERE a.template_id = ANY($1) ORDER BY d.id",
    ).bind(scopes.keys().copied().collect::<Vec<_>>())
        .fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    for (template, table_definition_id, schema_id, profile_name, table_name, table_revision, applied_template_version_id, blocked) in rows {
        if blocked {
            scopes.remove(&template);
        } else if let Some(tables) = scopes.get_mut(&template) {
            tables.push(DeletionTable {
                table_definition_id, schema_id, profile_name, table_name, table_revision, applied_template_version_id,
            });
        }
    }
    let mut blocked = Vec::new();
    for (&template, tables) in &scopes {
        for table in tables {
            let relation = qualified_table_name(&table.profile_name, &table.table_name);
            // Do not filter retired or restorable rows through a presentation source.
            let occupied = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                "SELECT EXISTS (SELECT 1 FROM {relation})"
            ))).fetch_one(&mut **tx).await.map_err(crate::error::database)?;
            if occupied {
                blocked.push(template);
                break;
            }
            if let Err(error) = crate::column_types::row_currency::guard_table_removal(
                tx, table.table_definition_id, &table.table_name,
            ).await {
                if error.code() != tonic::Code::FailedPrecondition {
                    return Err(error);
                }
                blocked.push(template);
                break;
            }
            let plan = table_deletion_plan::plan_removal(tx, &resolved(table), Some(template)).await?;
            // Only the links between members of this exact family are internal.
            if plan.table_revision != table.table_revision || plan.blockers.iter().any(|blocker| {
                !matches!(blocker.kind(), Blocker::IncomingLink | Blocker::CarriedTable)
                    || !tables.iter().any(|member| member.schema_id == table.schema_id
                        && member.profile_name == blocker.profile_name && member.table_name == blocker.table)
            }) {
                blocked.push(template);
                break;
            }
        }
    }
    for id in blocked {
        scopes.remove(&id);
    }
    Ok(scopes)
}

/// Lock only identities supplied by a verified installation, never request names.
/// Re-read the complete plan on a fresh snapshot after these locks are held.
pub(super) async fn lock_generated_tables(
    tx: &mut Transaction<'_, Postgres>,
    template: i64,
    reviewed: &[DeletionTable],
) -> Result<(), Status> {
    sqlx::query("SELECT id FROM doc_versions WHERE template_id = $1 ORDER BY id FOR UPDATE")
        .bind(template).execute(&mut **tx).await.map_err(crate::error::database)?;
    sqlx::query("SELECT id FROM active_templates WHERE template_id = $1 ORDER BY id FOR UPDATE")
        .bind(template).execute(&mut **tx).await.map_err(crate::error::database)?;
    sqlx::query(
        "SELECT b.id FROM doc_bindings b JOIN doc_versions v ON v.id = b.template_version_id
         WHERE v.template_id = $1 ORDER BY b.id FOR UPDATE OF b",
    ).bind(template).execute(&mut **tx).await.map_err(crate::error::database)?;
    if reviewed.is_empty() {
        return Ok(());
    }
    let ids = reviewed.iter().map(|t| t.table_definition_id).collect::<Vec<_>>();
    sqlx::query(
        "SELECT d.id FROM table_definitions d JOIN schemas s ON d.schema_id = s.id
         WHERE d.id = ANY($1) ORDER BY d.id FOR UPDATE OF d, s",
    ).bind(&ids).execute(&mut **tx).await.map_err(crate::error::database)?;
    sqlx::query("SELECT id FROM table_definition_columns WHERE table_definition_id = ANY($1) ORDER BY id FOR UPDATE")
        .bind(&ids).execute(&mut **tx).await.map_err(crate::error::database)?;
    // These references can be saved by name or as an array, without an FK.
    sqlx::query(
        "LOCK TABLE role_permissions, table_data_import_staged_rows, table_scripts, doc_bindings
         IN SHARE ROW EXCLUSIVE MODE",
    ).execute(&mut **tx).await.map_err(crate::error::database)?;
    for table in reviewed {
        let relation = qualified_table_name(&table.profile_name, &table.table_name);
        let lock = format!("LOCK TABLE ONLY {relation} IN ACCESS EXCLUSIVE MODE");
        sqlx::query(sqlx::AssertSqlSafe(lock)).execute(&mut **tx).await.map_err(crate::error::database)?;
    }
    Ok(())
}

pub(super) async fn remove_generated_tables(
    tx: &mut Transaction<'_, Postgres>,
    template: i64,
    tables: &[DeletionTable],
) -> Result<(), Status> {
    if tables.is_empty() {
        return Ok(());
    }
    sqlx::query("DELETE FROM doc_bindings b USING doc_versions v WHERE b.template_version_id = v.id AND v.template_id = $1")
        .bind(template).execute(&mut **tx).await.map_err(super::templates::deletion_error)?;
    sqlx::query("SELECT set_config('kompress.removing_template', $1, true)")
        .bind(template.to_string()).execute(&mut **tx).await.map_err(crate::error::database)?;
    sqlx::query("DELETE FROM active_templates WHERE template_id = $1 AND existing_tables IS NULL")
        .bind(template).execute(&mut **tx).await.map_err(super::templates::deletion_error)?;
    for table in tables {
        crate::table_definition::operations::delete_table::prepare_removal(tx, &resolved(table)).await?;
    }
    let physical = tables.iter().map(|t| qualified_table_name(&t.profile_name, &t.table_name))
        .collect::<Vec<_>>().join(", ");
    // One restricted drop allows internal collection links and nothing else.
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {physical} RESTRICT")))
        .execute(&mut **tx).await.map_err(super::templates::deletion_error)?;
    let ids = tables.iter().map(|t| t.table_definition_id).collect::<Vec<_>>();
    sqlx::query("DELETE FROM table_definition_links WHERE source_table_id = ANY($1)")
        .bind(&ids).execute(&mut **tx).await.map_err(super::templates::deletion_error)?;
    sqlx::query(
        "DELETE FROM search_index_outbox q USING table_definitions d, schemas s
         WHERE d.id = ANY($1) AND s.id = d.schema_id AND q.profile_name = s.name AND q.table_name = d.table_name",
    ).bind(&ids).execute(&mut **tx).await.map_err(crate::error::database)?;
    // Disarm the family cascade so the affected rows are precisely countable.
    sqlx::query("UPDATE table_definitions SET root_table_definition_id = NULL WHERE id = ANY($1) AND root_table_definition_id IS NOT NULL")
        .bind(&ids).execute(&mut **tx).await.map_err(crate::error::database)?;
    let removed = sqlx::query("DELETE FROM table_definitions WHERE id = ANY($1)")
        .bind(&ids).execute(&mut **tx).await.map_err(super::templates::deletion_error)?;
    if removed.rows_affected() != ids.len() as u64 {
        return Err(super::templates::in_use());
    }
    for profile in tables.iter().map(|t| &t.profile_name).collect::<HashSet<_>>() {
        super::tables::reindex_configuration(tx, profile).await?;
    }
    Ok(())
}

/// Attachments never supply deletion targets. Resolve each saved list by its
/// link identity, including choices retained for earlier layouts. A shared
/// source has its own schema as well as the profile using the attachment.
pub(super) async fn retained_tables(
    tx: &mut Transaction<'_, Postgres>,
    template: i64,
    role: &str,
) -> Result<Vec<RetainedTable>, Status> {
    let attachments = sqlx::query_as::<_, (i64, i64, String, i64, i64, sqlx::types::Json<Vec<super::repo::StoredList>>)>(
        "SELECT a.id, a.schema_id, profile.name, a.applied_template_version_id, a.root_table_definition_id, a.existing_tables
         FROM active_templates a JOIN schemas profile ON profile.id = a.schema_id
         WHERE a.template_id = $1 AND a.existing_tables IS NOT NULL ORDER BY a.id",
    ).bind(template).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    let mut result = Vec::new();
    let mut presence = HashMap::new();
    for (attachment_id, attachment_schema_id, profile, version, root, sqlx::types::Json(lists)) in attachments {
        super::autogenerate::authorize_attachment(tx, role, attachment_schema_id, version, root)
            .await.map_err(super::repo::status)?;
        let mut paths = HashSet::new();
        let scopes = std::iter::once((String::new(), None)).chain(
            lists.into_iter().map(|list| (list.collection_path, Some(list.link_column_id))),
        );
        for (collection_path, parent_link_column_id) in scopes {
            if !paths.insert(collection_path.clone()) {
                return Err(super::templates::in_use());
            }
            let (id, schema_id, profile_name, table_name, table_revision) =
                sqlx::query_as::<_, (i64, i64, String, String, i64)>(
                    "SELECT d.id, d.schema_id, s.name, d.table_name, d.row_revision
                     FROM table_definitions d JOIN schemas s ON s.id = d.schema_id
                     WHERE d.id = CASE WHEN $1::bigint IS NULL THEN $2
                                        ELSE (SELECT source_table_id FROM table_definition_links WHERE column_id = $1) END
                       AND (d.schema_id = $3 OR d.is_global) AND NOT d.deleted AND d.table_kind = 'dynamic'
                       AND NOT EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = d.id)",
                ).bind(parent_link_column_id).bind(root).bind(attachment_schema_id)
                    .fetch_optional(&mut **tx).await.map_err(crate::error::database)?
                    .ok_or_else(super::templates::in_use)?;
            crate::auth::rbac::authorize_catalogue_read_on(tx, role, id).await?;
            let has_rows = match presence.get(&id) {
                Some(&found) => found,
                None => {
                    let relation = qualified_table_name(&profile_name, &table_name);
                    let found = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                        "SELECT EXISTS (SELECT 1 FROM {relation})"
                    ))).fetch_one(&mut **tx).await.map_err(crate::error::database)?;
                    presence.insert(id, found);
                    found
                }
            };
            result.push(RetainedTable {
                attachment_id, attachment_schema_id, attachment_profile_name: profile.clone(),
                applied_template_version_id: version, collection_path, parent_link_column_id,
                table_definition_id: id, schema_id, profile_name, table_name, table_revision, has_rows,
            });
        }
    }
    sort_retained(&mut result);
    Ok(result)
}

pub(super) fn sort_retained(tables: &mut [RetainedTable]) {
    tables.sort_by(|a, b| (a.attachment_id, &a.collection_path).cmp(&(b.attachment_id, &b.collection_path)));
}

/// SHARE permits other readers but waits for an insert, update or deletion.
/// With READ COMMITTED, a second read then sees the writer's committed state.
pub(super) async fn check_retained(
    tx: &mut Transaction<'_, Postgres>,
    template: i64,
    role: &str,
    reviewed: &[RetainedTable],
) -> Result<(), Status> {
    let stale = || crate::modules::stale_change(crate::i18n::status(
        tonic::Code::Aborted, "server-document-retained-changed",
    ));
    let mut actual = retained_tables(tx, template, role).await?;
    if actual != reviewed {
        return Err(stale());
    }
    if actual.is_empty() {
        return Ok(());
    }
    let links = actual.iter().filter_map(|t| t.parent_link_column_id).collect::<Vec<_>>();
    sqlx::query(
        "SELECT l.column_id FROM table_definition_links l JOIN table_definition_columns c ON c.id = l.column_id
         WHERE l.column_id = ANY($1) ORDER BY l.column_id FOR SHARE OF l, c",
    ).bind(links).execute(&mut **tx).await.map_err(crate::error::database)?;
    let schemas = actual.iter().flat_map(|t| [t.attachment_schema_id, t.schema_id]).collect::<Vec<_>>();
    sqlx::query("SELECT id FROM schemas WHERE id = ANY($1) ORDER BY id FOR SHARE")
        .bind(schemas).execute(&mut **tx).await.map_err(crate::error::database)?;
    actual.sort_by_key(|t| t.table_definition_id);
    actual.dedup_by_key(|t| t.table_definition_id);
    let ids = actual.iter().map(|t| t.table_definition_id).collect::<Vec<_>>();
    sqlx::query("SELECT id FROM table_definitions WHERE id = ANY($1) ORDER BY id FOR SHARE")
        .bind(ids).execute(&mut **tx).await.map_err(crate::error::database)?;
    for table in &actual {
        let relation = qualified_table_name(&table.profile_name, &table.table_name);
        let lock = format!("LOCK TABLE {relation} IN SHARE MODE");
        sqlx::query(sqlx::AssertSqlSafe(lock)).execute(&mut **tx).await.map_err(crate::error::database)?;
    }
    if retained_tables(tx, template, role).await? != reviewed {
        return Err(stale());
    }
    Ok(())
}

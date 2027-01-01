use common::proto::kompress::document_data::{
    DocumentTemplateDeletionTable as DeletionTable, DocumentTemplateRetainedTable as RetainedTable,
    ReviewDocumentTemplateDeletionResponse as Review,
};
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};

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
) -> Result<(), Status> {
    if context.global {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6ecbe945beaf",
        ));
    }
    super::format::require_on(&mut **tx, context.profile_name).await?;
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
        "SELECT EXISTS (SELECT 1 FROM active_templates WHERE root_table_definition_id = $1 OR $1 = ANY(generated_table_ids))
             OR EXISTS (SELECT 1 FROM active_templates a
                        CROSS JOIN LATERAL jsonb_to_recordset(a.existing_tables) l(link_column_id BIGINT)
                        JOIN table_definition_columns c ON c.id = l.link_column_id WHERE c.table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_bindings WHERE table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_bindings WHERE source_table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_bindings b JOIN table_definition_columns c
                        ON c.id = ANY(b.later_column_ids) WHERE c.table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_issue_rules r JOIN table_definition_columns c
                        ON c.id IN (r.posting_column_id, r.state_column_id, r.link_column_id) WHERE c.table_definition_id = $1)",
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
         WHERE root_table_definition_id = $1 ORDER BY template_name LIMIT 1",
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
) -> Result<(), Status> {
    if phase == ProfileCopyPhase::ProfileCreated || phase == ProfileCopyPhase::BeforeTables {
        return activate(
            tx,
            ModuleContext {
                schema_id: context.target_schema_id,
                profile_name: context.target_profile_name,
                global: false,
            },
        )
        .await;
    }
    if phase != ProfileCopyPhase::AfterTables {
        return Ok(());
    }
    super::format::require_on(&mut **tx, context.target_profile_name)
        .await?;
    let rows = sqlx::query_as::<_, (i64, i64, String, String, i64, Vec<i64>)>(
        "SELECT a.template_id, a.applied_template_version_id, a.template_name, a.input_table_name,
                a.root_table_definition_id, a.generated_table_ids
         FROM active_templates a JOIN doc_templates t ON t.id = a.template_id
         WHERE a.schema_id = $1 AND t.schema_id = doc_library_schema_id()",
    ).bind(context.source_schema_id).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    let shared = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_definitions WHERE is_global AND NOT deleted
           AND id IN (SELECT root_table_definition_id FROM active_templates WHERE schema_id = $1)",
    ).bind(context.source_schema_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for (template, revision, name, input, root, owned) in rows {
        // The copied year goes on with the same shared table.
        let is_shared = shared.contains(&root);
        let Some(target_root) = context.table_id_map.get(&root).or_else(|| is_shared.then_some(&root)) else {
            continue;
        };
        let attachment = super::repo::attachment(tx, context.source_schema_id, revision).await?;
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
        let created = owned.iter().filter_map(|id| context.table_id_map.get(id).copied()).collect::<Vec<_>>();
        super::repo::ensure_enabled_template(
            tx,
            context.target_schema_id,
            template,
            revision,
            &name,
            &input,
            *target_root,
            attachment.as_ref(),
            &created,
        )
        .await?;
        super::blueprint::copy_bindings(tx, context, revision, attachment.is_some()).await?;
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

fn resolved(table: &DeletionTable) -> ResolvedTable {
    ResolvedTable {
        schema_id: table.schema_id,
        schema_name: table.profile_name.clone(),
        table_definition_id: table.table_definition_id,
        table_name: table.table_name.clone(),
        is_global: false,
    }
}

/// Remove this template's mappings before invoking ordinary table deletion
/// guards. Other templates and readers remain visible to those guards.
pub(super) async fn remove(
    tx: &mut Transaction<'_, Postgres>,
    template: i64,
    role: &str,
    profile_local: bool,
) -> Result<Review, Status> {
    use super::templates::deletion_error;
    sqlx::query("SELECT id FROM doc_versions WHERE template_id = $1 ORDER BY id FOR UPDATE")
        .bind(template).execute(&mut **tx).await.map_err(crate::error::database)?;
    sqlx::query("SELECT id FROM active_templates WHERE template_id = $1 ORDER BY id FOR UPDATE")
        .bind(template).execute(&mut **tx).await.map_err(crate::error::database)?;
    // The local template row is already locked against first issue and its
    // revisions against new snapshots. Only generated previews can leave.
    if let Some((profile, document)) = sqlx::query_as::<_, (String, i64)>(
        "SELECT s.name, d.document_run_id FROM doc_snapshots d
         JOIN schemas s ON s.id = d.schema_id JOIN doc_versions v ON v.id = d.template_version_id
         WHERE v.template_id = $1 AND (
             NOT $2 OR d.schema_id <> v.schema_id OR d.change_kind <> $3
             OR EXISTS (SELECT 1 FROM doc_runs WHERE id = d.document_run_id AND finalized_at IS NOT NULL)
             OR EXISTS (SELECT 1 FROM doc_draft_cycles WHERE schema_id = d.schema_id AND document_run_id = d.document_run_id AND finalized_at IS NOT NULL)
             OR EXISTS (
                 SELECT 1 FROM doc_snapshots other JOIN doc_versions ov ON ov.id = other.template_version_id
                 WHERE other.schema_id = d.schema_id AND other.document_run_id = d.document_run_id AND ov.template_id <> $1
             )
         ) LIMIT 1",
    ).bind(template).bind(profile_local).bind(super::DocumentDataChangeKind::Generated)
        .fetch_optional(&mut **tx).await.map_err(crate::error::database)? {
        return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-document-delete-history",
            &[("profile", profile), ("document", document.to_string())]));
    }
    if let Some(version) = sqlx::query_scalar::<_, i32>(
        "SELECT version_number FROM doc_template_releases WHERE template_id = $1 LIMIT 1",
    ).bind(template).fetch_optional(&mut **tx).await.map_err(crate::error::database)? {
        return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-document-delete-release",
            &[("version", version.to_string())]));
    }
    let installs = sqlx::query_as::<_, (i64, i64, String, i64, String, i64, Vec<i64>, Option<sqlx::types::Json<Vec<super::repo::StoredList>>>, bool)>(
        "SELECT a.id, s.id, s.name, a.applied_template_version_id, a.input_table_name, a.root_table_definition_id,
                a.generated_table_ids, a.existing_tables, EXISTS (SELECT 1 FROM doc_issue_rules WHERE enabled_id = a.id)
         FROM active_templates a JOIN schemas s ON s.id = a.schema_id
         WHERE a.template_id = $1 ORDER BY a.id FOR SHARE OF s",
    ).bind(template).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    let mut review = Review::default();
    for (attachment_id, schema, profile, revision, name, root, owned, existing, closing) in installs {
        let target = format!("{profile}.{name}");
        if closing {
            return Err(blocked("server-document-delete-closure", target));
        }
        let lists = if let Some(sqlx::types::Json(lists)) = existing {
            if !owned.is_empty() {
                return Err(blocked("server-document-delete-ownership", target));
            }
            Some(lists)
        } else if !owned.is_empty() && family_used(tx, Some(template), &owned).await? {
            // Keep the entire family if any member is still being read.
            Some(super::autogenerate::generated_lists(tx, schema, revision, root).await.map_err(super::repo::status)?)
        } else {
            None
        };
        if let Some(lists) = lists {
            super::autogenerate::authorize_attachment(tx, role, schema, revision, root).await.map_err(super::repo::status)?;
            let sources = std::iter::once((String::new(), None)).chain(
                lists.into_iter().map(|list| (list.collection_path, Some(list.link_column_id))),
            );
            for (collection_path, parent_link_column_id) in sources {
                let (id, schema_id, profile_name, table_name, table_revision) =
                    sqlx::query_as::<_, (i64, i64, String, String, i64)>(
                        "SELECT d.id, s.id, s.name, d.table_name, d.row_revision
                         FROM table_definitions d JOIN schemas s ON s.id = d.schema_id
                         WHERE d.id = CASE WHEN $1::bigint IS NULL THEN $2
                             ELSE (SELECT source_table_id FROM table_definition_links WHERE column_id = $1 FOR SHARE) END
                           AND (d.schema_id = $3 OR d.is_global) AND NOT d.deleted AND d.table_kind = 'dynamic'
                           AND NOT EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = d.id)
                         FOR SHARE OF d, s",
                    ).bind(parent_link_column_id).bind(root).bind(schema)
                        .fetch_optional(&mut **tx).await.map_err(crate::error::database)?
                        .ok_or_else(|| blocked("server-document-delete-source", target.clone()))?;
                crate::auth::rbac::authorize_catalogue_read_on(tx, role, id).await?;
                review.retained_tables.push(RetainedTable {
                    attachment_id, attachment_schema_id: schema, attachment_profile_name: profile.clone(),
                    applied_template_revision_id: revision, collection_path, parent_link_column_id,
                    table_definition_id: id, schema_id, profile_name, table_name, table_revision, has_rows: false,
                });
            }
        } else {
            // Compare creation provenance with the complete current family. A
            // reused blueprint table or an extra child cannot join this drop.
            let rows = sqlx::query_as::<_, (i64, String, i64, bool)>(
                "SELECT d.id, d.table_name, d.row_revision,
                        d.schema_id = $1 AND NOT d.deleted AND NOT d.is_global AND d.table_kind = 'dynamic'
                        AND (d.id <> $2 OR (d.root_table_definition_id IS NULL AND d.table_name = $3))
                        AND NOT EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = d.id)
                        AND physical.relkind = 'r' AND NOT physical.relispartition
                 FROM table_definitions d
                 JOIN pg_class physical ON physical.oid = to_regclass(format('%I.%I', $4::text, d.table_name))
                 WHERE d.id = $2 OR d.root_table_definition_id = $2 ORDER BY d.id FOR UPDATE OF d",
            ).bind(schema).bind(root).bind(&name).bind(&profile).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
            if !owned.contains(&root) || !rows.iter().map(|r| r.0).eq(owned) || rows.iter().any(|r| !r.3) {
                return Err(blocked("server-document-delete-ownership", target));
            }
            for (table_definition_id, table_name, table_revision, _) in rows {
                review.deletion_tables.push(DeletionTable {
                    table_definition_id, schema_id: schema, profile_name: profile.clone(), table_name, table_revision,
                    applied_template_revision_id: revision, review_token: String::new(),
                });
            }
        }
    }

    // Lock in catalog order. A fresh statement after SHARE sees any insert
    // that committed while acquiring the lock, including soft-deleted rows.
    review.retained_tables.sort_by_key(|t| t.table_definition_id);
    for table in &mut review.retained_tables {
        let relation = qualified_table_name(&table.profile_name, &table.table_name);
        sqlx::query(sqlx::AssertSqlSafe(format!("LOCK TABLE {relation} IN SHARE MODE")))
            .execute(&mut **tx).await.map_err(crate::error::database)?;
        table.has_rows = occupied(tx, &relation).await?;
    }
    review.retained_tables.sort_by(|a, b| (a.attachment_id, &a.collection_path).cmp(&(b.attachment_id, &b.collection_path)));
    review.deletion_tables.sort_by_key(|t| t.table_definition_id);
    if !review.deletion_tables.is_empty() {
        lock_generated(tx, &mut review.deletion_tables).await?;
    }
    release_columns(tx, template, None).await?;
    sqlx::query(
        "DELETE FROM doc_bindings b USING doc_versions v, active_templates a
         WHERE b.template_version_id = v.id AND v.template_id = $1 AND a.template_id = $1 AND b.schema_id = a.schema_id
           AND (a.existing_tables IS NOT NULL OR b.table_definition_id = ANY(a.generated_table_ids))",
    ).bind(template).execute(&mut **tx).await.map_err(deletion_error)?;
    sqlx::query("SELECT set_config('kompress.removing_template', $1, true)")
        .bind(template.to_string()).execute(&mut **tx).await.map_err(crate::error::database)?;
    if profile_local {
        review.preview_snapshot_ids = remove_previews(tx, template).await?;
    }
    sqlx::query("DELETE FROM active_templates WHERE template_id = $1")
        .bind(template).execute(&mut **tx).await.map_err(deletion_error)?;
    sqlx::query("DELETE FROM doc_templates WHERE id = $1")
        .bind(template).execute(&mut **tx).await.map_err(deletion_error)?;
    if !review.deletion_tables.is_empty() {
        remove_generated(tx, &review.deletion_tables).await?;
    }
    Ok(review)
}

// A refreshed preview appends a snapshot. Returning the latest immutable ID
// per document makes a refresh invalidate confirmation even at the same count.
async fn remove_previews(tx: &mut Transaction<'_, Postgres>, template: i64) -> Result<Vec<i64>, Status> {
    use super::templates::deletion_error;
    let rows = sqlx::query_as::<_, (i64, i64)>(
        "WITH removed AS (
             DELETE FROM doc_snapshots d USING doc_versions v
             WHERE d.template_version_id = v.id AND d.schema_id = v.schema_id AND v.template_id = $1
             RETURNING d.document_run_id, d.id, d.version_number
         )
         SELECT DISTINCT ON (document_run_id) document_run_id, id
         FROM removed ORDER BY document_run_id, version_number DESC",
    ).bind(template).fetch_all(&mut **tx).await.map_err(deletion_error)?;
    let (runs, mut snapshots): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    if !runs.is_empty() {
        sqlx::query("DELETE FROM doc_draft_cycles WHERE document_run_id = ANY($1) AND finalized_at IS NULL")
            .bind(&runs).execute(&mut **tx).await.map_err(deletion_error)?;
        sqlx::query("DELETE FROM doc_runs WHERE id = ANY($1) AND finalized_at IS NULL")
            .bind(&runs).execute(&mut **tx).await.map_err(deletion_error)?;
    }
    snapshots.sort_unstable();
    Ok(snapshots)
}

pub(super) async fn release_columns(
    tx: &mut Transaction<'_, Postgres>,
    template: i64,
    schema: Option<i64>,
) -> Result<(), Status> {
    sqlx::query(
        "UPDATE table_definition_columns c SET invoice_template_managed = FALSE
         WHERE c.invoice_template_managed AND c.id IN (
             SELECT b.column_definition_id FROM doc_bindings b
             JOIN doc_versions v ON v.id = b.template_version_id
             JOIN active_templates a ON a.template_id = v.template_id AND a.schema_id = b.schema_id
             WHERE a.template_id = $1 AND a.existing_tables IS NULL AND ($2::bigint IS NULL OR a.schema_id = $2)
         ) AND NOT EXISTS (
             SELECT 1 FROM doc_bindings b JOIN doc_versions v ON v.id = b.template_version_id
             JOIN active_templates a ON a.template_id = v.template_id AND a.schema_id = b.schema_id
             WHERE b.column_definition_id = c.id AND a.template_id <> $1 AND a.existing_tables IS NULL
         )",
    ).bind(template).bind(schema).execute(&mut **tx).await.map_err(crate::error::database)?;
    Ok(())
}

// Keep the catalog family for permissions. Its lifecycle owner is editable
// under ordinary table rules once the last document dependency is gone.
pub(crate) async fn protects_owner(
    tx: &mut Transaction<'_, Postgres>,
    root: i64,
) -> Result<bool, Status> {
    if !installed(tx).await? {
        return Ok(false);
    }
    let family = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE id = $1 OR root_table_definition_id = $1",
    ).bind(root).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    family_used(tx, None, &family).await
}

async fn family_used(
    tx: &mut Transaction<'_, Postgres>,
    except: Option<i64>,
    tables: &[i64],
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM active_templates WHERE template_id IS DISTINCT FROM $1 AND root_table_definition_id = ANY($2))
             OR EXISTS (SELECT 1 FROM doc_bindings b JOIN doc_versions v ON v.id = b.template_version_id
                        WHERE v.template_id IS DISTINCT FROM $1 AND (b.table_definition_id = ANY($2) OR b.source_table_definition_id = ANY($2)
                          OR EXISTS (SELECT 1 FROM table_definition_columns c WHERE c.id = ANY(b.later_column_ids) AND c.table_definition_id = ANY($2))))
             OR EXISTS (SELECT 1 FROM active_templates a
                        CROSS JOIN LATERAL jsonb_to_recordset(a.existing_tables) l(link_column_id BIGINT)
                        JOIN table_definition_columns c ON c.id = l.link_column_id
                        WHERE a.template_id IS DISTINCT FROM $1 AND c.table_definition_id = ANY($2))
             OR EXISTS (SELECT 1 FROM doc_issue_rules r JOIN table_definition_columns c
                        ON c.id IN (r.posting_column_id, r.state_column_id, r.link_column_id)
                        WHERE c.table_definition_id = ANY($2))",
    ).bind(except).bind(tables).fetch_one(&mut **tx).await.map_err(crate::error::database)
}

fn blocked(key: &'static str, table: String) -> Status {
    crate::i18n::status_args(Code::FailedPrecondition, key, &[("table", table)])
}

async fn occupied(tx: &mut Transaction<'_, Postgres>, relation: &str) -> Result<bool, Status> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT EXISTS (SELECT 1 FROM {relation})")))
        .fetch_one(&mut **tx).await.map_err(crate::error::database)
}

fn physical_tables(tables: &[DeletionTable]) -> Vec<String> {
    tables.iter().map(|t| qualified_table_name(&t.profile_name, &t.table_name)).collect()
}

/// Keeps the generated tables as they are until the transaction ends, and names
/// each in that state, its scripts and rules included. This runs before the
/// first mapping or table goes, so that no removal changes the name of the next
/// table. The profile stays, also when these were its last tables.
async fn lock_generated(tx: &mut Transaction<'_, Postgres>, tables: &mut [DeletionTable]) -> Result<(), Status> {
    use crate::table_definition::operations::table_deletion_plan::{self, ProfileRemoval};

    let ids = tables.iter().map(|t| t.table_definition_id).collect::<Vec<_>>();
    sqlx::query("SELECT id FROM table_definition_columns WHERE table_definition_id = ANY($1) ORDER BY id FOR UPDATE")
        .bind(&ids).execute(&mut **tx).await.map_err(crate::error::database)?;
    sqlx::query("LOCK TABLE role_permissions, table_data_import_staged_rows, table_scripts, doc_bindings IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut **tx).await.map_err(crate::error::database)?;
    for relation in physical_tables(tables) {
        sqlx::query(sqlx::AssertSqlSafe(format!("LOCK TABLE ONLY {relation} IN ACCESS EXCLUSIVE MODE")))
            .execute(&mut **tx).await.map_err(crate::error::database)?;
    }
    for table in tables.iter() {
        table_deletion_plan::lock(tx, table.table_definition_id, ProfileRemoval::Kept).await?;
    }
    for table in tables {
        table.review_token = table_deletion_plan::review_token(tx, &resolved(table), ProfileRemoval::Kept).await?.into();
    }
    Ok(())
}

/// Drops the tables that [`lock_generated`] holds.
async fn remove_generated(tx: &mut Transaction<'_, Postgres>, tables: &[DeletionTable]) -> Result<(), Status> {
    use common::proto::kompress::table_definition::TableDeletionBlockerKind as Blocker;
    use crate::table_definition::operations::{delete_table, table_deletion_plan};
    use super::templates::deletion_error;

    let ids = tables.iter().map(|t| t.table_definition_id).collect::<Vec<_>>();
    let physical = physical_tables(tables);
    for (table, relation) in tables.iter().zip(&physical) {
        let target = format!("{}.{}", table.profile_name, table.table_name);
        let (dependent, grant, history) = sqlx::query_as::<_, (bool, bool, bool)>(
            "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE root_table_definition_id = $1 AND NOT (id = ANY($4))),
                    EXISTS (SELECT 1 FROM role_permissions WHERE object = 'data:' || $2 || '/' || $3),
                    EXISTS (SELECT 1 FROM table_row_data_changes WHERE table_definition_id = $1)
                    OR EXISTS (SELECT 1 FROM table_temporal_raw_values WHERE table_definition_id = $1)
                    OR EXISTS (SELECT 1 FROM table_data_post_idempotency WHERE profile_name = $2 AND table_name = $3 AND inserted_id IS NOT NULL)
                    OR EXISTS (SELECT 1 FROM table_data_import_staged_rows r JOIN table_data_imports i ON i.id = r.import_id
                               WHERE i.profile_name = $2 AND r.table_name = $3)",
        ).bind(table.table_definition_id).bind(&table.profile_name).bind(&table.table_name).bind(&ids)
            .fetch_one(&mut **tx).await.map_err(crate::error::database)?;
        if dependent {
            return Err(blocked("server-document-delete-ownership", target));
        }
        if grant {
            return Err(blocked("server-document-delete-grant", target));
        }
        if history || occupied(tx, relation).await? {
            return Err(blocked("server-document-delete-data", target));
        }
        let plan = table_deletion_plan::build(tx, &resolved(table), table_deletion_plan::ProfileRemoval::Kept).await?;
        for blocker in plan.blockers {
            if matches!(blocker.kind(), Blocker::IncomingLink | Blocker::CarriedTable)
                && tables.iter().any(|member| member.schema_id == table.schema_id
                    && member.profile_name == blocker.profile_name && member.table_name == blocker.table)
            {
                continue;
            }
            if matches!(blocker.kind(), Blocker::HasRows | Blocker::RowHistory) {
                return Err(blocked("server-document-delete-data", target));
            }
            let source = if blocker.table.is_empty() {
                table_deletion_plan::blocker_message(&blocker)?
            } else if blocker.column.is_empty() {
                format!("{}.{}", blocker.profile_name, blocker.table)
            } else {
                format!("{}.{}.{}", blocker.profile_name, blocker.table, blocker.column)
            };
            return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-document-delete-dependency",
                &[("table", target), ("source", source)]));
        }
        delete_table::prepare_removal(tx, &resolved(table)).await?;
    }
    // A single restricted drop permits the family's own links and preserves outside dependents.
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {} RESTRICT", physical.join(", "))))
        .execute(&mut **tx).await.map_err(|error| {
            if error.as_database_error().is_some_and(|db| db.code().as_deref() == Some("2BP01")) {
                blocked("server-document-delete-physical", physical.join(", "))
            } else {
                deletion_error(error)
            }
        })?;
    sqlx::query("DELETE FROM table_definition_links WHERE source_table_id = ANY($1)")
        .bind(&ids).execute(&mut **tx).await.map_err(deletion_error)?;
    sqlx::query(
        "DELETE FROM search_index_outbox q USING table_definitions d, schemas s
         WHERE d.id = ANY($1) AND s.id = d.schema_id AND q.profile_name = s.name AND q.table_name = d.table_name",
    ).bind(&ids).execute(&mut **tx).await.map_err(crate::error::database)?;
    sqlx::query("UPDATE table_definitions SET root_table_definition_id = NULL WHERE id = ANY($1) AND root_table_definition_id IS NOT NULL")
        .bind(&ids).execute(&mut **tx).await.map_err(deletion_error)?;
    let removed = sqlx::query("DELETE FROM table_definitions WHERE id = ANY($1)")
        .bind(&ids).execute(&mut **tx).await.map_err(deletion_error)?;
    if removed.rows_affected() != ids.len() as u64 {
        return Err(super::templates::changed());
    }
    Ok(())
}

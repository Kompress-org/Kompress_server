use anyhow::Result;
use common::proto::kompress::document_data::{DeleteProfileDocumentTemplateRequest, SaveProfileDocumentTemplateRequest};
use common::proto::kompress::document_data::{DocumentTemplateDeletionTable, DocumentTemplateRetainedTable};
use jiff::Timestamp;
use sqlx::{PgConnection, PgPool};
use std::collections::HashSet;
use tonic::{Code, Status};
use uuid::Uuid;

use super::{DocumentFormat, repo};
use crate::auth::rbac;
use crate::tables_data::write_transaction;

#[derive(Clone, Debug)]
pub struct DocumentTemplateVersionInput {
    pub template_name: String,
    pub input_table_name: String,
    pub format: DocumentFormat,
    pub source_code: String,
    pub renderer_version: String,
    pub pdf_layout: Option<common::text_pdf::TextPdfLayout>,
    pub created_by: Option<Uuid>,
}

#[derive(Clone, Debug)]
pub struct DocumentTemplateVersionRow {
    pub id: i64,
    pub template_id: i64,
    pub can_delete: bool,
    pub(super) profile_id: Option<i64>,
    pub(super) owner: Option<Uuid>,
    pub deletion_tables: Vec<DocumentTemplateDeletionTable>,
    pub template_name: String,
    pub input_table_name: String,
    pub format: DocumentFormat,
    pub version: i32,
    pub source_code: String,
    pub source_sha256: String,
    pub renderer_version: String,
    pub pdf_layout: Option<common::text_pdf::TextPdfLayout>,
    pub created_by: Option<Uuid>,
    pub created_at: Timestamp,
}

#[derive(Clone, Debug)]
pub struct DocumentTemplateFieldBindingRow {
    pub field_path: String,
    pub collection_path: String,
    pub column_name: String,
    pub source_table_name: String,
    pub source_column_name: String,
    pub source_profile_name: String,
    pub source_table_definition_id: Option<i64>,
    pub(crate) source_tables: Vec<i64>,
    /// A later column of the path is gone.
    pub(crate) broken: bool,
}

pub(crate) async fn require_available(
    connection: &mut PgConnection,
    format: DocumentFormat,
) -> Result<()> {
    // Hold the selection lock until the operation's transaction completes.
    crate::capabilities::for_profile_on(connection, "global").await?;
    let enabled: bool =
        crate::catalog::repo::profile_modules::any_profile_selects(connection, format.module_id())
            .await?;
    if !enabled {
        return Err(
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-bef1bc6e8385").into(),
        );
    }
    Ok(())
}

pub async fn register_document_template_version(
    db: &PgPool,
    input: DocumentTemplateVersionInput,
) -> Result<DocumentTemplateVersionRow> {
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        require_available(&mut tx, input.format).await.map_err(super::repo::status)?;
        let version = register_on(&mut tx, &input, Registration::Library).await.map_err(super::repo::status)?;
        write_transaction::commit(tx, input.created_by).await?;
        Ok(version)
    }).await.map_err(Into::into)
}

async fn lock_template(connection: &mut PgConnection, format: DocumentFormat, name: &str) -> Result<(), Status> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("{}:{}", format.module_id(), common::alias::canonical_table_name(name)))
        .execute(connection).await.map_err(crate::error::database)?;
    Ok(())
}

#[derive(Clone, Copy)]
enum Registration {
    Library,
    Profile { schema: i64, editing: Option<i64> },
}

async fn register_on(
    connection: &mut PgConnection,
    input: &DocumentTemplateVersionInput,
    registration: Registration,
) -> Result<DocumentTemplateVersionRow> {
    let name = input.template_name.trim();
    if name.is_empty() || name.len() > 512 {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-20a746a01f96").into(),
        );
    }
    if input.source_code.is_empty() || input.source_code.len() > 1024 * 1024 {
        return Err(
            crate::i18n::status(tonic::Code::InvalidArgument, "server-f7ca67248a79").into(),
        );
    }
    input.format.fields(&input.source_code)?;
    input.format.validate_renderer(&input.renderer_version)?;
    validate_pdf_layout(input.format, input.pdf_layout.as_ref())?;
    let pdf_layout = input.pdf_layout.as_ref().map(sqlx::types::Json);
    let table = crate::table_definition::operations::post_table_definition::validate_table_identifier(
        &input.input_table_name,
        crate::table_definition::operations::post_table_definition::TableIdentifierKind::Reference { label: "Template input table" },
    )?;
    lock_template(connection, input.format, name).await?;
    let schema = match registration {
        Registration::Library => None,
        Registration::Profile { schema, .. } => Some(schema),
    };
    let existing = sqlx::query_as::<_, (i64, String)>(
        "SELECT id, input_table_name FROM doc_templates
         WHERE schema_id = COALESCE($3, doc_library_schema_id())
           AND canonical_template_name = lower(btrim($1)) AND format = $2",
    ).bind(name).bind(input.format).bind(schema).fetch_optional(&mut *connection).await?;
    if let Registration::Profile { editing, .. } = registration
        && editing != existing.as_ref().map(|(id, _)| *id)
    {
        return Err(template_conflict().into());
    }
    let template_id = match existing {
        Some((id, root)) => {
            if root != table { return Err(crate::i18n::status(Code::FailedPrecondition, "server-2d6acc5b3943").into()); }
            id
        }
        None => sqlx::query_scalar::<_, i64>(
            "INSERT INTO doc_templates (template_name, input_table_name, format, created_by, schema_id)
             VALUES ($1, $2, $3, $4, COALESCE($5, doc_library_schema_id())) RETURNING id",
        ).bind(name).bind(&table).bind(input.format).bind(input.created_by).bind(schema)
            .fetch_one(&mut *connection).await.map_err(registration_error)?,
    };
    let hash = crate::digest::sha256_hex(input.source_code.as_bytes());
    let existing = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM doc_versions
         WHERE template_id = $1 AND source_sha256 = $2 AND source_code = $3
           AND schema_id = doc_library_schema_id()
           AND renderer_version = $4 AND pdf_layout IS NOT DISTINCT FROM $5
         ORDER BY version LIMIT 1",
    ).bind(template_id).bind(&hash).bind(&input.source_code).bind(&input.renderer_version)
        .bind(&pdf_layout).fetch_optional(&mut *connection).await?;
    let id = match existing {
        Some(id) => id,
        None => sqlx::query_scalar::<_, i64>(
            "INSERT INTO doc_versions
                 (template_id, version, source_code, source_sha256, renderer_version, created_by, pdf_layout, schema_id)
             SELECT $1, COALESCE(MAX(version), 0) + 1, $2, $3, $4, $5, $6, COALESCE($7, doc_library_schema_id())
             FROM doc_versions WHERE template_id = $1 RETURNING id",
        ).bind(template_id).bind(&input.source_code).bind(hash).bind(&input.renderer_version)
            .bind(input.created_by).bind(pdf_layout).bind(schema).fetch_one(&mut *connection).await?,
    };
    sqlx::query(
        "INSERT INTO doc_template_heads (template_id, revision_id) VALUES ($1, $2)
         ON CONFLICT (template_id) DO UPDATE SET revision_id = EXCLUDED.revision_id
         WHERE doc_template_heads.revision_id <> EXCLUDED.revision_id",
    ).bind(template_id).bind(id).execute(&mut *connection).await?;
    get_on(connection, id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("Inserted template version was not found"))
}

#[derive(sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
enum LinkTarget {
    DocTemplates,
    DocVersions,
    ActiveTemplates,
    DocBindings,
}

/// Each installation either owns its complete generated family or has a saved
/// attachment. Bindings outside those installations always block removal.
async fn unused_templates(connection: &mut PgConnection, ids: &[i64]) -> Result<HashSet<i64>, Status> {
    if ids.is_empty() {
        return Ok(HashSet::new());
    }
    let mut query = String::from(
        "SELECT t.id FROM doc_templates t
         WHERE t.id = ANY($1)
           AND NOT EXISTS (
               SELECT 1 FROM active_templates a WHERE a.template_id = t.id AND t.schema_id <> doc_library_schema_id()
                 AND (a.schema_id <> t.schema_id OR a.existing_tables IS NULL)
           )
           AND NOT EXISTS (
               SELECT 1 FROM active_templates a WHERE a.template_id = t.id AND a.existing_tables IS NULL AND (
                   NOT (a.root_table_definition_id = ANY(a.generated_table_ids))
                   OR a.generated_table_ids <> ARRAY(
                       SELECT d.id FROM table_definitions d
                       WHERE d.id = a.root_table_definition_id OR d.root_table_definition_id = a.root_table_definition_id
                       ORDER BY d.id
                   )
                   OR EXISTS (
                       SELECT 1 FROM table_definitions d WHERE d.id = ANY(a.generated_table_ids) AND (
                           d.deleted OR d.is_global OR d.table_kind <> 'system_editable' OR d.schema_id <> a.schema_id
                           OR (d.id = a.root_table_definition_id AND (d.root_table_definition_id IS NOT NULL OR d.table_name <> a.input_table_name))
                           OR EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = d.id)
                           OR EXISTS (SELECT 1 FROM doc_table_use WHERE table_definition_id = d.id)
                           OR EXISTS (SELECT 1 FROM table_definitions child WHERE child.root_table_definition_id = d.id AND d.id <> a.root_table_definition_id)
                       )
                   )
               )
           )
           AND NOT EXISTS (
               SELECT 1 FROM active_templates a WHERE a.template_id = t.id AND a.existing_tables IS NOT NULL AND (
                   cardinality(a.generated_table_ids) <> 0 OR EXISTS (
                       SELECT 1 FROM jsonb_to_recordset(a.existing_tables) saved(link_column_id bigint)
                       WHERE NOT EXISTS (SELECT 1 FROM table_definition_links WHERE column_id = saved.link_column_id)
                   )
               )
           )
           AND NOT EXISTS (SELECT 1 FROM doc_template_releases WHERE template_id = t.id)
           AND NOT EXISTS (
               SELECT 1 FROM doc_versions v WHERE v.template_id = t.id AND (
                   EXISTS (
                       SELECT 1 FROM doc_bindings b WHERE b.template_version_id = v.id AND NOT EXISTS (
                           SELECT 1 FROM active_templates a WHERE a.template_id = t.id AND a.schema_id = b.schema_id
                             AND (a.existing_tables IS NOT NULL OR b.table_definition_id = ANY(a.generated_table_ids))
                       )
                   )
                   OR EXISTS (SELECT 1 FROM doc_snapshots WHERE template_version_id = v.id)
               )
           )",
    );
    // Managed tables can also link to any exposed template row. Read the actual
    // foreign keys, including retained rows, with identifiers quoted by PostgreSQL.
    let links = sqlx::query_as::<_, (LinkTarget, String, String)>(
        "SELECT target.relname::text, fk.conrelid::regclass::text, quote_ident(col.attname)
         FROM pg_constraint fk
         JOIN pg_class target ON target.oid = fk.confrelid
         JOIN pg_attribute col ON col.attrelid = fk.conrelid AND col.attnum = fk.conkey[1]
         WHERE fk.contype = 'f' AND cardinality(fk.conkey) = 1
           AND fk.confrelid IN ('doc_templates'::regclass, 'doc_versions'::regclass,
                                'active_templates'::regclass, 'doc_bindings'::regclass)
           AND fk.conrelid NOT IN ('doc_versions'::regclass, 'active_templates'::regclass,
                                   'doc_bindings'::regclass, 'doc_snapshots'::regclass)",
    ).fetch_all(&mut *connection).await.map_err(crate::error::database)?;
    for (target, table, column) in links {
        let reference = match target {
            LinkTarget::DocTemplates => format!("WHERE r.{column} = t.id"),
            LinkTarget::DocVersions => format!("JOIN doc_versions v ON v.id = r.{column} WHERE v.template_id = t.id"),
            LinkTarget::ActiveTemplates => format!("JOIN active_templates a ON a.id = r.{column} WHERE a.template_id = t.id"),
            LinkTarget::DocBindings => format!(
                "JOIN doc_bindings b ON b.id = r.{column} JOIN doc_versions v ON v.id = b.template_version_id WHERE v.template_id = t.id"
            ),
        };
        query.push_str(&format!(" AND NOT EXISTS (SELECT 1 FROM {table} r {reference})"));
    }
    let unused = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query))
        .bind(ids).fetch_all(connection).await.map_err(crate::error::database)?;
    Ok(unused.into_iter().collect())
}

pub(super) fn in_use() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-document-template-in-use")
}

pub(super) fn deletion_error(error: sqlx::Error) -> Status {
    if error.as_database_error().is_some_and(|db| {
        db.is_foreign_key_violation() || db.code().as_deref() == Some("2BP01")
    }) {
        in_use()
    } else {
        crate::error::database(error)
    }
}

async fn reviewed_scope(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: i64,
    reviewed: &[DocumentTemplateDeletionTable],
) -> Result<Vec<DocumentTemplateDeletionTable>, Status> {
    let candidates = unused_templates(tx, &[id]).await?;
    let current = super::lifecycle::deletion_scopes(tx, candidates).await?.remove(&id).ok_or_else(in_use)?;
    if current != reviewed {
        return Err(crate::modules::stale_change(crate::i18n::status(
            Code::Aborted, "server-document-template-changed",
        )));
    }
    Ok(current)
}

pub(super) async fn review_library(
    db: &PgPool,
    role: &str,
    expected: i64,
) -> Result<Vec<DocumentTemplateRetainedTable>, Status> {
    if expected <= 0 {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-70b831bc5a71"));
    }
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx).await.map_err(crate::error::database)?;
    let (id, format, current) = sqlx::query_as::<_, (i64, DocumentFormat, i64)>(
        "SELECT t.id, t.format, COALESCE(head.revision_id, (
             SELECT id FROM doc_versions WHERE template_id = t.id ORDER BY version DESC LIMIT 1
         ))
         FROM doc_templates t JOIN doc_versions v ON v.template_id = t.id
         LEFT JOIN doc_template_heads head ON head.template_id = t.id
         WHERE v.id = $1 AND t.schema_id = doc_library_schema_id()",
    ).bind(expected).fetch_optional(&mut *tx).await.map_err(crate::error::database)?
        .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-d35ccdf171cb"))?;
    require_available(&mut tx, format).await.map_err(super::repo::status)?;
    if expected != current {
        return Err(crate::modules::stale_change(crate::i18n::status(
            Code::Aborted, "server-document-template-changed",
        )));
    }
    let candidates = unused_templates(&mut tx, &[id]).await?;
    if !super::lifecycle::deletion_scopes(&mut tx, candidates).await?.contains_key(&id) {
        return Err(in_use());
    }
    let retained = super::lifecycle::retained_tables(&mut tx, id, role).await?;
    tx.commit().await.map_err(crate::error::database)?;
    Ok(retained)
}

pub(super) async fn delete_unused(
    db: &crate::db::DatabaseContext,
    expected: i64,
    mut reviewed: Vec<DocumentTemplateDeletionTable>,
    mut retained: Vec<DocumentTemplateRetainedTable>,
    role: &str,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    if expected <= 0 {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-70b831bc5a71"));
    }
    reviewed.sort_by_key(|table| table.table_definition_id);
    super::lifecycle::sort_retained(&mut retained);
    for table in &mut reviewed {
        table.removed_navigations.sort_by_key(|nav| (nav.table_definition_id, nav.column_id));
    }
    write_transaction::retry(|| async {
        let change = crate::catalog::shared::read_plan_cache::begin_schema_change(db).await;
        // A writer may finish while we wait for ACCESS EXCLUSIVE. READ COMMITTED
        // gives the final review a new snapshot that includes such a write.
        let mut tx = db.begin().await.map_err(crate::error::database)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx).await.map_err(crate::error::database)?;
        crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
        let (id, name, format) = sqlx::query_as::<_, (i64, String, DocumentFormat)>(
            "SELECT t.id, t.template_name, t.format FROM doc_templates t
             JOIN doc_versions v ON v.template_id = t.id WHERE v.id = $1 AND t.schema_id = doc_library_schema_id()",
        ).bind(expected).fetch_optional(&mut *tx).await.map_err(crate::error::database)?
            .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-d35ccdf171cb"))?;
        require_available(&mut tx, format).await.map_err(super::repo::status)?;
        lock_template(&mut tx, format, &name).await?;
        // Imports may have no explicit selection. Use the same fallback as the library.
        let current = sqlx::query_scalar::<_, i64>(
            "SELECT COALESCE(head.revision_id, (
                 SELECT id FROM doc_versions WHERE template_id = t.id ORDER BY version DESC LIMIT 1
             ))
             FROM doc_templates t LEFT JOIN doc_template_heads head ON head.template_id = t.id
             WHERE t.id = $1 FOR UPDATE OF t",
        ).bind(id).fetch_one(&mut *tx).await.map_err(crate::error::database)?;
        if current != expected {
            return Err(crate::modules::stale_change(crate::i18n::status(
                Code::Aborted, "server-document-template-changed",
            )));
        }
        let tables = reviewed_scope(&mut tx, id, &reviewed).await?;
        super::lifecycle::lock_generated_tables(&mut tx, id, &tables).await?;
        super::lifecycle::check_retained(&mut tx, id, role, &retained).await?;
        let tables = reviewed_scope(&mut tx, id, &reviewed).await?;
        for root in retained.iter().filter(|t| t.parent_link_column_id.is_none()) {
            super::table_definition::detach(
                &mut tx, root.attachment_schema_id, id, root.applied_template_version_id,
            ).await?;
            super::tables::reindex_configuration(&mut tx, &root.attachment_profile_name).await?;
        }
        super::lifecycle::remove_generated_tables(&mut tx, id, &tables).await?;
        sqlx::query("DELETE FROM doc_templates WHERE id = $1")
            .bind(id).execute(&mut *tx).await.map_err(deletion_error)?;
        write_transaction::commit_schema(tx, actor, change).await
    }).await
}

fn template_conflict() -> Status {
    crate::i18n::status(Code::AlreadyExists, "server-document-local-name")
}

fn registration_error(error: sqlx::Error) -> Status {
    if error.as_database_error().is_some_and(|db| db.is_unique_violation()) {
        template_conflict()
    } else {
        crate::error::database(error)
    }
}

async fn remove_entry(tx: &mut PgConnection, id: i64) -> Result<(), Status> {
    if !unused_templates(tx, &[id]).await?.contains(&id) {
        return Err(in_use());
    }
    sqlx::query("DELETE FROM doc_templates WHERE id = $1")
        .bind(id).execute(tx).await.map_err(deletion_error)?;
    Ok(())
}

pub(super) struct ProfileAccess<'a> {
    role: &'a str,
    actor: Uuid,
    admin: bool,
    create: bool,
    edit_own: bool,
    delete_own: bool,
}

enum ProfileOperation {
    Review,
    Modify,
}

impl<'a> ProfileAccess<'a> {
    pub(super) fn new(role: &'a str, actor: Uuid, profile: &str) -> Result<Self, Status> {
        let object = rbac::templates_object(profile);
        let grant = |action| rbac::enforce(role, &object, action).map_err(crate::error::internal);
        Ok(Self {
            role, actor,
            admin: rbac::may_manage_area(role, rbac::area::TABLE)?,
            create: grant(rbac::action::CREATE)?,
            edit_own: grant(rbac::action::EDIT_OWN)?,
            delete_own: grant(rbac::action::DELETE_OWN)?,
        })
    }

    pub(super) fn flags(
        &self,
        template: &mut common::proto::kompress::document_data::DocumentTemplateVersion,
        owner: Option<Uuid>,
    ) {
        if template.profile_local {
            template.owned_by_me = owner == Some(self.actor);
            template.can_edit = self.admin || (self.edit_own && template.owned_by_me);
            template.can_delete &= self.admin || (self.delete_own && template.owned_by_me);
        }
    }

    /// The original creator owns the design even after an administrator edits it.
    async fn owned(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        schema: i64,
        expected: i64,
        operation: ProfileOperation,
    ) -> Result<i64, Status> {
        if expected <= 0 {
            return Err(crate::i18n::status(Code::InvalidArgument, "server-70b831bc5a71"));
        }
        let mut query = String::from(
            "SELECT t.id, t.created_by, a.applied_template_version_id, a.root_table_definition_id
             FROM doc_templates t JOIN doc_versions v ON v.template_id = t.id
             JOIN active_templates a ON a.template_id = t.id AND a.schema_id = t.schema_id
             WHERE t.schema_id = $1 AND v.id = $2 AND a.existing_tables IS NOT NULL",
        );
        if matches!(operation, ProfileOperation::Modify) {
            query.push_str(" FOR UPDATE OF t, a");
        }
        let (id, owner, current, root) = sqlx::query_as::<_, (i64, Option<Uuid>, i64, i64)>(
            sqlx::AssertSqlSafe(query),
        ).bind(schema).bind(expected).fetch_optional(&mut **tx).await.map_err(crate::error::database)?
            .ok_or_else(|| crate::i18n::status(Code::NotFound, "server-d35ccdf171cb"))?;
        if !self.admin && owner != Some(self.actor) {
            return Err(denied());
        }
        if current != expected {
            return Err(crate::modules::stale_change(crate::i18n::status(
                Code::Aborted, "server-document-template-changed",
            )));
        }
        if !self.admin {
            super::autogenerate::authorize_attachment(tx, self.role, schema, current, root).await.map_err(repo::status)?;
        }
        Ok(id)
    }
}

fn denied() -> Status {
    crate::i18n::status(Code::PermissionDenied, "server-document-local-denied")
}

pub(super) async fn save_profile(
    db: &PgPool,
    access: &ProfileAccess<'_>,
    request: SaveProfileDocumentTemplateRequest,
) -> Result<DocumentTemplateVersionRow, Status> {
    let allowed = match request.expected_template_version_id {
        None => access.create,
        Some(_) => access.edit_own,
    };
    if !access.admin && !allowed {
        return Err(denied());
    }
    let tables = request.existing_tables
        .ok_or_else(|| crate::i18n::status(Code::InvalidArgument, "server-c490d938d980"))?;
    let layout = request.pdf_layout.map(common::text_pdf::TextPdfLayout::try_from)
        .transpose().map_err(pdf_layout_status)?;
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
        let profile = repo::profile_context(&mut tx, &request.profile_name).await.map_err(repo::status)?;
        let schema = profile.schema_id;
        let editing = match request.expected_template_version_id {
            Some(id) => Some(access.owned(&mut tx, schema, id, ProfileOperation::Modify).await?),
            None => None,
        };
        // This path cannot provision tables or join the module-managed invoice workflow.
        let mut root = None;
        for name in std::iter::once(&tables.root_table).chain(tables.lists.iter().map(|list| &list.table_name)) {
            let table = sqlx::query_scalar::<_, i64>(
                "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2
                 AND NOT is_global AND NOT deleted AND table_kind = 'dynamic'",
            ).bind(schema).bind(name).fetch_optional(&mut *tx).await.map_err(crate::error::database)?
                .ok_or_else(denied)?;
            rbac::authorize_catalogue_read_on(&mut tx, access.role, table).await?;
            root.get_or_insert(table);
        }
        let mut version = register_on(&mut tx, &DocumentTemplateVersionInput {
            template_name: request.template_name.clone(),
            input_table_name: tables.root_table.clone(),
            source_code: request.template_source.clone(),
            format: profile.format,
            renderer_version: request.renderer_version.clone(),
            pdf_layout: layout.clone(),
            created_by: Some(access.actor),
        }, Registration::Profile { schema, editing }).await.map_err(repo::status)?;
        super::table_definition::attach_profile_template(&mut tx, schema, &version, &tables).await?;
        // The resolved plan includes projections and every hop of linked fields.
        super::autogenerate::authorize_attachment(
            &mut tx, access.role, schema, version.id, root.ok_or_else(denied)?,
        ).await.map_err(repo::status)?;
        version.can_delete = unused_templates(&mut tx, &[version.template_id]).await?.contains(&version.template_id);
        super::tables::reindex_configuration(&mut tx, &profile.profile_name).await?;
        write_transaction::commit(tx, Some(access.actor)).await?;
        Ok(version)
    }).await
}

pub(super) async fn review_profile(
    db: &PgPool,
    access: &ProfileAccess<'_>,
    name: &str,
    expected: i64,
) -> Result<Vec<DocumentTemplateRetainedTable>, Status> {
    if !access.admin && !access.delete_own {
        return Err(denied());
    }
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx).await.map_err(crate::error::database)?;
    let profile = repo::profile_context(&mut tx, name).await.map_err(repo::status)?;
    let id = access.owned(&mut tx, profile.schema_id, expected, ProfileOperation::Review).await?;
    if !unused_templates(&mut tx, &[id]).await?.contains(&id) {
        return Err(in_use());
    }
    let tables = super::lifecycle::retained_tables(&mut tx, id, access.role).await?;
    tx.commit().await.map_err(crate::error::database)?;
    Ok(tables)
}

pub(super) async fn delete_profile(
    db: &PgPool,
    access: &ProfileAccess<'_>,
    mut request: DeleteProfileDocumentTemplateRequest,
) -> Result<(), Status> {
    if !access.admin && !access.delete_own {
        return Err(denied());
    }
    super::lifecycle::sort_retained(&mut request.expected_retained_tables);
    write_transaction::retry(|| async {
        let mut tx = db.begin().await.map_err(crate::error::database)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx).await.map_err(crate::error::database)?;
        crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
        let profile = repo::profile_context(&mut tx, &request.profile_name).await.map_err(repo::status)?;
        let expected = request.expected_template_version_id;
        let id = access.owned(&mut tx, profile.schema_id, expected, ProfileOperation::Modify).await?;
        super::lifecycle::lock_generated_tables(&mut tx, id, &[]).await?;
        if !unused_templates(&mut tx, &[id]).await?.contains(&id) {
            return Err(in_use());
        }
        super::lifecycle::check_retained(&mut tx, id, access.role, &request.expected_retained_tables).await?;
        super::table_definition::detach(&mut tx, profile.schema_id, id, expected).await?;
        remove_entry(&mut tx, id).await?;
        super::tables::reindex_configuration(&mut tx, &profile.profile_name).await?;
        write_transaction::commit(tx, Some(access.actor)).await
    }).await
}

/// Serialize first use across profiles. An unused edit never consumes a number.
pub(super) async fn release(connection: &mut PgConnection, revision: i64) -> Result<()> {
    let template: i64 = sqlx::query_scalar(
        "SELECT template.id FROM doc_templates template
         JOIN doc_versions revision ON revision.template_id = template.id
         WHERE revision.id = $1 FOR NO KEY UPDATE OF template",
    ).bind(revision).fetch_one(&mut *connection).await?;
    sqlx::query(
        "INSERT INTO doc_template_releases (template_id, revision_id, version_number)
         SELECT $1, $2, COALESCE(MAX(version_number), 0) + 1
         FROM doc_template_releases WHERE template_id = $1
         ON CONFLICT (revision_id) DO NOTHING",
    ).bind(template).bind(revision).execute(connection).await?;
    Ok(())
}

pub(crate) async fn get_on(
    connection: &mut PgConnection,
    id: i64,
) -> Result<Option<DocumentTemplateVersionRow>> {
    let row = sqlx::query_as::<_, TemplateVersionRecord>(
        r#"SELECT version_row.id, version_row.template_id, COALESCE(issued.version_number, 0) AS version,
                  version_row.source_code,
                  version_row.source_sha256, version_row.renderer_version,
                  version_row.pdf_layout,
                  version_row.created_by, version_row.created_at,
                  NULLIF(template.schema_id, doc_library_schema_id()) AS profile_id, template.created_by AS owner,
                  template.template_name, template.input_table_name, template.format
           FROM doc_versions version_row
           JOIN doc_templates template ON template.id = version_row.template_id
           LEFT JOIN doc_template_releases issued ON issued.revision_id = version_row.id
           WHERE version_row.id = $1"#,
    )
    .bind(id)
    .fetch_optional(connection)
    .await?;
    Ok(row.map(decode))
}

pub async fn get_document_template_version(
    db: &PgPool,
    profile: &str,
    id: i64,
) -> Result<Option<DocumentTemplateVersionRow>> {
    let mut tx = db.begin().await?;
    let context = super::repo::profile_context(&mut tx, profile).await?;
    let version = get_on(&mut tx, id).await?
        .filter(|version| version.profile_id.is_none_or(|schema| schema == context.schema_id));
    if version
        .as_ref()
        .is_some_and(|version| version.format != context.format)
    {
        return Err(
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-009b753047c5").into(),
        );
    }
    tx.commit().await?;
    Ok(version)
}

pub async fn list_document_templates(
    db: &PgPool,
    format: DocumentFormat,
    search: &str,
    limit: i64,
) -> Result<Vec<DocumentTemplateVersionRow>> {
    let mut tx = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY").execute(&mut *tx).await?;
    require_available(&mut tx, format).await?;
    let rows = sqlx::query_as::<_, TemplateVersionRecord>(
        r#"SELECT version_row.id, version_row.template_id, COALESCE(issued.version_number, 0) AS version,
                  version_row.source_code,
                  version_row.source_sha256, version_row.renderer_version,
                  version_row.pdf_layout,
                  version_row.created_by, version_row.created_at,
                  NULLIF(template.schema_id, doc_library_schema_id()) AS profile_id, template.created_by AS owner,
                  template.template_name, template.input_table_name, template.format
           FROM doc_templates template
           LEFT JOIN doc_template_heads head ON head.template_id = template.id
           JOIN doc_versions version_row ON version_row.template_id = template.id
             AND version_row.id = COALESCE(head.revision_id, (
                 SELECT id FROM doc_versions WHERE template_id = template.id ORDER BY version DESC LIMIT 1
             ))
           LEFT JOIN doc_template_releases issued ON issued.revision_id = version_row.id
           WHERE template.schema_id = doc_library_schema_id() AND template.format = $1
             AND ($2 = '' OR template.template_name ILIKE '%' || $2 || '%')
           ORDER BY template.template_name LIMIT $3"#,
    )
    .bind(format)
    .bind(search.trim())
    .bind(limit.clamp(1, 1000))
    .fetch_all(&mut *tx)
    .await?;
    let ids = rows.iter().map(|row| row.template_id).collect::<Vec<_>>();
    let unused = unused_templates(&mut tx, &ids).await?;
    let mut scopes = super::lifecycle::deletion_scopes(&mut tx, unused).await?;
    let versions = rows.into_iter().map(decode).map(|mut version| {
        if let Some(tables) = scopes.remove(&version.template_id) {
            version.can_delete = true;
            version.deletion_tables = tables;
        }
        version
    }).collect();
    tx.commit().await?;
    Ok(versions)
}

pub async fn list_enabled_document_templates(
    db: &PgPool,
    profile: &str,
) -> Result<Vec<DocumentTemplateVersionRow>> {
    let mut tx = db.begin().await?;
    let context = super::repo::profile_context(&mut tx, profile).await?;
    let rows = sqlx::query_as::<_, TemplateVersionRecord>(
        r#"SELECT version_row.id, version_row.template_id, COALESCE(issued.version_number, 0) AS version,
                  version_row.source_code,
                  version_row.source_sha256, version_row.renderer_version,
                  version_row.pdf_layout,
                  version_row.created_by, version_row.created_at,
                  NULLIF(template.schema_id, doc_library_schema_id()) AS profile_id, template.created_by AS owner,
                  template.template_name, template.input_table_name, template.format
           FROM active_templates enabled
           JOIN doc_templates template ON template.id = enabled.template_id
           JOIN doc_versions version_row ON version_row.id = enabled.applied_template_version_id
           LEFT JOIN doc_template_releases issued ON issued.revision_id = version_row.id
           WHERE enabled.schema_id = $2 AND template.schema_id IN (doc_library_schema_id(), $2)
             AND template.format = $1 ORDER BY template.template_name"#,
    )
    .bind(context.format)
    .bind(context.schema_id)
    .fetch_all(&mut *tx)
    .await?;
    let local = rows.iter().filter(|row| row.profile_id.is_some()).map(|row| row.template_id).collect::<Vec<_>>();
    let unused = unused_templates(&mut tx, &local).await?;
    let versions = rows.into_iter().map(decode).map(|mut version| {
        version.can_delete = unused.contains(&version.template_id);
        version
    }).collect();
    tx.commit().await?;
    Ok(versions)
}

pub async fn list_document_template_field_bindings(
    db: &PgPool,
    profile: &str,
    version: i64,
) -> Result<Vec<DocumentTemplateFieldBindingRow>> {
    let mut tx = db.begin().await?;
    let context = super::repo::profile_context(&mut tx, profile).await?;
    let rows = sqlx::query!(
        r#"SELECT binding.field_path, invoice_column.display_name,
                  COALESCE(source_table.table_name, '') AS "source_table!",
                  COALESCE(source_column.display_name, '') AS "source_column!",
                  COALESCE(source_profile.name, '') AS "source_profile!", binding.source_table_definition_id,
                  binding.source_column_definition_id
           FROM doc_bindings binding
           JOIN table_definition_columns invoice_column ON invoice_column.id = binding.column_definition_id
           LEFT JOIN table_definitions source_table ON source_table.id = binding.source_table_definition_id
           LEFT JOIN schemas source_profile ON source_profile.id = source_table.schema_id
           LEFT JOIN table_definition_columns source_column ON source_column.id = binding.source_column_definition_id
           WHERE binding.schema_id = $2 AND binding.template_version_id = $1 ORDER BY binding.ordinal"#,
        version,
        context.schema_id,
    ).fetch_all(&mut *tx).await?;
    let mut bindings = Vec::with_capacity(rows.len());
    let routes = super::repo::source_routes(&mut tx, context.schema_id, version).await?;
    for row in rows {
        let field_path: String = row.field_path;
        let collection_path = common::typst_contract::collection_paths(&field_path)?
            .pop()
            .unwrap_or_default();
        let route = routes.get(&field_path);
        bindings.push(DocumentTemplateFieldBindingRow {
            field_path,
            collection_path,
            column_name: row.display_name,
            source_table_name: row.source_table,
            source_column_name: row.source_column,
            source_profile_name: row.source_profile,
            source_table_definition_id: row.source_table_definition_id,
            source_tables: route.map(|route| route.columns.iter().map(|source| source.table).collect()).unwrap_or_default(),
            // One template that lost a column must not hide all the others.
            broken: route.is_some_and(|route| route.lost),
        });
    }
    tx.commit().await?;
    Ok(bindings)
}

#[derive(sqlx::FromRow)]
struct TemplateVersionRecord {
    id: i64,
    profile_id: Option<i64>,
    owner: Option<Uuid>,
    template_id: i64,
    template_name: String,
    input_table_name: String,
    format: DocumentFormat,
    version: i32,
    source_code: String,
    source_sha256: String,
    renderer_version: String,
    pdf_layout: Option<sqlx::types::Json<common::text_pdf::TextPdfLayout>>,
    created_by: Option<Uuid>,
    created_at: jiff_sqlx::Timestamp,
}

fn decode(row: TemplateVersionRecord) -> DocumentTemplateVersionRow {
    DocumentTemplateVersionRow {
        id: row.id,
        template_id: row.template_id,
        can_delete: false,
        profile_id: row.profile_id,
        owner: row.owner,
        deletion_tables: Vec::new(),
        template_name: row.template_name,
        input_table_name: row.input_table_name,
        format: row.format,
        version: row.version,
        source_code: row.source_code,
        source_sha256: row.source_sha256,
        renderer_version: row.renderer_version,
        pdf_layout: row.pdf_layout.map(|value| value.0),
        created_by: row.created_by,
        created_at: row.created_at.to_jiff(),
    }
}

pub(crate) fn validate_pdf_layout(
    format: DocumentFormat,
    layout: Option<&common::text_pdf::TextPdfLayout>,
) -> Result<(), tonic::Status> {
    if let Some(layout) = layout {
        let result = if format != DocumentFormat::PlainText {
            Err("PDF layout is only supported for text templates".to_string())
        } else {
            layout.validate()
        };
        result.map_err(pdf_layout_status)?;
    }
    Ok(())
}

pub(crate) fn pdf_layout_status(detail: String) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-text-pdf-layout-invalid",
        &[("detail0", detail)],
    )
}

use common::field_type::FieldType;
use crate::table_definition::models::TableDefinitionRequest;
use crate::capabilities::contracts::ModuleColumnRole;
use crate::db::DatabaseContext;
use crate::tables_data::write_transaction;
use common::alias::{canonical_alias, canonical_table_name};
use common::proto::kompress::table_definition::{
    ApplyInvoiceTemplateTableRequest, CreateInvoiceTemplateTableRequest,
    CreateInvoiceTemplateTableResponse, GeneratedInvoiceTemplateTable, InvoiceTemplateFieldBinding,
    InvoiceTemplateTableDefinition,
};
use std::collections::{HashMap, HashSet};
use tonic::Status;
use common::proto::kompress::document_data::{TextTemplateAttachment, TextTemplateList};

use crate::table_definition::operations::post_table_definition::{
    execute_table_definition, prepare_table_definition,
};

pub async fn create_invoice_template_table(
    _db_pool: &DatabaseContext,
    _request: CreateInvoiceTemplateTableRequest,
) -> Result<CreateInvoiceTemplateTableResponse, Status> {
    Err(crate::i18n::status(
        tonic::Code::FailedPrecondition,
        "server-43de97292806",
    ))
}

pub async fn apply_invoice_template_table(
    db_pool: &DatabaseContext,
    request: ApplyInvoiceTemplateTableRequest,
) -> Result<CreateInvoiceTemplateTableResponse, Status> {
    write_transaction::retry(|| apply_invoice_template_table_attempt(db_pool, request.clone())).await
}

async fn apply_invoice_template_table_attempt(
    db_pool: &DatabaseContext,
    request: ApplyInvoiceTemplateTableRequest,
) -> Result<CreateInvoiceTemplateTableResponse, Status> {
    let selected_template_name = request.template_name.trim();
    if selected_template_name.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-daeed4c50d96",
        ));
    }
    if request.template_version_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-70b831bc5a71",
        ));
    }
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = write_transaction::begin(db_pool).await?;
    let profile_name =
        crate::table_definition::operations::post_table_definition::validate_user_profile(
            &request.profile_name,
        )?;
    crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
    let modules = crate::capabilities::runtime::configuration::selection_for_creation_on(
        &mut tx,
        &profile_name,
    )
    .await?;
    if !modules.contains(super::ID) {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-d2d30028c9fb"));
    }
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(lower(btrim($1)), 0))")
        .bind(selected_template_name)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock document template: {error}"))
        })?;
    let template = load_applicable_template(
        &mut tx, selected_template_name, request.template_version_id,
        request.detach.then_some(profile_name.as_str()),
    ).await?;
    let change_rule = request.issue_closure.is_some() || request.clear_issue_closure;
    if (request.clear_issue_closure && request.issue_closure.is_some()) || (request.detach && change_rule) {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-document-rule-invalid"));
    }
    if request.existing_tables.is_some() || request.detach {
        if !request.tables.is_empty()
            || (request.detach && (request.existing_tables.is_some() || !request.field_bindings.is_empty()))
        {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-c490d938d980"));
        }
        let schema = crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, &profile_name).await?;
        if let Some(tables) = &request.existing_tables {
            attach_existing(&mut tx, schema, &template, tables, request.field_bindings).await?;
            if change_rule {
                super::issue::set(&mut tx, schema, template.template_id, request.issue_closure.as_ref()).await?;
            }
        } else {
            detach(&mut tx, schema, &template).await?;
        }
        super::tables::reindex_configuration(&mut tx, &profile_name).await?;
        write_transaction::commit_schema(tx, None, schema_change).await?;
        return Ok(CreateInvoiceTemplateTableResponse {
            success: true, tables: Vec::new(), template_version_id: template.version_id,
        });
    }
    let contract = template.format.fields(&template.source_code)?;
    if request.tables.is_empty() && request.field_bindings.is_empty() {
        if change_rule {
            // Changing the rule must never switch the layout back to a stale selection.
            let schema = sqlx::query_scalar::<_, i64>(
                "SELECT a.schema_id FROM active_templates a JOIN schemas s ON s.id = a.schema_id
                 WHERE s.name = $1 AND a.template_id = $2 AND a.applied_template_version_id = $3 FOR UPDATE OF a",
            ).bind(&profile_name).bind(template.template_id).bind(template.version_id)
                .fetch_optional(&mut *tx).await.map_err(crate::error::database)?
                .ok_or_else(|| crate::i18n::status(tonic::Code::Aborted, "server-974d13f37c62"))?;
            super::issue::set(&mut tx, schema, template.template_id, request.issue_closure.as_ref()).await?;
        } else {
            apply_layout_revision(&mut tx, &profile_name, &template, &contract).await?;
        }
        write_transaction::commit_schema(tx, None, schema_change).await?;
        return Ok(CreateInvoiceTemplateTableResponse {
            success: true,
            tables: Vec::new(),
            template_version_id: template.version_id,
        });
    }
    let root_table_name = request.tables.iter()
        .find(|table| table.collection_path.trim().is_empty())
        .and_then(|table| table.definition.as_ref())
        .map(|definition| definition.table_name.trim().to_owned())
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-c490d938d980"))?;
    let approved = validate_admin_bundle(
        &profile_name,
        &root_table_name,
        &contract,
        request.tables,
        request.field_bindings,
    )?;
    let mut prepared = approved
        .tables
        .into_iter()
        .map(|table| {
            let definition = prepare_table_definition(table.definition, &modules)?;
            Ok((
                table.collection_path,
                table.parent_collection_path,
                table.table_name,
                definition,
            ))
        })
        .collect::<Result<Vec<_>, Status>>()?;
    prepared.sort_by_key(|(scope, _, _, _)| scope_depth(scope));

    let mut tables = Vec::with_capacity(prepared.len());
    let mut table_names_by_scope = HashMap::new();
    for (collection_path, parent_collection_path, table_name, definition) in prepared {
        let parent_table_name = collection_path
            .as_ref()
            .and_then(|_| table_names_by_scope.get(&parent_collection_path))
            .cloned();
        let result = match execute_table_definition(&mut tx, definition).await {
            Ok(result) => result,
            Err(error) => {
                let _ = tx.rollback().await;
                return Err(error);
            }
        };
        table_names_by_scope.insert(collection_path.clone(), table_name.clone());
        tables.push(GeneratedInvoiceTemplateTable {
            table_name,
            collection_path: collection_path.unwrap_or_default(),
            parent_table_name: parent_table_name.unwrap_or_default(),
            sql: result.sql,
        });
    }
    if !approved.owners.is_empty() {
        register_collections(&mut tx, &profile_name, &root_table_name, &approved.owners).await?;
    }

    let schema_id = crate::catalog::repo::profiles::id_by_name(&mut *tx, &profile_name)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(|error| crate::error::internal(format!("Failed to resolve profile: {error}")))?;

    let attachment = TextTemplateAttachment {
        root_table: root_table_name,
        lists: tables.iter().filter(|table| !table.collection_path.is_empty()).map(|table| TextTemplateList {
            collection_path: table.collection_path.clone(),
            table_name: table.table_name.clone(),
            parent_link: approved.owners[&table.table_name].clone(),
        }).collect(),
    };
    let scopes = group_fields_by_scope(approved.bindings.iter().map(|b| b.field_path.clone()).collect())?;
    bind_tables(&mut tx, schema_id, &template, &attachment, scopes, &approved.bindings, true).await?;
    if let Some(rule) = &request.issue_closure {
        super::issue::set(&mut tx, schema_id, template.template_id, Some(rule)).await?;
    }

    write_transaction::commit_schema(tx, None, schema_change).await?;
    Ok(CreateInvoiceTemplateTableResponse {
        success: true,
        tables,
        template_version_id: template.version_id,
    })
}

/// An existing table family can adopt new presentation without recreating
/// its tables. The bindings are the data contract of the document and its XML.
/// The new version keeps all of them, including fields it no longer shows.
async fn apply_layout_revision(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile: &str,
    template: &TemplateVersion,
    fields: &[String],
) -> Result<(), Status> {
    let (schema, previous) = sqlx::query_as::<_, (i64, i64)>(
        "SELECT enabled.schema_id, enabled.applied_template_version_id
         FROM active_templates enabled JOIN schemas profile ON profile.id = enabled.schema_id
         WHERE profile.name = $1 AND enabled.template_id = $2 FOR UPDATE OF enabled",
    ).bind(profile).bind(template.template_id).fetch_optional(&mut **tx).await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-5ae78ac553a4"))?;
    if previous == template.version_id {
        return Ok(());
    }
    copy_layout_bindings(tx, schema, previous, template, fields).await?;
    sqlx::query(
        "UPDATE active_templates SET applied_template_version_id = $3
         WHERE schema_id = $1 AND template_id = $2",
    ).bind(schema).bind(template.template_id).bind(template.version_id)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    super::tables::reindex_configuration(tx, profile).await
}

/// A new page setup for the same text keeps its columns, also those renamed since.
async fn keep_bindings(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    template: &TemplateVersion,
) -> Result<bool, Status> {
    let previous = sqlx::query_scalar::<_, i64>(
        "SELECT v.id FROM active_templates a JOIN doc_versions v ON v.id = a.applied_template_version_id
         WHERE a.schema_id = $1 AND a.template_id = $2 AND a.existing_tables IS NOT NULL AND v.source_code = $3",
    ).bind(schema).bind(template.template_id).bind(&template.source_code)
        .fetch_optional(&mut **tx).await.map_err(crate::error::database)?;
    let Some(previous) = previous else { return Ok(false) };
    copy_layout_bindings(tx, schema, previous, template, &[]).await?;
    Ok(true)
}

async fn copy_layout_bindings(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    previous: i64,
    template: &TemplateVersion,
    fields: &[String],
) -> Result<HashMap<String, i32>, Status> {
    // On a revert the destination already has its own field order and bindings.
    // Copying newly introduced fields into it would also change old drafts.
    let restored: HashMap<_, _> = sqlx::query_as::<_, (String, i32)>(
        "SELECT field_path, ordinal FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2",
    ).bind(schema).bind(template.version_id).fetch_all(&mut **tx).await.map_err(crate::error::database)?
        .into_iter().collect();
    let mut missing = fields.iter().filter(|path| !restored.contains_key(*path)).cloned().collect::<Vec<_>>();
    if restored.is_empty() && !missing.is_empty() {
        let bound: Vec<String> = sqlx::query_scalar(
            "SELECT field_path FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2",
        ).bind(schema).bind(previous).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        missing.retain(|path| !bound.contains(path));
    }
    if !missing.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-document-mapping-changed",
            &[("fields", missing.join(", "))],
        ));
    }
    if !restored.is_empty() {
        return Ok(restored);
    }
    sqlx::query(
        "INSERT INTO doc_bindings
             (schema_id, template_version_id, field_path, ordinal, table_definition_id,
              column_definition_id, source_table_definition_id, source_column_definition_id, later_column_ids, module_role)
         SELECT schema_id, $3, field_path, ordinal, table_definition_id,
                column_definition_id, source_table_definition_id, source_column_definition_id, later_column_ids, module_role
         FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2",
    ).bind(schema).bind(previous).bind(template.version_id)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(restored)
}

pub(super) async fn generated_tables(
    db: &DatabaseContext,
    schema: i64,
    version: i64,
) -> Result<Option<TextTemplateAttachment>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let Some((name, root_table, root)) = sqlx::query_as::<_, (String, String, i64)>(
        "SELECT template_name, input_table_name, root_table_definition_id FROM active_templates
         WHERE schema_id = $1 AND applied_template_version_id = $2 AND existing_tables IS NULL",
    ).bind(schema).bind(version).fetch_optional(&mut *tx).await.map_err(crate::error::database)?
    else { return Ok(None) };
    let lists = super::autogenerate::generated_lists(&mut tx, schema, version, root).await.map_err(super::repo::status)?;
    let saved = super::repo::resolve_attachment(&mut tx, schema, name, root_table, lists).await?;
    tx.commit().await.map_err(crate::error::database)?;
    Ok(Some(saved.tables))
}

async fn attach_existing(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    template: &TemplateVersion,
    tables: &TextTemplateAttachment,
    bindings: Vec<InvoiceTemplateFieldBinding>,
) -> Result<(), Status> {
    let scopes = match template.format {
        super::DocumentFormat::PlainText => attachment_scopes(&template.source_code)?,
        super::DocumentFormat::Typst => group_fields_by_scope(template.format.fields(&template.source_code)?)?,
    };
    if let Some((previous, root, name)) = sqlx::query_as::<_, (i64, i64, String)>(
        "SELECT applied_template_version_id, root_table_definition_id, input_table_name FROM active_templates
         WHERE schema_id = $1 AND template_id = $2 AND existing_tables IS NULL FOR UPDATE",
    ).bind(schema).bind(template.template_id).fetch_optional(&mut **tx).await.map_err(crate::error::database)? {
        // A creator may add fields to its family without changing ownership or
        // the table and parent link for any collection.
        let links = super::autogenerate::generated_lists(tx, schema, previous, root).await.map_err(super::repo::status)?;
        let submitted = super::repo::stored_lists(tx, schema, tables).await?;
        if tables.root_table != name || submitted.0.iter().any(|link| !links.iter().any(|saved| {
            saved.collection_path == link.collection_path && saved.link_column_id == link.link_column_id
        })) {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-974d13f37c62"));
        }
        let existing = sqlx::query_as::<_, (String, i32)>(
            "SELECT field_path, ordinal FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2",
        ).bind(schema).bind(previous).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
        let missing: Vec<_> = scopes.into_iter().flat_map(|scope| scope.fields)
            .filter(|field| !existing.iter().any(|(path, _)| path == field)).collect();
        let mut additions = validate_bindings(&missing, bindings, None)?;
        if additions.is_empty() || previous == template.version_id {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-974d13f37c62"));
        }
        let restored = copy_layout_bindings(tx, schema, previous, template, &[]).await?;
        let mut ordinal = existing.iter().map(|(_, ordinal)| *ordinal).max().unwrap_or(-1);
        for field in &mut additions {
            if restored.is_empty() {
                ordinal = ordinal.checked_add(1)
                    .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-defba8fc1a7d"))?;
                field.ordinal = ordinal;
            } else {
                field.ordinal = *restored.get(&field.field_path)
                    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-974d13f37c62"))?;
            }
        }
        group_fields_by_scope(existing.into_iter().map(|(path, _)| path).chain(missing.iter().cloned()).collect())?;
        // These columns were added separately. The original creation record stays intact.
        bind_existing_tables(tx, schema, template.version_id, group_fields_by_scope(missing)?, tables, &additions, false).await?;
        sqlx::query(
            "UPDATE active_templates SET applied_template_version_id = $3 WHERE schema_id = $1 AND template_id = $2",
        ).bind(schema).bind(template.template_id).bind(template.version_id)
            .execute(&mut **tx).await.map_err(crate::error::database)?;
        return Ok(());
    }
    if tables.lists.len() + 1 != scopes.len() {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-c490d938d980"));
    }
    let approved = if bindings.is_empty() {
        Vec::new()
    } else {
        let fields = scopes.iter().flat_map(|scope| scope.fields.iter().cloned()).collect::<Vec<_>>();
        validate_bindings(&fields, bindings, None)?
    };
    bind_tables(tx, schema, template, tables, scopes, &approved, false).await
}

async fn bind_tables(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    template: &TemplateVersion,
    tables: &TextTemplateAttachment,
    scopes: Vec<TableScope>,
    bindings: &[ApprovedBinding],
    created: bool,
) -> Result<(), Status> {
    let existing = super::repo::attachment(tx, schema, template.version_id).await?;
    if existing.as_ref().is_some_and(|saved| saved.root_table != tables.root_table || created) {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-974d13f37c62"));
    }
    let ids = if bindings.is_empty() && keep_bindings(tx, schema, template).await? {
        None
    } else {
        Some(bind_existing_tables(tx, schema, template.version_id, scopes, tables, bindings, created).await?)
    };
    if let Some(mut saved) = existing {
        // Keep choices used by drafts on earlier versions, even for
        // lists no longer shown. A new list can add its own link.
        for list in &tables.lists {
            if let Some(old) = saved.lists.iter().find(|old| old.collection_path == list.collection_path) {
                if old != list {
                    return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-974d13f37c62"));
                }
            } else {
                saved.lists.push(list.clone());
            }
        }
        let links = super::repo::stored_lists(tx, schema, &saved).await?;
        sqlx::query(
            "UPDATE active_templates SET applied_template_version_id = $3, existing_tables = $4
             WHERE schema_id = $1 AND template_id = $2",
        ).bind(schema).bind(template.template_id).bind(template.version_id).bind(links)
            .execute(&mut **tx).await.map_err(crate::error::database)?;
    } else if let Some(ids) = ids {
        let generated = if created { ids.values().copied().collect() } else { Vec::new() };
        super::repo::ensure_enabled_template(
            tx, schema, template.template_id, template.version_id, &template.template_name,
            &tables.root_table, ids[&None], (!created).then_some(tables), &generated,
        ).await?;
    }
    Ok(())
}

pub(super) async fn attach_profile_template(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    version: &super::DocumentTemplateVersionRow,
    tables: &TextTemplateAttachment,
) -> Result<(), Status> {
    let template = TemplateVersion {
        template_id: version.template_id,
        version_id: version.id,
        template_name: version.template_name.clone(),
        source_code: version.source_code.clone(),
        format: version.format,
    };
    attach_existing(tx, schema, &template, tables, Vec::new()).await
}

async fn detach(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    template: &TemplateVersion,
) -> Result<(), Status> {
    super::lifecycle::release_columns(tx, template.template_id, Some(schema)).await?;
    sqlx::query("SELECT set_config('kompress.removing_template', $1, true)")
        .bind(template.template_id.to_string()).execute(&mut **tx).await.map_err(crate::error::database)?;
    let removed = sqlx::query(
        "DELETE FROM active_templates WHERE schema_id = $1 AND template_id = $2 AND applied_template_version_id = $3",
    ).bind(schema).bind(template.template_id).bind(template.version_id)
        .execute(&mut **tx).await.map_err(crate::error::database)?;
    if removed.rows_affected() != 1 {
        return Err(crate::i18n::status(tonic::Code::Aborted, "server-974d13f37c62"));
    }
    // Issued editions own their source records and output independently.
    sqlx::query(
        "DELETE FROM doc_bindings b USING doc_versions v
         WHERE b.schema_id = $1 AND b.template_version_id = v.id AND v.template_id = $2",
    ).bind(schema).bind(template.template_id).execute(&mut **tx).await.map_err(crate::error::database)?;
    Ok(())
}

pub(super) async fn existing_parent_link(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    child: i64,
    parent: i64,
    list: &TextTemplateList,
) -> Result<String, Status> {
    sqlx::query_scalar(
        "SELECT c.physical_name FROM table_definition_links l
         JOIN table_definition_columns c ON c.id = l.column_id AND c.table_definition_id = l.source_table_id
         JOIN table_definitions t ON t.id = l.source_table_id
         WHERE l.source_table_id = $1 AND l.linked_table_id = $2 AND c.display_name = $3
           AND c.child_link_column_id IS NULL AND t.table_name = $4 AND NOT t.deleted",
    ).bind(child).bind(parent).bind(&list.parent_link).bind(&list.table_name)
        .fetch_optional(&mut **tx).await.map_err(crate::error::database)?
        .ok_or_else(|| crate::i18n::status_args(
            tonic::Code::InvalidArgument, "server-document-list-link",
            &[("list", list.collection_path.clone()), ("table", list.table_name.clone()), ("column", list.parent_link.clone())],
        ))
}

fn attachment_scopes(source: &str) -> Result<Vec<TableScope>, Status> {
    let outline = common::text_template::outline(source);
    if let Some(problem) = outline.problem {
        return Err(Status::invalid_argument(problem.error.to_string()));
    }
    let scopes = group_fields_by_scope(outline.fields)?;
    let lists = scopes.iter().filter_map(|scope| scope.collection_path.as_deref()).collect::<HashSet<_>>();
    for tag in outline.tags {
        if tag.kind == common::text_template::TagKind::Open && !lists.contains(tag.path.as_str()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-template-f975d462d6c3", &[("v0", tag.path)],
            ));
        }
    }
    Ok(scopes)
}

// Resolve both newly created and existing tables through the same catalog and parent links.
async fn bind_existing_tables(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: i64,
    version: i64,
    scopes: Vec<TableScope>,
    tables: &TextTemplateAttachment,
    bindings: &[ApprovedBinding],
    created: bool,
) -> Result<HashMap<Option<String>, i64>, Status> {
    use super::attached::Place;
    use super::repo::{PathStart, ResolvedTemplateBinding, SourceColumn, follow_shown, linked_path, persist_binding, shown_columns};
    use crate::catalog::shared::column_mapping::load_table_column_mappings;

    let mut ids = HashMap::new();
    let mut ordinal = 0;
    for scope in scopes {
        let list = scope.collection_path.as_ref().map(|path| {
            tables.lists.iter().find(|list| list.collection_path == *path)
                .ok_or_else(|| crate::i18n::status_args(
                    tonic::Code::InvalidArgument, "server-template-f975d462d6c3", &[("v0", path.clone())],
                ))
        }).transpose()?;
        let name = list.map_or(&tables.root_table, |list| &list.table_name);
        let place = if list.is_some() { Place::List } else { Place::Main };
        let table = super::attached::table_id(tx, schema, name, place).await?
            .ok_or_else(|| crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-document-input-table", &[("table", name.to_owned())],
            ))?;
        if let Some(list) = list {
            existing_parent_link(tx, table, ids[&scope.parent_collection_path], list).await?;
        }
        ids.insert(scope.collection_path, table);
        if !bindings.is_empty() {
            continue;
        }
        let columns = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(crate::error::database)?;
        // A live projected value is shorthand for its link and source column.
        // Follow that link so the source is authorized, reviewed and frozen too.
        let shown = shown_columns(tx, table).await?;
        for field in scope.fields {
            let parts = common::typst_contract::path_segments(&field)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            let start = parts.iter().rposition(|part| part.ends_with("[]")).map_or(0, |i| i + 1);
            let relative = &parts[start..];
            let invalid = || crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-document-input-field",
                &[("field", field.clone()), ("table", name.to_owned())],
            );
            if relative.len() < 2 || relative[0] != *name {
                return Err(invalid());
            }
            let column = columns.iter().find(|column| column.display_name == relative[1]).ok_or_else(invalid)?.id;
            let mut route = linked_path(tx, schema, &field, SourceColumn { table, column }, PathStart::BoundColumn).await?;
            if route.len() + 1 != relative.len() {
                return Err(invalid());
            }
            // A link stores only the number of a record. The paper needs a column of that record.
            let kind = sqlx::query_scalar::<_, String>("SELECT field_type FROM table_definition_columns WHERE id = $1")
                .bind(route[route.len() - 1].column).fetch_one(&mut **tx).await.map_err(crate::error::database)?;
            if matches!(FieldType::parse(&kind).map_err(crate::error::internal)?, FieldType::Link(_)) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument, "server-document-input-link", &[("field", field.clone())],
                ));
            }
            follow_shown(&mut route, &shown);
            let source = route.get(1);
            persist_binding(tx, &ResolvedTemplateBinding {
                schema_id: schema, version_id: version, field_path: &field, ordinal,
                table_id: table, column_id: route[0].column, module_role: None,
                source_table_id: source.map(|step| step.table),
                source_column_id: source.map(|step| step.column),
                later_column_ids: route.iter().skip(2).map(|step| step.column).collect(),
            }).await?;
            ordinal += 1;
        }
    }
    persist_approved_bindings(tx, schema, version, &ids, bindings, created).await?;
    Ok(ids)
}

#[derive(Debug)]
struct ApprovedBundle {
    tables: Vec<ApprovedTable>,
    bindings: Vec<ApprovedBinding>,
    owners: HashMap<String, String>,
}

#[derive(Debug)]
struct ApprovedTable {
    collection_path: Option<String>,
    parent_collection_path: Option<String>,
    table_name: String,
    definition: TableDefinitionRequest,
}

#[derive(Debug)]
struct ApprovedBinding {
    field_path: String,
    collection_path: Option<String>,
    column_name: Option<String>,
    module_role: Option<ModuleColumnRole>,
    source_table_name: Option<String>,
    source_column_name: Option<String>,
    ordinal: i32,
}

fn validate_admin_bundle(
    profile_name: &str,
    input_table_name: &str,
    contract: &[String],
    tables: Vec<InvoiceTemplateTableDefinition>,
    bindings: Vec<InvoiceTemplateFieldBinding>,
) -> Result<ApprovedBundle, Status> {
    if profile_name.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-57318ff7ee1f",
        ));
    }
    // A binding can supply the XML with a field the template does not show.
    let mut fields = contract.to_vec();
    for binding in &bindings {
        if !fields.contains(&binding.field_path) {
            fields.push(binding.field_path.clone());
        }
    }
    let scopes = group_fields_by_scope(fields)?;
    let expected_scopes = scopes
        .iter()
        .map(|scope| scope.collection_path.clone())
        .collect::<HashSet<_>>();
    let parent_by_scope = scopes
        .into_iter()
        .map(|scope| (scope.collection_path, scope.parent_collection_path))
        .collect::<HashMap<_, _>>();
    let mut approved_tables = Vec::with_capacity(tables.len());
    let mut definitions_by_scope = HashMap::new();
    for table in tables {
        let collection_path = normalize_collection_path(&table.collection_path)?;
        if !expected_scopes.contains(&collection_path) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f975d462d6c3",
                &[("v0", format!("{}", table.collection_path))],
            ));
        }
        let definition = table.definition.ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-1343e8f1b537",
                &[("v0", format!("{}", table.collection_path))],
            )
        })?;
        let definition = TableDefinitionRequest::try_from(definition)?;
        if definition.profile_name != profile_name {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-3551ff39f090",
                &[
                    ("v0", format!("{}", definition.table_name)),
                    ("v1", format!("{}", definition.profile_name)),
                    ("v2", format!("{}", profile_name)),
                ],
            ));
        }
        if definition.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f4f37525d3da",
            ));
        }
        if collection_path.is_none()
            && canonical_table_name(&definition.table_name)
                != canonical_table_name(input_table_name)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-672e57049d75",
                &[("v0", format!("{}", input_table_name))],
            ));
        }
        crate::capabilities::registry().validate_public_definition(&definition)?;
        if definitions_by_scope
            .insert(collection_path.clone(), definition.clone())
            .is_some()
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-65ae629c292f",
                &[("v0", format!("{}", table.collection_path))],
            ));
        }
        approved_tables.push(ApprovedTable {
            parent_collection_path: parent_by_scope.get(&collection_path).cloned().flatten(),
            table_name: definition.table_name.clone(),
            collection_path,
            definition,
        });
    }
    if definitions_by_scope.keys().cloned().collect::<HashSet<_>>() != expected_scopes {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-c490d938d980",
        ));
    }
    let mut table_names = HashSet::new();
    let mut owners = HashMap::new();
    for table in &approved_tables {
        if !table_names.insert(canonical_table_name(&table.table_name)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c8296470b292",
                &[("v0", format!("{}", table.table_name))],
            ));
        }
        if table.collection_path.is_some() {
            let parent = definitions_by_scope
                .get(&table.parent_collection_path)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-d717bf4b4486",
                        &[(
                            "v0",
                            format!(
                                "{}",
                                table.parent_collection_path.as_deref().unwrap_or("root")
                            ),
                        )],
                    )
                })?;
            let expected_link = FieldType::Link(parent.table_name.clone());
            let mut candidates = table.definition.columns.iter().filter(|column| {
                column.field_type == expected_link && column.required && column.linked_value.is_none()
            });
            let Some(owner) = candidates.next() else {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-a14840c4cbea",
                    &[
                        ("v0", format!("{}", table.table_name)),
                        ("v1", format!("{}", parent.table_name)),
                    ],
                ));
            };
            if candidates.next().is_some() {
                return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-7453f1de2747"));
            }
            owners.insert(table.table_name.clone(), owner.name.clone());
        }
    }

    let bindings = validate_bindings(contract, bindings, Some(&definitions_by_scope))?;
    Ok(ApprovedBundle { tables: approved_tables, bindings, owners })
}

fn validate_bindings(
    contract: &[String],
    bindings: Vec<InvoiceTemplateFieldBinding>,
    definitions: Option<&HashMap<Option<String>, TableDefinitionRequest>>,
) -> Result<Vec<ApprovedBinding>, Status> {
    let contract_set = contract.iter().cloned().collect::<HashSet<_>>();
    let mut submitted_paths = HashSet::new();
    let mut approved_bindings = Vec::with_capacity(bindings.len());
    for (ordinal, binding) in bindings.into_iter().enumerate() {
        if !submitted_paths.insert(binding.field_path.clone()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-2d11436e17cb",
                &[("v0", format!("{}", binding.field_path))],
            ));
        }
        let collection_path = normalize_collection_path(&binding.collection_path)?;
        let expected_scope = collection_paths(&binding.field_path)?.last().cloned();
        if collection_path != expected_scope {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f4f921757d01",
                &[
                    ("v0", format!("{}", binding.field_path)),
                    (
                        "v1",
                        format!("{}", expected_scope.as_deref().unwrap_or("root")),
                    ),
                    ("v2", format!("{}", binding.collection_path)),
                ],
            ));
        }
        if definitions.is_none() && !contract_set.contains(&binding.field_path) {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-c490d938d980"));
        }
        let definition = definitions.and_then(|tables| tables.get(&collection_path));
        let module_role = ModuleColumnRole::from_proto(binding.module_role)?;
        let column_name = binding.column_name.trim();
        let source_table_name = binding.source_table_name.trim();
        let source_column_name = binding.source_column_name.trim();
        if source_table_name.is_empty() != source_column_name.is_empty() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-5d8ae59dd8f1",
                &[("v0", format!("{}", binding.field_path))],
            ));
        }
        match module_role {
            Some(role) => {
                if !column_name.is_empty() {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-31b27070314b",
                        &[("v0", format!("{}", binding.field_path))],
                    ));
                }
                if !source_table_name.is_empty() {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-87d27901bbc4",
                        &[("v0", format!("{}", binding.field_path))],
                    ));
                }
                let role_definition = crate::capabilities::registry().column_role(role)?;
                if let Some(definition) = definition
                    && !definition.columns.iter().any(|column| {
                    column.field_type == role_definition.field_type
                }) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-bc882e7feb4e",
                        &[
                            ("v0", format!("{}", definition.table_name)),
                            (
                                "v1",
                                role_definition.field_type.to_string().to_ascii_uppercase(),
                            ),
                        ],
                    ));
                }
            }
            None => {
                if column_name.is_empty() {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-e5ce4b2ae798",
                        &[("v0", format!("{}", binding.field_path))],
                    ));
                }
                if let Some(definition) = definition
                    && !definition.columns.iter().any(|column| {
                    !crate::column_types::registry::column_type_catalog()
                        .iter()
                        .any(|spec| spec.compound && spec.describes(&column.field_type))
                        && canonical_alias(&column.name) == canonical_alias(column_name)
                }) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-7a3d1b996270",
                        &[
                            ("v0", format!("{}", column_name)),
                            ("v1", format!("{}", definition.table_name)),
                        ],
                    ));
                }
                // A linked value reads with its own mode: a COPIED link carries only COPIED values.
                if let Some(linked) = definition.into_iter().flat_map(|d| d.columns.iter())
                    .find(|column| canonical_alias(&column.name) == canonical_alias(column_name))
                    .and_then(|column| column.linked_value.as_ref())
                    .filter(|linked| linked.mode != common::proto::kompress::table_definition::LinkMode::Copied as i32)
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-input-requires-copied",
                        &[("input", column_name.to_string()), ("link", linked.link_column.clone())],
                    ));
                }
                if let Some(definition) = definition && !source_table_name.is_empty() {
                    let expected_link = FieldType::Link(source_table_name.to_string());
                    let source_link = definition.columns.iter().find(|column| {
                        canonical_alias(&column.name) == canonical_alias(column_name)
                    });
                    if !source_link.is_some_and(|column| {
                        column.field_type == expected_link
                    }) {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-b46a209a2164",
                            &[
                                ("v0", format!("{}", binding.field_path)),
                                ("v1", format!("{}", source_table_name)),
                            ],
                        ));
                    }
                }
            }
        }
        approved_bindings.push(ApprovedBinding {
            field_path: binding.field_path,
            collection_path,
            column_name: module_role.is_none().then(|| column_name.to_string()),
            module_role,
            source_table_name: (!source_table_name.is_empty())
                .then(|| source_table_name.to_string()),
            source_column_name: (!source_column_name.is_empty())
                .then(|| source_column_name.to_string()),
            ordinal: i32::try_from(ordinal).map_err(|_| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-defba8fc1a7d")
            })?,
        });
    }
    let mut missing = contract_set
        .difference(&submitted_paths)
        .cloned()
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        missing.sort();
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-c93f54fb6d7f",
            &[("v0", format!("{}", missing.join(", ")))],
        ));
    }
    Ok(approved_bindings)
}

fn normalize_collection_path(path: &str) -> Result<Option<String>, Status> {
    let path = path.trim();
    if path.is_empty() {
        return Ok(None);
    }
    if !path.ends_with("[]") || collection_paths(path)?.last().map(String::as_str) != Some(path) {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-1d292343eebd",
            &[("v0", format!("{}", path))],
        ));
    }
    Ok(Some(path.to_string()))
}

fn scope_depth(scope: &Option<String>) -> usize {
    scope
        .as_deref()
        .map_or(0, |scope| scope.matches("[]").count())
}

async fn persist_approved_bindings(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_id: i64,
    template_version_id: i64,
    tables: &HashMap<Option<String>, i64>,
    bindings: &[ApprovedBinding],
    created: bool,
) -> Result<(), Status> {
    use super::repo::{PathStart, SourceColumn, follow_shown, linked_path, shown_columns};
    let mut projections = HashMap::new();
    for binding in bindings {
        let table = *tables.get(&binding.collection_path)
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-c490d938d980"))?;
        let missing = || crate::i18n::status_args(
            tonic::Code::InvalidArgument, "server-document-mapping-changed",
            &[("fields", binding.field_path.clone())],
        );
        let column = if let Some(role) = binding.module_role {
            let physical = crate::capabilities::registry().resolve_column_role(tx, table, role).await?;
            sqlx::query_scalar::<_, i64>(
                "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
            ).bind(table).bind(physical).fetch_optional(&mut **tx).await.map_err(crate::error::database)?
        } else {
            let name = binding.column_name.as_deref().ok_or_else(missing)?;
            sqlx::query_scalar::<_, i64>(
                "SELECT id FROM table_definition_columns
                 WHERE table_definition_id = $1 AND child_link_column_id IS NULL AND canonical_display_name = $2",
            ).bind(table).bind(canonical_alias(name)).fetch_optional(&mut **tx).await.map_err(crate::error::database)?
        }.ok_or_else(missing)?;
        let mut route = vec![SourceColumn { table, column }];
        if let (Some(target), Some(name)) = (&binding.source_table_name, &binding.source_column_name) {
            let (target_table, target_column) = sqlx::query_as::<_, (i64, i64)>(
                "SELECT t.id, c.id FROM table_definition_links l
                 JOIN table_definitions t ON t.id = l.linked_table_id
                 JOIN table_definition_columns c ON c.table_definition_id = t.id
                 WHERE l.column_id = $1 AND l.source_table_id = $2 AND NOT t.deleted
                   AND (t.schema_id = $3 OR t.is_global) AND t.canonical_table_name = $4
                   AND c.canonical_display_name = $5 AND c.child_link_column_id IS NULL",
            ).bind(column).bind(table).bind(schema_id).bind(canonical_table_name(target)).bind(canonical_alias(name))
                .fetch_optional(&mut **tx).await.map_err(crate::error::database)?
                .ok_or_else(|| crate::i18n::status_args(
                    tonic::Code::InvalidArgument, "server-template-88cb172e1f43",
                    &[("v0", target.clone()), ("v1", name.clone())],
                ))?;
            route.extend(linked_path(
                tx, schema_id, &binding.field_path,
                SourceColumn { table: target_table, column: target_column }, PathStart::ExplicitMapping,
            ).await?);
        }
        let last = route.last().ok_or_else(missing)?;
        let kind = sqlx::query_scalar::<_, String>("SELECT field_type FROM table_definition_columns WHERE id = $1")
            .bind(last.column).fetch_one(&mut **tx).await.map_err(crate::error::database)?;
        if matches!(FieldType::parse(&kind).map_err(crate::error::internal)?, FieldType::Link(_)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-document-input-link", &[("field", binding.field_path.clone())],
            ));
        }
        if let std::collections::hash_map::Entry::Vacant(slot) = projections.entry(table) {
            slot.insert(shown_columns(tx, table).await?);
        }
        follow_shown(&mut route, &projections[&table]);
        let source = route.get(1);
        super::repo::store_template_binding(
            tx,
            super::repo::ResolvedTemplateBinding {
                schema_id,
                version_id: template_version_id,
                field_path: &binding.field_path,
                ordinal: binding.ordinal,
                table_id: table,
                column_id: route[0].column,
                source_table_id: source.map(|step| step.table),
                source_column_id: source.map(|step| step.column),
                later_column_ids: route.iter().skip(2).map(|step| step.column).collect(),
                module_role: binding.module_role,
            },
            !created,
        ).await?;
    }
    Ok(())
}

#[derive(sqlx::FromRow)]
struct TemplateVersion {
    template_id: i64,
    version_id: i64,
    template_name: String,
    source_code: String,
    format: super::DocumentFormat,
}

// Local designs enter this administrative path only to detach a used design.
// An unused design must go through reviewed removal so it never becomes orphaned.
async fn load_applicable_template(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    template_name: &str,
    template_version_id: i64,
    detach_profile: Option<&str>,
) -> Result<TemplateVersion, Status> {
    sqlx::query_as::<_, TemplateVersion>(
        r#"SELECT template.id AS template_id, version_row.id AS version_id, template.template_name,
                  version_row.source_code, template.format
           FROM doc_templates template
           JOIN doc_versions version_row
             ON version_row.template_id = template.id
           WHERE template.canonical_template_name = lower(btrim($1))
             AND version_row.id = $2
             AND (template.schema_id = doc_library_schema_id() OR (
                 template.schema_id = (SELECT id FROM schemas WHERE name = $3)
                 AND EXISTS (SELECT 1 FROM doc_template_releases WHERE template_id = template.id)
             ))"#,
    )
    .bind(template_name)
    .bind(template_version_id)
    .bind(detach_profile)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load document template: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-1cabc4c686d0",
            &[
                ("v0", format!("{}", template_name)),
                ("v1", format!("{}", template_version_id)),
            ],
        )
    })
}

async fn register_collections(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_name: &str,
    root_table_name: &str,
    owners: &HashMap<String, String>,
) -> Result<(), Status> {
    // Permission grants follow the family root. Record ownership follows
    // each collection's immediate parent, including nested collections.
    let children = sqlx::query_as::<_, (i64, String)>(
        r#"
        UPDATE table_definitions child
        SET root_table_definition_id = root.id
        FROM table_definitions root
        JOIN schemas schema ON schema.id = root.schema_id
        WHERE root.deleted = FALSE
          AND schema.name = $1
          AND root.table_name = $2
          AND child.schema_id = root.schema_id
          AND NOT child.deleted
          AND child.table_name = ANY($3::text[])
        RETURNING child.id, child.table_name
        "#,
    )
    .bind(profile_name)
    .bind(root_table_name)
    .bind(owners.keys().cloned().collect::<Vec<_>>())
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to record table family: {error}")))?;

    if children.len() != owners.len() {
        return Err(crate::error::internal(
            "Failed to record the generated table family completely",
        ));
    }
    for (child, name) in children {
        crate::table_definition::lifecycle_policy::restore_lifecycle_policy_in_tx(
            tx,
            child,
            &common::lifecycle_policy::TableLifecyclePolicy {
                owner_link_column: Some(owners[&name].clone()),
                ..Default::default()
            },
        ).await?;
    }
    Ok(())
}

#[derive(Debug)]
pub(super) struct TableScope {
    collection_path: Option<String>,
    parent_collection_path: Option<String>,
    fields: Vec<String>,
}

#[derive(Clone, Copy, PartialEq)]
enum PathNode {
    Object,
    Collection,
    Field,
}

/// A field no template shows is never checked by rendering, so two paths
/// writing to the same place in the document data are rejected here.
fn reject_overlap(nodes: &mut HashMap<Vec<String>, PathNode>, path: &str) -> Result<(), Status> {
    let segments = common::typst_contract::path_segments(path)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let mut key = Vec::with_capacity(segments.len());
    for (index, segment) in segments.iter().enumerate() {
        let node = if index + 1 == segments.len() {
            PathNode::Field
        } else if segment.ends_with("[]") {
            PathNode::Collection
        } else {
            PathNode::Object
        };
        key.push(segment.trim_end_matches("[]").to_string());
        if nodes.insert(key.clone(), node)
            .is_some_and(|previous| previous != node || node == PathNode::Field)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-document-field-path-overlap",
                &[("field", path.to_string())],
            ));
        }
    }
    Ok(())
}

pub(super) fn group_fields_by_scope(fields: Vec<String>) -> Result<Vec<TableScope>, Status> {
    let mut scopes = vec![TableScope {
        collection_path: None,
        parent_collection_path: None,
        fields: Vec::new(),
    }];
    let mut scope_indexes = HashMap::from([(None, 0_usize)]);
    let mut paths = HashSet::new();
    let mut nodes = HashMap::new();
    for path in fields {
        if path.trim().is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-11a31deb07e6",
            ));
        }
        if !paths.insert(path.clone()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-879cdca373b7",
                &[("v0", format!("{}", path))],
            ));
        }
        if path.ends_with("[]") {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-147750973a39",
                &[("v0", format!("{}", path))],
            ));
        }
        let collection_paths = collection_paths(&path)?;
        reject_overlap(&mut nodes, &path)?;
        let mut parent_collection_path = None;
        for collection_path in &collection_paths {
            let key = Some(collection_path.clone());
            if !scope_indexes.contains_key(&key) {
                let index = scopes.len();
                scopes.push(TableScope {
                    collection_path: key.clone(),
                    parent_collection_path: parent_collection_path.clone(),
                    fields: Vec::new(),
                });
                scope_indexes.insert(key, index);
            }
            parent_collection_path = Some(collection_path.clone());
        }
        let scope_key = collection_paths.last().cloned();
        let index = *scope_indexes.get(&scope_key).expect("field scope");
        scopes[index].fields.push(path);
    }
    Ok(scopes)
}

fn collection_paths(path: &str) -> Result<Vec<String>, Status> {
    common::typst_contract::collection_paths(path)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::{ModuleColumnRole, validate_admin_bundle};
    use common::field_type::{AccountingField, FieldType};
    use common::proto::kompress::table_definition::{
        ColumnDefinition, GeneratedColumnAlias, InvoiceTemplateFieldBinding,
        InvoiceTemplateTableDefinition, MoneyRounding, PostTableDefinitionRequest,
    };
    fn column(name: &str, field_type: FieldType) -> ColumnDefinition {
        ColumnDefinition {
            link_mode: 0,
            name: name.to_string(),
            field_type: field_type.to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            currency: if field_type == FieldType::Accounting(AccountingField::Accounting) {
                "EUR".to_string()
            } else {
                String::new()
            },
            required: false,
            unique: false,
            boolean_ledger: 0,
            link_conditions: Vec::new(),
            linked_value: None,
            row_currency: None,
            ledger_postings: Vec::new(),
            child_reference: None,
            accounting: None,
            exchange_rate: None,
        }
    }

    fn table(
        scope: &str,
        table_name: &str,
        columns: Vec<ColumnDefinition>,
    ) -> InvoiceTemplateTableDefinition {
        let generated_aliases = columns
            .iter()
            .any(|column| {
                crate::table_definition::models::ColumnDeclaration::from_request(column.clone())
                    .unwrap()
                    .field_type == FieldType::Accounting(AccountingField::Accounting)
            })
            .then(|| GeneratedColumnAlias {
                generated_name: "debit".to_string(),
                alias: "Má dať".to_string(),
            })
            .into_iter()
            .collect();
        InvoiceTemplateTableDefinition {
            collection_path: scope.to_string(),
            definition: Some(PostTableDefinitionRequest {
                profile_name: "sales".to_string(),
                table_name: table_name.to_string(),
                columns,
                unique_groups: Vec::new(),
                indexes: Vec::new(),
                accounting_currency: "EUR".to_string(),
                rate_source_id: "ecb".to_string(),
                foreign_currencies: Vec::new(),
                global: false,
                row_display_columns: Vec::new(),
                generated_aliases,
            }),
        }
    }

    fn regular(path: &str, scope: &str, column: &str) -> InvoiceTemplateFieldBinding {
        InvoiceTemplateFieldBinding {
            field_path: path.to_string(),
            collection_path: scope.to_string(),
            column_name: column.to_string(),
            module_role: None,
            source_table_name: String::new(),
            source_column_name: String::new(),
        }
    }

    fn accounting(path: &str, role: &str) -> InvoiceTemplateFieldBinding {
        InvoiceTemplateFieldBinding {
            field_path: path.to_string(),
            collection_path: String::new(),
            column_name: String::new(),
            module_role: Some(common::proto::kompress::table_definition::ModuleColumnRole {
                module_id: "accounting".into(),
                name: role.into(),
            }),
            source_table_name: String::new(),
            source_column_name: String::new(),
        }
    }

    #[test]
    fn admin_types_and_shuffled_module_roles_are_accepted_without_positional_matching() {
        let contract = vec![
            "footer.credit".to_string(),
            "header.number".to_string(),
            "posting.account".to_string(),
            "description".to_string(),
            "dates.tax_point".to_string(),
            "summary.debit".to_string(),
        ];
        let result = validate_admin_bundle(
            "sales",
            "invoice",
            &contract,
            vec![table(
                "",
                "invoice",
                vec![
                    column("invoice_number", FieldType::BigInt),
                    column("accounting", FieldType::Accounting(AccountingField::Accounting)),
                ],
            )],
            vec![
                accounting("posting.account", "account"),
                accounting("footer.credit", "credit"),
                regular("header.number", "", "invoice_number"),
                accounting("summary.debit", "debit"),
                accounting("description", "name"),
                accounting("dates.tax_point", "tax_point_date"),
            ],
        )
        .unwrap();

        assert_eq!(result.bindings.len(), contract.len());
        assert_eq!(
            result.tables[0].definition.columns[0].field_type,
            FieldType::BigInt
        );
        assert_eq!(
            result.bindings[0].module_role,
            Some(ModuleColumnRole::new("accounting", "account").unwrap())
        );
        assert_eq!(
            result.bindings[1].module_role,
            Some(ModuleColumnRole::new("accounting", "credit").unwrap())
        );
        assert_eq!(
            result.bindings[2].column_name.as_deref(),
            Some("invoice_number")
        );
    }

    #[test]
    fn every_typst_path_must_be_bound_exactly_once() {
        let error = validate_admin_bundle(
            "sales",
            "invoice",
            &["number".to_string(), "issued_at".to_string()],
            vec![table("", "invoice", vec![column("number", FieldType::Text)])],
            vec![regular("number", "", "number")],
        )
        .unwrap_err();

        assert!(error.message().contains("missing: issued_at"));
    }

    #[test]
    fn bindings_can_carry_fields_and_collections_the_template_does_not_show() {
        let validate = |extra: Vec<InvoiceTemplateFieldBinding>, tables| {
            let mut bindings = vec![regular("number", "", "number")];
            bindings.extend(extra);
            validate_admin_bundle("sales", "invoice", &["number".to_string()], tables, bindings)
        };
        let root = || table("", "invoice", vec![column("number", FieldType::Text), column("note", FieldType::Text)]);
        let items = || table("items[]", "invoice_items", vec![
            ColumnDefinition { required: true, ..column("Owner", FieldType::Link("invoice".into())) },
            column("quantity", FieldType::Int),
        ]);
        let quantity = || regular("items[].quantity", "items[]", "quantity");
        let approved = validate(vec![regular("note", "", "note"), quantity()], vec![root(), items()]).unwrap();
        assert_eq!(
            approved.bindings.iter().map(|binding| binding.field_path.as_str()).collect::<Vec<_>>(),
            ["number", "note", "items[].quantity"]
        );
        assert_eq!(approved.owners.get("invoice_items").map(String::as_str), Some("Owner"));

        let key = |error: tonic::Status| error.metadata().get("kompress-message-key").unwrap().to_str().unwrap().to_owned();
        assert_eq!(key(validate(vec![quantity()], vec![root()]).unwrap_err()), "server-c490d938d980");
        assert_eq!(key(validate(vec![], vec![root(), items()]).unwrap_err()), "server-template-f975d462d6c3");
        let note = || regular("note", "", "note");
        assert_eq!(key(validate(vec![note(), note()], vec![root()]).unwrap_err()), "server-template-2d11436e17cb");
        for path in ["number.text", "\"number\""] {
            assert_eq!(
                key(validate(vec![regular(path, "", "note")], vec![root()]).unwrap_err()),
                "server-document-field-path-overlap"
            );
        }
        let scalar = regular("items", "", "note");
        assert_eq!(
            key(validate(vec![scalar, quantity()], vec![root(), items()]).unwrap_err()),
            "server-document-field-path-overlap"
        );
        assert!(validate(vec![regular("note[", "", "note")], vec![root()]).is_err());
    }

    #[test]
    fn module_roles_require_accounting_definitions_and_exclusive_bindings() {
        for role in ["name", "tax_point_date", "account", "debit", "credit"] {
            let validate = |columns, binding| {
                validate_admin_bundle(
                    "sales",
                    "invoice",
                    &["value".to_string()],
                    vec![table("", "invoice", columns)],
                    vec![binding],
                )
            };
            let binding = accounting("value", role);
            let approved =
                validate(vec![column("accounting", FieldType::Accounting(AccountingField::Accounting))], binding.clone()).unwrap();
            assert_eq!(
                approved.bindings[0].module_role,
                Some(ModuleColumnRole::new("accounting", role).unwrap())
            );
            assert!(approved.bindings[0].column_name.is_none());

            for columns in [
                vec![column(role, FieldType::Text)],
                vec![column("accounting", FieldType::Text)],
                vec![column("account", FieldType::Accounting(AccountingField::Account))],
            ] {
                assert_eq!(
                    validate(columns, binding.clone()).unwrap_err().code(),
                    tonic::Code::InvalidArgument
                );
            }
            let mut direct = binding.clone();
            direct.column_name = role.into();
            assert_eq!(
                validate(vec![column("accounting", FieldType::Accounting(AccountingField::Accounting))], direct)
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
            let mut linked = binding;
            linked.source_table_name = "customers".into();
            linked.source_column_name = "name".into();
            assert_eq!(
                validate(vec![column("accounting", FieldType::Accounting(AccountingField::Accounting))], linked)
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn linked_source_fields_require_and_preserve_the_declared_link_target() {
        let mut binding = regular("customer.name", "", "customer");
        binding.source_table_name = "customers".to_string();
        binding.source_column_name = "name".to_string();
        let mut customer = column("customer", FieldType::Link("customers".to_string()));
        customer.link_mode = common::proto::kompress::table_definition::LinkMode::Copied as i32;
        let result = validate_admin_bundle(
            "sales",
            "invoice",
            &["customer.name".to_string()],
            vec![table(
                "",
                "invoice",
                vec![customer],
            )],
            vec![binding],
        )
        .unwrap();

        assert_eq!(result.bindings[0].column_name.as_deref(), Some("customer"));
        assert_eq!(
            result.bindings[0].source_table_name.as_deref(),
            Some("customers")
        );
        assert_eq!(
            result.bindings[0].source_column_name.as_deref(),
            Some("name")
        );
    }

    #[test]
    fn repeated_scope_requires_its_own_table_and_parent_link() {
        let error = validate_admin_bundle(
            "sales",
            "invoice",
            &["number".to_string(), "items[].quantity".to_string()],
            vec![
                table("", "invoice", vec![column("number", FieldType::Text)]),
                table("items[]", "invoice_items", vec![column("quantity", FieldType::Int)]),
            ],
            vec![
                regular("number", "", "number"),
                regular("items[].quantity", "items[]", "quantity"),
            ],
        )
        .unwrap_err();

        assert!(
            error
                .message()
                .contains("required link to parent table 'invoice'")
        );
    }

    #[test]
    fn two_required_links_to_the_same_parent_do_not_choose_an_owner_by_order() {
        let parent = |name| ColumnDefinition {
            required: true,
            ..column(name, FieldType::Link("invoice".into()))
        };
        let error = validate_admin_bundle(
            "sales",
            "invoice",
            &["number".into(), "items[].quantity".into()],
            vec![
                table("", "invoice", vec![column("number", FieldType::Text)]),
                table("items[]", "invoice_items", vec![
                    parent("First"), parent("Second"), column("quantity", FieldType::Int),
                ]),
            ],
            vec![regular("number", "", "number"), regular("items[].quantity", "items[]", "quantity")],
        ).unwrap_err();
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-7453f1de2747");
    }
}

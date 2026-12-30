//! What the XML module does, independent of transport. Other modules (the
//! document exchange) call these directly.

use common::field_type::FieldType;
use crate::table_definition::models::{ColumnDeclaration, TableDefinitionRequest};
use common::proto::kompress::xml as api;
use sqlx::{PgConnection, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::Status;

use super::data::{self, Writer};
pub(crate) use super::data::load_headers;
use super::imports::{self, Kept, Outcome};
use super::infer::{Inferred, infer};
use super::path::Path;
use super::read::{Misfits, extract, parse};
use super::storage::{self, Catalog};
pub(crate) use super::mapping::Mapping;
pub(crate) use super::template::{Element, Template, Value};
pub(crate) use super::write::{Record, render};
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::table_definition::operations::post_table_definition::{
    execute_table_definition, prepare_table_definition,
};
use crate::tables_data::{operations::live_results, write_transaction};

/// The profile's schema id, if the XML module is enabled for it.
pub(crate) async fn require_enabled(
    connection: &mut PgConnection,
    profile: &str,
) -> Result<i64, Status> {
    let schema_id =
        crate::catalog::shared::table_resolution::require_data_scope(&mut *connection, profile)
            .await?;
    let modules = crate::capabilities::for_profile_on(&mut *connection, profile).await?;
    if !modules.contains(super::ID) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-73a793f299e9",
            &[("v0", super::ID.to_string())],
        ));
    }
    Ok(schema_id)
}

#[cfg(test)]
pub(crate) async fn put_mapping(
    db: &DatabaseContext,
    proto: api::XmlMapping,
) -> Result<api::XmlMapping, Status> {
    Ok(put_definition(db, proto, &[], None).await?.mapping.unwrap())
}

pub(super) async fn put_definition(
    db: &DatabaseContext,
    proto: api::XmlMapping,
    rules: &[api::XmlLinkRule],
    role: Option<&str>,
) -> Result<api::XmlMappingDefinition, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &proto.profile_name).await?;
    let mut catalog = Catalog::new(schema_id);
    let (mapping, _) = storage::resolve_definition(&mut tx, &mut catalog, &proto, rules).await?;
    if let Some(role) = role {
        super::links::authorize(&mut tx, role, &mapping.rules).await?;
    }
    storage::save(&mut tx, schema_id, &mapping).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(mapping.definition(&proto.profile_name))
}

/// Adds a mapping in the caller's transaction unless the profile has one by
/// its name already. For modules that ship their own mappings.
pub(crate) async fn add_mapping_on(
    connection: &mut PgConnection,
    proto: &api::XmlMapping,
) -> Result<(), Status> {
    let schema_id = require_enabled(&mut *connection, &proto.profile_name).await?;
    if storage::exists(&mut *connection, schema_id, &proto.name).await? {
        return Ok(());
    }
    let mut catalog = Catalog::new(schema_id);
    let (mapping, _) = storage::resolve(&mut *connection, &mut catalog, proto).await?;
    storage::save(&mut *connection, schema_id, &mapping).await
}

#[cfg(test)]
pub(crate) async fn get_mapping(
    db: &DatabaseContext,
    profile: &str,
    name: &str,
) -> Result<api::XmlMapping, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let (mapping, _) = storage::load(&mut tx, &mut Catalog::new(schema_id), name).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(mapping.to_proto(profile))
}

pub(crate) async fn list_mappings(
    db: &DatabaseContext,
    profile: &str,
) -> Result<Vec<api::XmlMappingSummary>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let mappings = storage::list(&mut tx, schema_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(mappings)
}

pub(crate) async fn delete_mapping(
    db: &DatabaseContext,
    profile: &str,
    name: &str,
) -> Result<(), Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    storage::delete(&mut tx, schema_id, name).await?;
    tx.commit().await.map_err(crate::error::internal)
}

/// A mapping compiled for use. Authorize against its
/// [`read_tables`](Template::read_tables) or
/// [`write_tables`](Template::write_tables), then run that same template.
pub(crate) async fn template(
    db: &DatabaseContext,
    profile: &str,
    name: &str,
) -> Result<Template, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let (_, template) = mapping_on(&mut tx, schema_id, name).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(template)
}

pub(crate) async fn mapping_on(
    connection: &mut PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<(Mapping, Template), Status> {
    storage::load(connection, &mut Catalog::new(schema_id), name).await
}

/// A frozen record already has its values. Use the resolved mapping for
/// the same column-level diagnostics as a live export, without a row read.
pub(crate) fn render_snapshot(
    mapping: &Mapping, template: &Template, record: &Record,
) -> Result<String, Status> {
    use super::mapping::Source;
    if let Some((table, physical, character)) = super::write::unwritable(template, record) {
        let column = mapping.nodes.iter().find_map(|node| match &node.source {
            Source::Column { column, .. } | Source::Linked { column, .. }
                if column.table_id == table && column.physical == physical => Some(&column.name),
            _ => None,
        }).ok_or_else(|| crate::error::internal("Missing XML source column"))?;
        return Err(super::write::invalid_character(column, character));
    }
    render(template, record)
}

/// Renders one record through a mapping, on the caller's connection.
pub(crate) async fn export_on(
    connection: &mut PgConnection,
    schema_id: i64,
    mapping: &str,
    record_id: i64,
) -> Result<String, Status> {
    Ok(export_record_on(connection, schema_id, mapping, record_id)
        .await?
        .0)
}

/// Renders one record and names the table it came from (by id).
pub(crate) async fn export_record_on(
    connection: &mut PgConnection,
    schema_id: i64,
    mapping: &str,
    record_id: i64,
) -> Result<(String, i64), Status> {
    let (_, template) = mapping_on(connection, schema_id, mapping).await?;
    let exported = export_template_on(connection, schema_id, &template, record_id).await?;
    Ok((exported.xml, exported.table_id))
}

pub(crate) struct ExportedRecord {
    pub xml: String,
    pub table_id: i64,
    pub linked_repeats: std::collections::BTreeSet<(i64, Option<i64>)>,
}

/// [`export_record_on`] through a template the caller already compiled and
/// authorized, so what was authorized is exactly what is exported. The
/// template must be one of `schema_id`'s mappings.
pub(crate) async fn export_template_on(
    connection: &mut PgConnection,
    schema_id: i64,
    template: &Template,
    record_id: i64,
) -> Result<ExportedRecord, Status> {
    exported(template, load_template_on(connection, schema_id, template, record_id).await?)
}

/// What [`export_template_on`] renders, for a module that completes values first.
pub(crate) async fn load_template_on(
    connection: &mut PgConnection,
    schema_id: i64,
    template: &Template,
    record_id: i64,
) -> Result<data::LoadedRecord, Status> {
    let table_id = template.scopes[0].table_id;
    let owner = crate::catalog::repo::tables::schema_id_by_id(&mut *connection, table_id)
        .await
        .map_err(crate::error::internal)?;
    if owner != Some(schema_id) {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-c84d1f7a2b63",
            &[("v0", template.name.clone())],
        ));
    }
    data::load_record(connection, template, record_id).await
}

pub(crate) fn exported(template: &Template, loaded: data::LoadedRecord) -> Result<ExportedRecord, Status> {
    Ok(ExportedRecord {
        xml: render(template, &loaded.record)?,
        table_id: template.scopes[0].table_id,
        linked_repeats: loaded.linked_repeats,
    })
}

pub(crate) async fn export(
    db: &DatabaseContext,
    profile: &str,
    template: &Template,
    record_id: i64,
) -> Result<String, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    require_enabled(&mut tx, profile).await?;
    let exported = exported(template, data::load_record(&mut tx, template, record_id).await?)?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(exported.xml)
}

fn imported(template: &Template, inserted: &data::Inserted) -> api::ImportedXmlRecord {
    api::ImportedXmlRecord {
        record_id: inserted.record_id,
        tables: inserted
            .ids
            .iter()
            .map(|(scope, ids)| api::ImportedXmlTable {
                table_name: template.scopes[*scope].table_name.clone(),
                inserted_ids: ids.clone(),
            })
            .collect(),
    }
}

/// Keeps the document and imports what of it fits the template. A document
/// that does not fit is no error: it is kept, and the response says what
/// was left out or why nothing was imported. Only the server failing is.
pub(crate) async fn import(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    profile: &str,
    template: &Template,
    xml: &str,
) -> Result<api::ImportXmlResponse, Status> {
    let (import, pending) = write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let schema_id = require_enabled(&mut tx, profile).await?;
        let kept = import_kept_on(db, &mut tx, indexer, writer, profile, template, xml).await?;
        let import = imports::get(&mut tx, schema_id, kept.import_id).await?.into_proto();
        write_transaction::commit(tx, Some(writer.actor)).await?;
        Ok((import, kept.pending))
    })
    .await?;
    let record = pending.map(|pending| {
        pending.notify(indexer, profile);
        imported(template, &pending.inserted)
    });
    Ok(api::ImportXmlResponse {
        import: Some(import),
        record,
    })
}

/// A document kept in the import history, with its rows when it was
/// imported.
pub(crate) struct KeptImport {
    pub import_id: i64,
    /// Why nothing was imported.
    pub error: String,
    pub pending: Option<PendingImport>,
}

/// [`import`] on the caller's transaction, so the document, its rows and
/// whatever else the caller writes commit together.
pub(crate) async fn import_kept_on(
    db: &DatabaseContext,
    tx: &mut Transaction<'static, Postgres>,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    profile: &str,
    template: &Template,
    xml: &str,
) -> Result<KeptImport, Status> {
    let schema_id = require_enabled(&mut *tx, profile).await?;
    let attempt = match parse(xml).and_then(|document| extract(template, &document)) {
        Ok(extracted) => {
            // A rejected insert leaves the transaction usable for keeping
            // the document.
            savepoint(&mut *tx, "SAVEPOINT xml_import").await?;
            let inserted = data::insert_record(
                db,
                &mut *tx,
                indexer,
                writer,
                profile,
                template,
                &extracted.record,
            )
            .await;
            // Results that read the new rows are calculated here, so one that
            // refuses them rejects the document and the document is still kept.
            let inserted = match inserted {
                Ok(inserted) => live_results::settle(&mut *tx, writer.user())
                    .await
                    .map(|()| inserted),
                rejected => rejected,
            };
            match inserted {
                Ok(inserted) => {
                    savepoint(&mut *tx, "RELEASE SAVEPOINT xml_import").await?;
                    Ok((inserted, extracted.misfits))
                }
                Err(status) if rejects_document(&status) => {
                    savepoint(&mut *tx, "ROLLBACK TO SAVEPOINT xml_import").await?;
                    Err(status)
                }
                Err(status) => return Err(status),
            }
        }
        Err(status) => Err(status),
    };
    let no_misfits = Misfits::default();
    let (outcome, record_id, misfits, error) = match &attempt {
        Ok((inserted, misfits)) => (Outcome::of(misfits), Some(inserted.record_id), misfits, ""),
        Err(status) => (Outcome::Rejected, None, &no_misfits, status.message()),
    };
    let import_id = imports::keep(
        &mut *tx,
        Kept {
            schema_id,
            table_id: template.scopes[0].table_id,
            mapping_name: &template.name,
            outcome,
            record_id,
            misfits,
            unfilled_links: attempt.as_ref().map_or(&[], |(rows, _)| rows.unfilled_links.as_slice()),
            error,
            xml,
            imported_by: writer.actor,
        },
    )
    .await?;
    let error = error.to_string();
    Ok(KeptImport {
        import_id,
        error,
        pending: attempt.ok().map(|(inserted, _)| PendingImport {
            template: template.clone(),
            inserted,
        }),
    })
}

/// Whether an insert failed over what the document holds, rather than the
/// server failing.
fn rejects_document(status: &Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::InvalidArgument
            | tonic::Code::FailedPrecondition
            | tonic::Code::NotFound
            | tonic::Code::AlreadyExists
            | tonic::Code::OutOfRange
    )
}

async fn savepoint(connection: &mut PgConnection, statement: &'static str) -> Result<(), Status> {
    sqlx::query(statement)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(())
}

/// The table a kept document was imported into, to authorize against.
pub(crate) async fn import_table_name(
    db: &DatabaseContext,
    profile: &str,
    id: i64,
) -> Result<String, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let import = imports::get(&mut tx, schema_id, id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(import.import.table_name)
}

const IMPORT_PAGE: i64 = 50;
const IMPORT_PAGE_MAX: i64 = 200;

pub(crate) async fn list_imports(
    db: &DatabaseContext,
    request: &api::ListXmlImportsRequest,
    role: &str,
) -> Result<api::ListXmlImportsResponse, Status> {
    let limit = match i64::from(request.page_size) {
        size if size <= 0 => IMPORT_PAGE,
        size => size.min(IMPORT_PAGE_MAX),
    };
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &request.profile_name).await?;
    let table_id = Catalog::new(schema_id)
        .table_by_name(&mut tx, &request.table_name)
        .await?
        .table
        .id;
    let before = (request.before_id > 0).then_some(request.before_id);
    let mut imports =
        imports::page(&mut tx, table_id, request.needs_revision, before, limit + 1).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    let next_before_id = if imports.len() as i64 > limit {
        imports.truncate(limit as usize);
        imports.last().map(|item| item.import.id).unwrap_or_default()
    } else {
        0
    };
    imports::restrict_reports(db, role, &mut imports).await?;
    Ok(api::ListXmlImportsResponse {
        imports: imports.into_iter().map(imports::StoredImport::into_proto).collect(),
        next_before_id,
    })
}

pub(crate) async fn get_import(
    db: &DatabaseContext,
    profile: &str,
    id: i64,
    role: &str,
) -> Result<api::GetXmlImportResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let mut import = imports::get(&mut tx, schema_id, id).await?;
    let xml = imports::xml(&mut tx, id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    imports::restrict_reports(db, role, std::slice::from_mut(&mut import)).await?;
    Ok(api::GetXmlImportResponse {
        import: Some(import.into_proto()),
        xml,
    })
}

pub(crate) async fn revise_import(
    db: &DatabaseContext,
    profile: &str,
    id: i64,
    revised_by: uuid::Uuid,
    role: &str,
) -> Result<api::XmlImport, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    imports::get(&mut tx, schema_id, id).await?;
    imports::revise(&mut tx, id, revised_by).await?;
    let mut import = imports::get(&mut tx, schema_id, id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    imports::restrict_reports(db, role, std::slice::from_mut(&mut import)).await?;
    Ok(import.into_proto())
}

/// An import on the caller's transaction, waiting for its commit.
pub(crate) struct PendingImport {
    template: Template,
    inserted: data::Inserted,
}

impl PendingImport {
    pub(crate) fn record_id(&self) -> i64 {
        self.inserted.record_id
    }

    /// Tells search about the rows once the caller has committed.
    pub(crate) fn notify(&self, indexer: &mpsc::Sender<IndexCommand>, profile: &str) {
        data::notify(indexer, profile, &self.template, &self.inserted);
    }
}

/// The mapping that reads a document: the given one, or else the one other
/// mapping into the same table whose root element the document has, so a
/// credit note arriving where invoices do is read as a credit note.
pub(crate) async fn template_for(
    connection: &mut PgConnection,
    schema_id: i64,
    mapping: &str,
    xml: &str,
) -> Result<Template, Status> {
    let mut catalog = Catalog::new(schema_id);
    let (_, template) = storage::load(&mut *connection, &mut catalog, mapping).await?;
    // A document that cannot be read is the import's to reject.
    let Ok(document) = parse(xml) else {
        return Ok(template);
    };
    let fits = |template: &Template| {
        template
            .root
            .matches(document.name.namespace.as_deref(), &document.name.local)
    };
    if fits(&template) {
        return Ok(template);
    }
    let mut found = alternatives(&mut *connection, &mut catalog, &template).await?;
    found.retain(fits);
    match found.len() {
        // The import says the root element is not the mapping's.
        0 => Ok(template),
        1 => Ok(found.remove(0)),
        _ => Err(super::invalid_document(format!(
            "several mappings read '{}' into this table: {}",
            document.name.local,
            found
                .iter()
                .map(|other| other.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

/// The mapping and every mapping [`template_for`] may pick instead of it,
/// so a caller can authorize all of them before documents arrive.
pub(crate) async fn templates_for(
    db: &DatabaseContext,
    profile: &str,
    mapping: &str,
) -> Result<Vec<Template>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let mut catalog = Catalog::new(schema_id);
    let (_, template) = storage::load(&mut tx, &mut catalog, mapping).await?;
    let others = alternatives(&mut tx, &mut catalog, &template).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(std::iter::once(template).chain(others).collect())
}

/// The other mappings into the table `template` fills.
async fn alternatives(
    connection: &mut PgConnection,
    catalog: &mut Catalog,
    template: &Template,
) -> Result<Vec<Template>, Status> {
    let names: Vec<String> = sqlx::query_scalar!(
        "SELECT other.name FROM xml_mappings other
         WHERE other.schema_id = $1 AND other.table_id = $2 AND lower(other.name) <> lower($3)
         ORDER BY lower(other.name)",
        catalog.schema_id,
        template.scopes[0].table_id,
        &template.name,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut others = Vec::with_capacity(names.len());
    for name in names {
        let (_, other) = storage::load(&mut *connection, catalog, &name).await?;
        others.push(other);
    }
    Ok(others)
}

/// Tables, and a mapping onto them, shaped like a sample document. Nothing
/// exists until [`create_planned_tables`].
pub(crate) struct TablePlan {
    profile: String,
    mapping_name: String,
    xml: String,
    inferred: Inferred,
}

impl TablePlan {
    pub(crate) fn table_names(&self) -> impl Iterator<Item = &str> {
        self.inferred.tables.iter().map(|table| table.name.as_str())
    }
}

pub(crate) fn plan_tables(request: &api::CreateTablesFromXmlRequest) -> Result<TablePlan, Status> {
    let document = parse(&request.xml)?;
    let repeat_paths = request
        .repeat_paths
        .iter()
        .map(|path| Path::parse(path).map_err(super::invalid_mapping))
        .collect::<Result<Vec<_>, _>>()?;
    let table_name = request.table_name.trim();
    let inferred = infer(&document, table_name, &repeat_paths)?;
    let mapping_name = match request.mapping_name.trim() {
        "" => table_name,
        name => name,
    };
    Ok(TablePlan {
        profile: request.profile_name.clone(),
        mapping_name: mapping_name.to_string(),
        xml: request.xml.clone(),
        inferred,
    })
}

/// Creates the planned tables. They are a schema change of their own:
/// [`import_sample`] reads the plans this commit publishes.
pub(crate) async fn create_planned_tables(
    db: &DatabaseContext,
    plan: &TablePlan,
) -> Result<(), Status> {
    let profile = plan.profile.as_str();
    let inferred = &plan.inferred;
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db).await;
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    require_enabled(&mut tx, profile).await?;
    let modules =
        crate::capabilities::runtime::configuration::selection_for_creation_on(&mut tx, profile)
            .await?;
    for table in &inferred.tables {
        let mut columns = table
            .columns
            .iter()
            .map(|name| ColumnDeclaration::new(name.clone(), FieldType::Text))
            .collect::<Vec<_>>();
        if let (Some(parent), Some(link)) = (table.parent, &table.link_column) {
            columns.push(ColumnDeclaration::new(
                link.clone(),
                FieldType::Link(inferred.tables[parent].name.clone()),
            ));
        }
        let prepared = prepare_table_definition(
            TableDefinitionRequest {
                profile_name: profile.to_string(),
                table_name: table.name.clone(),
                columns,
                ..Default::default()
            },
            &modules,
        )?;
        execute_table_definition(&mut tx, prepared).await?;
    }
    schema_change
        .commit(tx)
        .await
        .map_err(crate::error::internal)
}

/// Saves the planned mapping and imports the sample document through it,
/// kept like any imported document.
pub(crate) async fn import_sample(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    plan: TablePlan,
) -> Result<api::CreateTablesFromXmlResponse, Status> {
    let profile = plan.profile.as_str();
    let inferred = &plan.inferred;
    let mapping = api::XmlMapping {
        profile_name: profile.to_string(),
        name: plan.mapping_name.clone(),
        table_name: inferred.tables[0].name.clone(),
        root_element: inferred.root.to_string(),
        namespaces: inferred
            .namespaces
            .iter()
            .map(|(prefix, uri)| api::XmlNamespace {
                prefix: prefix.clone(),
                uri: uri.clone(),
            })
            .collect(),
        nodes: inferred
            .nodes
            .iter()
            .map(|node| api::XmlMappingNode {
                path: node.path.to_string(),
                column: node.column.clone(),
                repeat_table: if node.repeat {
                    inferred.tables[node.table].name.clone()
                } else {
                    String::new()
                },
                direction: api::XmlDirection::Both as i32,
                ..Default::default()
            })
            .collect(),
    };
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let mut catalog = Catalog::new(schema_id);
    let (mapping, template) = storage::resolve(&mut tx, &mut catalog, &mapping).await?;
    storage::save(&mut tx, schema_id, &mapping).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    let imported = import(db, indexer, writer, profile, &template, &plan.xml).await?;
    Ok(api::CreateTablesFromXmlResponse {
        mapping: Some(mapping.to_proto(profile)),
        imported: Some(imported),
    })
}

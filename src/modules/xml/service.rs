//! What the XML module does, independent of transport. Other modules (the
//! document exchange) call these directly.

use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::xml as api;
use sqlx::{PgConnection, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::Status;

use super::data::{self, Writer};
use super::imports::{self, Kept, Outcome};
use super::infer::{Inferred, infer};
use super::path::Path;
use super::read::{Misfits, extract, parse};
use super::storage::{self, Catalog};
use super::template::Template;
use super::write::render;
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::table_definition::operations::post_table_definition::{
    execute_table_definition, prepare_table_definition,
};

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

pub(crate) async fn put_mapping(
    db: &DatabaseContext,
    proto: api::XmlMapping,
) -> Result<api::XmlMapping, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, &proto.profile_name).await?;
    let mut catalog = Catalog::new(schema_id);
    let (mapping, _) = storage::resolve(&mut tx, &mut catalog, &proto).await?;
    storage::save(&mut tx, schema_id, &mapping).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(mapping.to_proto(&proto.profile_name))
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
    let (_, template) = storage::load(&mut tx, &mut Catalog::new(schema_id), name).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(template)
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
    let (_, template) = storage::load(connection, &mut Catalog::new(schema_id), mapping).await?;
    let record = data::load_record(connection, &template, record_id).await?;
    Ok((render(&template, &record)?, template.scopes[0].table_id))
}

pub(crate) async fn export(
    db: &DatabaseContext,
    profile: &str,
    template: &Template,
    record_id: i64,
) -> Result<String, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    require_enabled(&mut tx, profile).await?;
    let record = data::load_record(&mut tx, template, record_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    render(template, &record)
}

fn imported(
    template: &Template,
    inserted: &data::Inserted,
) -> api::ImportedXmlRecord {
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
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let attempt = match parse(xml).and_then(|document| extract(template, &document)) {
        Ok(extracted) => {
            // A rejected insert leaves the transaction usable for keeping
            // the document.
            savepoint(&mut tx, "SAVEPOINT xml_import").await?;
            let inserted = data::insert_record(
                db,
                &mut tx,
                indexer,
                writer,
                profile,
                template,
                &extracted.record,
            )
            .await;
            match inserted {
                Ok(inserted) => {
                    savepoint(&mut tx, "RELEASE SAVEPOINT xml_import").await?;
                    Ok((inserted, extracted.misfits))
                }
                Err(status) if rejects_document(&status) => {
                    savepoint(&mut tx, "ROLLBACK TO SAVEPOINT xml_import").await?;
                    Err(status)
                }
                Err(status) => return Err(status),
            }
        }
        Err(status) => Err(status),
    };
    let no_misfits = Misfits::default();
    let (outcome, record_id, misfits, error) = match &attempt {
        Ok((inserted, misfits)) => (
            Outcome::of(misfits),
            Some(inserted.record_id),
            misfits,
            "",
        ),
        Err(status) => (Outcome::Rejected, None, &no_misfits, status.message()),
    };
    let id = imports::keep(
        &mut tx,
        Kept {
            schema_id,
            table_id: template.scopes[0].table_id,
            mapping_name: &template.name,
            outcome,
            record_id,
            misfits,
            error,
            xml,
            imported_by: writer.actor,
        },
    )
    .await?;
    let import = imports::get(&mut tx, schema_id, id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    let record = attempt.ok().map(|(inserted, _)| {
        data::notify(indexer, profile, template, &inserted);
        imported(template, &inserted)
    });
    Ok(api::ImportXmlResponse {
        import: Some(import),
        record,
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
    Ok(import.table_name)
}

const IMPORT_PAGE: i64 = 50;
const IMPORT_PAGE_MAX: i64 = 200;

pub(crate) async fn list_imports(
    db: &DatabaseContext,
    request: &api::ListXmlImportsRequest,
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
        imports.last().map(|import| import.id).unwrap_or_default()
    } else {
        0
    };
    Ok(api::ListXmlImportsResponse {
        imports,
        next_before_id,
    })
}

pub(crate) async fn get_import(
    db: &DatabaseContext,
    profile: &str,
    id: i64,
) -> Result<api::GetXmlImportResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let import = imports::get(&mut tx, schema_id, id).await?;
    let xml = imports::xml(&mut tx, id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(api::GetXmlImportResponse {
        import: Some(import),
        xml,
    })
}

pub(crate) async fn revise_import(
    db: &DatabaseContext,
    profile: &str,
    id: i64,
    revised_by: uuid::Uuid,
) -> Result<api::XmlImport, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    imports::get(&mut tx, schema_id, id).await?;
    imports::revise(&mut tx, id, revised_by).await?;
    let import = imports::get(&mut tx, schema_id, id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(import)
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

/// Imports on the caller's transaction, so the rows commit together with
/// whatever else the caller writes.
pub(crate) async fn import_on(
    db: &DatabaseContext,
    tx: &mut Transaction<'static, Postgres>,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    profile: &str,
    mapping: &str,
    xml: &str,
) -> Result<PendingImport, Status> {
    let document = parse(xml)?;
    let schema_id = require_enabled(&mut *tx, profile).await?;
    let (_, template) = storage::load(&mut *tx, &mut Catalog::new(schema_id), mapping).await?;
    let extracted = extract(&template, &document)?;
    let inserted =
        data::insert_record(db, tx, indexer, writer, profile, &template, &extracted.record)
            .await?;
    Ok(PendingImport { template, inserted })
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
            .map(|name| ColumnDefinition {
                name: name.clone(),
                field_type: "text".into(),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        if let (Some(parent), Some(link)) = (table.parent, &table.link_column) {
            columns.push(ColumnDefinition {
                name: link.clone(),
                field_type: format!("link({})", inferred.tables[parent].name),
                ..Default::default()
            });
        }
        let prepared = prepare_table_definition(
            PostTableDefinitionRequest {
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

//! What the XML module does, independent of transport. Other modules (the
//! document exchange) call these directly.

use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use common::proto::komp_ac::xml as api;
use sqlx::{PgConnection, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::Status;

use super::data::{self, Writer};
use super::infer::infer;
use super::path::Path;
use super::read::{extract, parse};
use super::storage::{self, Catalog};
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

/// The tables a mapping reads or writes, for authorization.
pub(crate) async fn mapping_tables(
    db: &DatabaseContext,
    profile: &str,
    name: &str,
) -> Result<Vec<String>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let (_, template) = storage::load(&mut tx, &mut Catalog::new(schema_id), name).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    let mut tables = template
        .scopes
        .iter()
        .map(|scope| scope.table_name.clone())
        .collect::<Vec<_>>();
    tables.dedup();
    Ok(tables)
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
    mapping: &str,
    record_id: i64,
) -> Result<String, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = require_enabled(&mut tx, profile).await?;
    let xml = export_on(&mut tx, schema_id, mapping, record_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(xml)
}

fn imported(
    template: &super::template::Template,
    inserted: &data::Inserted,
) -> api::ImportXmlResponse {
    api::ImportXmlResponse {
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

pub(crate) async fn import(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    profile: &str,
    mapping: &str,
    xml: &str,
) -> Result<api::ImportXmlResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let pending = import_on(db, &mut tx, indexer, writer, profile, mapping, xml).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    pending.notify(indexer, profile);
    Ok(pending.response())
}

/// An import on the caller's transaction, waiting for its commit.
pub(crate) struct PendingImport {
    template: super::template::Template,
    inserted: data::Inserted,
}

impl PendingImport {
    pub(crate) fn response(&self) -> api::ImportXmlResponse {
        imported(&self.template, &self.inserted)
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
    let record = extract(&template, &document)?;
    let inserted = data::insert_record(db, tx, indexer, writer, profile, &template, &record).await?;
    Ok(PendingImport { template, inserted })
}

pub(crate) async fn create_tables(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    request: api::CreateTablesFromXmlRequest,
) -> Result<api::CreateTablesFromXmlResponse, Status> {
    let document = parse(&request.xml)?;
    let repeat_paths = request
        .repeat_paths
        .iter()
        .map(|path| Path::parse(path).map_err(super::invalid_mapping))
        .collect::<Result<Vec<_>, _>>()?;
    let inferred = infer(&document, request.table_name.trim(), &repeat_paths)?;
    let profile = request.profile_name.as_str();

    // Tables are a schema change of their own: the row path below reads the
    // plans this commit publishes.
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
        .map_err(crate::error::internal)?;

    let mapping = api::XmlMapping {
        profile_name: profile.to_string(),
        name: if request.mapping_name.trim().is_empty() {
            request.table_name.trim().to_string()
        } else {
            request.mapping_name.trim().to_string()
        },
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
    let record = extract(&template, &document)?;
    let inserted =
        data::insert_record(db, &mut tx, indexer, writer, profile, &template, &record).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    data::notify(indexer, profile, &template, &inserted);
    Ok(api::CreateTablesFromXmlResponse {
        mapping: Some(mapping.to_proto(profile)),
        imported: Some(imported(&template, &inserted)),
    })
}

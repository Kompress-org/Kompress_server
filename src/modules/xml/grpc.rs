use std::collections::BTreeSet;

use common::proto::kompress::xml::{xml_server::Xml, *};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::data::Writer;
use super::service;
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::tables_data::grpc::{authorize_table_action, load_user_table_preferences};

#[derive(Debug)]
pub struct XmlService {
    pub db_pool: DatabaseContext,
    pub indexer_tx: mpsc::Sender<IndexCommand>,
}

impl XmlService {
    /// Authorizes `action` on every table of a mapping and returns the acting
    /// user.
    async fn authorize_tables<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        tables: BTreeSet<&str>,
        action: &str,
    ) -> Result<Uuid, Status> {
        rbac::role_of(&self.db_pool, request).await?;
        let mut actor = None;
        for table in tables {
            actor =
                Some(authorize_table_action(&self.db_pool, request, profile, table, action).await?);
        }
        actor.ok_or_else(|| crate::error::internal("XML mapping has no tables"))
    }

    async fn writer(&self, actor: Uuid) -> Result<Writer, Status> {
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        Ok(Writer {
            actor,
            timezone: preferences.timezone,
        })
    }
}

#[tonic::async_trait]
impl Xml for XmlService {
    async fn put_xml_mapping(
        &self,
        request: Request<XmlMappingDefinition>,
    ) -> Result<Response<XmlMappingDefinition>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let definition = request.into_inner();
        Ok(Response::new(service::put_definition(
            &self.db_pool, definition.mapping.unwrap_or_default(), &definition.link_rules, Some(&role),
        ).await?))
    }

    async fn get_xml_mapping(
        &self,
        request: Request<GetXmlMappingRequest>,
    ) -> Result<Response<XmlMappingDefinition>, Status> {
        // A mapping shows the columns of its tables, so it takes reading them.
        let input = request.get_ref();
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = service::require_enabled(&mut tx, &input.profile_name).await?;
        let (mapping, template) = service::mapping_on(&mut tx, schema, &input.name).await?;
        super::links::authorize(&mut tx, &role, &template.rules).await?;
        tx.rollback().await.map_err(crate::error::internal)?;
        self.authorize_tables(
            &request,
            &input.profile_name,
            template.read_tables(),
            action::READ,
        )
        .await?;
        Ok(Response::new(mapping.definition(&input.profile_name)))
    }

    async fn list_xml_mappings(
        &self,
        request: Request<ListXmlMappingsRequest>,
    ) -> Result<Response<ListXmlMappingsResponse>, Status> {
        // Only mappings of tables the role reads are listed.
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let profile = &request.get_ref().profile_name;
        let mut mappings = Vec::new();
        for mapping in service::list_mappings(&self.db_pool, profile).await? {
            match rbac::authorize_table_for_role(
                &self.db_pool,
                &role,
                profile,
                &mapping.table_name,
                action::READ,
            )
            .await
            {
                Ok(()) => mappings.push(mapping),
                Err(status) if status.code() == tonic::Code::PermissionDenied => {}
                Err(status) => return Err(status),
            }
        }
        Ok(Response::new(ListXmlMappingsResponse { mappings }))
    }

    async fn delete_xml_mapping(
        &self,
        request: Request<DeleteXmlMappingRequest>,
    ) -> Result<Response<DeleteXmlMappingResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let input = request.into_inner();
        service::delete_mapping(&self.db_pool, &input.profile_name, &input.name).await?;
        Ok(Response::new(DeleteXmlMappingResponse {}))
    }

    async fn export_xml(
        &self,
        request: Request<ExportXmlRequest>,
    ) -> Result<Response<ExportXmlResponse>, Status> {
        let input = request.get_ref();
        let template =
            service::template(&self.db_pool, &input.profile_name, &input.mapping_name).await?;
        self.authorize_tables(
            &request,
            &input.profile_name,
            template.read_tables(),
            action::READ,
        )
        .await?;
        let xml = service::export(
            &self.db_pool,
            &input.profile_name,
            &template,
            input.record_id,
        )
        .await?;
        Ok(Response::new(ExportXmlResponse { xml }))
    }

    async fn import_xml(
        &self,
        request: Request<ImportXmlRequest>,
    ) -> Result<Response<ImportXmlResponse>, Status> {
        let input = request.get_ref();
        let template =
            service::template(&self.db_pool, &input.profile_name, &input.mapping_name).await?;
        // A document is loaded in as a whole, which is what `import` grants.
        let actor = self
            .authorize_tables(
                &request,
                &input.profile_name,
                template.write_tables(),
                action::IMPORT,
            )
            .await?;
        if !template.rules.is_empty() {
            let role = rbac::role_of(&self.db_pool, &request).await?;
            template.authorize_link_targets(&self.db_pool, &role).await?;
        }
        let writer = self.writer(actor).await?;
        Ok(Response::new(
            service::import(
                &self.db_pool,
                &self.indexer_tx,
                &writer,
                &input.profile_name,
                &template,
                &input.xml,
            )
            .await?,
        ))
    }

    async fn create_tables_from_xml(
        &self,
        request: Request<CreateTablesFromXmlRequest>,
    ) -> Result<Response<CreateTablesFromXmlResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let actor = request
            .extensions()
            .get::<crate::auth::jwt::Claims>()
            .map(|claims| claims.sub)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::Unauthenticated, "server-3cef941d4635")
            })?;
        let writer = self.writer(actor).await?;
        let input = request.get_ref();
        let plan = service::plan_tables(input)?;
        service::create_planned_tables(&self.db_pool, &plan).await?;
        // Creating tables is structural; filling them is a data import that
        // needs its own grant.
        self.authorize_tables(
            &request,
            &input.profile_name,
            plan.table_names().collect(),
            action::IMPORT,
        )
        .await?;
        Ok(Response::new(
            service::import_sample(&self.db_pool, &self.indexer_tx, &writer, plan).await?,
        ))
    }

    /// Kept documents belong to the table they were imported into.
    async fn list_xml_imports(
        &self,
        request: Request<ListXmlImportsRequest>,
    ) -> Result<Response<ListXmlImportsResponse>, Status> {
        let input = request.get_ref();
        authorize_table_action(
            &self.db_pool,
            &request,
            &input.profile_name,
            &input.table_name,
            action::READ,
        )
        .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(
            service::list_imports(&self.db_pool, input, &role).await?,
        ))
    }

    async fn get_xml_import(
        &self,
        request: Request<GetXmlImportRequest>,
    ) -> Result<Response<GetXmlImportResponse>, Status> {
        let input = request.get_ref();
        let table =
            service::import_table_name(&self.db_pool, &input.profile_name, input.id).await?;
        authorize_table_action(
            &self.db_pool,
            &request,
            &input.profile_name,
            &table,
            action::READ,
        )
        .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(
            service::get_import(&self.db_pool, &input.profile_name, input.id, &role).await?,
        ))
    }

    /// Revising is fixing the imported record, so it takes `update` there.
    async fn revise_xml_import(
        &self,
        request: Request<ReviseXmlImportRequest>,
    ) -> Result<Response<XmlImport>, Status> {
        let input = request.get_ref();
        let table =
            service::import_table_name(&self.db_pool, &input.profile_name, input.id).await?;
        let actor = authorize_table_action(
            &self.db_pool,
            &request,
            &input.profile_name,
            &table,
            action::UPDATE,
        )
        .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(
            service::revise_import(&self.db_pool, &input.profile_name, input.id, actor, &role).await?,
        ))
    }
}

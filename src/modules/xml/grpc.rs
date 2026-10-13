use common::proto::komp_ac::xml::{xml_server::Xml, *};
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
    /// Authorizes `action` on every table the mapping touches and returns the
    /// acting user.
    async fn authorize_mapping<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        mapping: &str,
        action: &str,
    ) -> Result<Uuid, Status> {
        rbac::role_of(&self.db_pool, request).await?;
        let mut actor = None;
        for table in service::mapping_tables(&self.db_pool, profile, mapping).await? {
            actor = Some(
                authorize_table_action(&self.db_pool, request, profile, &table, action).await?,
            );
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
        request: Request<PutXmlMappingRequest>,
    ) -> Result<Response<XmlMapping>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let mapping = request.into_inner().mapping.unwrap_or_default();
        Ok(Response::new(
            service::put_mapping(&self.db_pool, mapping).await?,
        ))
    }

    async fn get_xml_mapping(
        &self,
        request: Request<GetXmlMappingRequest>,
    ) -> Result<Response<XmlMapping>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        Ok(Response::new(
            service::get_mapping(&self.db_pool, &input.profile_name, &input.name).await?,
        ))
    }

    async fn list_xml_mappings(
        &self,
        request: Request<ListXmlMappingsRequest>,
    ) -> Result<Response<ListXmlMappingsResponse>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        let mappings = service::list_mappings(&self.db_pool, &request.get_ref().profile_name).await?;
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
        self.authorize_mapping(&request, &input.profile_name, &input.mapping_name, action::READ)
            .await?;
        let xml = service::export(
            &self.db_pool,
            &input.profile_name,
            &input.mapping_name,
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
        let actor = self
            .authorize_mapping(&request, &input.profile_name, &input.mapping_name, action::INSERT)
            .await?;
        let writer = self.writer(actor).await?;
        Ok(Response::new(
            service::import(
                &self.db_pool,
                &self.indexer_tx,
                &writer,
                &input.profile_name,
                &input.mapping_name,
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
            .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-3cef941d4635"))?;
        let writer = self.writer(actor).await?;
        Ok(Response::new(
            service::create_tables(&self.db_pool, &self.indexer_tx, &writer, request.into_inner())
                .await?,
        ))
    }
}

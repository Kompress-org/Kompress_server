use common::proto::kompress::legal_archive::{legal_archive_server::LegalArchive, *};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{TABLE, service};
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use crate::tables_data::grpc::authorize_table_action;

/// Archived records are read and added under the grants of the
/// `legal_archive` table; storing also needs read access to what is stored.
#[derive(Debug)]
pub struct LegalArchiveService {
    db_pool: DatabaseContext,
    pub(super) verifications: tokio::sync::Semaphore,
}

impl LegalArchiveService {
    pub fn new(db_pool: DatabaseContext) -> Self {
        Self { db_pool, verifications: tokio::sync::Semaphore::new(2) }
    }

    async fn authorize<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        action: &str,
    ) -> Result<Uuid, Status> {
        authorize_table_action(&self.db_pool, request, profile, TABLE, action).await
    }
}

#[tonic::async_trait]
impl LegalArchive for LegalArchiveService {
    async fn store_file(
        &self,
        request: Request<StoreFileRequest>,
    ) -> Result<Response<Entry>, Status> {
        let input = request.get_ref();
        let actor = self
            .authorize(&request, &input.profile_name, action::INSERT)
            .await?;
        if let Some(source) = &input.source {
            authorize_table_action(
                &self.db_pool,
                &request,
                &input.profile_name,
                &source.table_name,
                action::READ,
            )
            .await?;
        }
        Ok(Response::new(
            service::store_file(&self.db_pool, request.into_inner(), Some(actor)).await?,
        ))
    }

    async fn store_document(
        &self,
        request: Request<StoreDocumentRequest>,
    ) -> Result<Response<Entry>, Status> {
        let input = request.get_ref();
        let actor = self
            .authorize(&request, &input.profile_name, action::INSERT)
            .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let snapshot = crate::documents::get_snapshot_version_for_run(
            &self.db_pool,
            &input.profile_name,
            input.document_id,
            Some(input.expected_version_number),
        )
        .await
        .map_err(crate::documents::status)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-2717993aecde"))?;
        if !crate::documents::grpc::may_read_sources(&self.db_pool, &role, &snapshot.source_records)
            .await?
        {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-1888a4035671",
            ));
        }
        Ok(Response::new(
            service::store_document(&self.db_pool, request.into_inner(), Some(actor)).await?,
        ))
    }

    async fn store_xml(
        &self,
        request: Request<StoreXmlRequest>,
    ) -> Result<Response<Entry>, Status> {
        let input = request.get_ref();
        let actor = self
            .authorize(&request, &input.profile_name, action::INSERT)
            .await?;
        let template = crate::modules::xml::service::template(
            &self.db_pool,
            &input.profile_name,
            &input.mapping,
        )
        .await?;
        for table in template.read_tables() {
            authorize_table_action(
                &self.db_pool,
                &request,
                &input.profile_name,
                table,
                action::READ,
            )
            .await?;
        }
        // Export through the very template just authorized, not a reload
        // of the mapping that may have changed since.
        Ok(Response::new(
            service::store_xml_with_template(
                &self.db_pool,
                request.into_inner(),
                &template,
                Some(actor),
            )
            .await?,
        ))
    }

    async fn get_entry(
        &self,
        request: Request<GetEntryRequest>,
    ) -> Result<Response<Entry>, Status> {
        let input = request.get_ref();
        self.authorize(&request, &input.profile_name, action::READ)
            .await?;
        Ok(Response::new(
            service::get_entry(&self.db_pool, &input.profile_name, input.id).await?,
        ))
    }

    async fn list_entries(
        &self,
        request: Request<ListEntriesRequest>,
    ) -> Result<Response<ListEntriesResponse>, Status> {
        let input = request.get_ref();
        self.authorize(&request, &input.profile_name, action::READ)
            .await?;
        Ok(Response::new(
            service::list_entries_page(&self.db_pool, input).await?,
        ))
    }

    async fn verify_chain(
        &self,
        request: Request<VerifyChainRequest>,
    ) -> Result<Response<VerifyChainResponse>, Status> {
        let input = request.get_ref();
        self.authorize(&request, &input.profile_name, action::READ)
            .await?;
        let _slot = self.verifications.try_acquire().map_err(|_| {
            crate::i18n::status(tonic::Code::ResourceExhausted, "server-error-connections-busy")
        })?;
        Ok(Response::new(
            service::verify_chain(&self.db_pool, &input.profile_name).await?,
        ))
    }
}

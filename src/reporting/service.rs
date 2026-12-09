use super::ReportingServiceImpl;
use common::proto::kompress::analytics::{reporting_service_server::ReportingService, *};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

#[tonic::async_trait]
impl ReportingService for ReportingServiceImpl {
    async fn list_assets(
        &self,
        request: Request<ListReportAssetsRequest>,
    ) -> Result<Response<ListReportAssetsResponse>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::list_assets(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn get_asset(
        &self,
        request: Request<GetReportAssetRequest>,
    ) -> Result<Response<ReportAsset>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::get_asset(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn save_draft(
        &self,
        request: Request<SaveReportDraftRequest>,
    ) -> Result<Response<ReportAsset>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::save_draft(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn validate(
        &self,
        request: Request<ValidateReportRequest>,
    ) -> Result<Response<ReportAsset>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::validate_report(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn publish(
        &self,
        request: Request<PublishReportRequest>,
    ) -> Result<Response<ReportAsset>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::publish(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn list_versions(
        &self,
        request: Request<ReportAssetRef>,
    ) -> Result<Response<ListReportVersionsResponse>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::list_versions(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn restore_draft(
        &self,
        request: Request<RestoreReportDraftRequest>,
    ) -> Result<Response<ReportAsset>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::restore_draft(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn set_archived(
        &self,
        request: Request<SetReportArchivedRequest>,
    ) -> Result<Response<ReportAsset>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::set_archived(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn delete_asset(
        &self,
        request: Request<DeleteReportAssetRequest>,
    ) -> Result<Response<ReportMutationResult>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::delete_asset(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    type ExecuteDatasetStream = ReceiverStream<Result<AnalyticsResultBatch, Status>>;

    async fn execute_dataset(
        &self,
        request: Request<ExecuteReportDatasetRequest>,
    ) -> Result<Response<Self::ExecuteDatasetStream>, Status> {
        let actor = self.actor(&request).await?;
        #[cfg(feature = "datafusion")]
        {
            ReportingServiceImpl::execute_dataset(self, &actor, request.into_inner())
                .await
                .map(Response::new)
        }
        #[cfg(not(feature = "datafusion"))]
        {
            let _ = actor;
            Err(crate::i18n::status(
                tonic::Code::Unimplemented,
                "server-dadcbf636b02",
            ))
        }
    }

    async fn get_personal_views(
        &self,
        request: Request<ReportAssetRef>,
    ) -> Result<Response<GetReportPersonalViewsResponse>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::get_personal_views(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn save_personal_view(
        &self,
        request: Request<SaveReportPersonalViewRequest>,
    ) -> Result<Response<ReportPersonalView>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::save_personal_view(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn delete_personal_view(
        &self,
        request: Request<DeleteReportPersonalViewRequest>,
    ) -> Result<Response<ReportMutationResult>, Status> {
        let actor = self.actor(&request).await?;
        ReportingServiceImpl::delete_personal_view(self, &actor, request.into_inner())
            .await
            .map(Response::new)
    }
}

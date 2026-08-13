use crate::auth::rbac;
use crate::auth::rbac::objects::{ALL_ECB, action};
use crate::ecb::{EcbImportBatchRow, ecb_pipeline_status, preview_ecb_conversion};
use crate::tables_data::operations::list_ecb_conversion_evidence;
use common::proto::komp_ac::ecb::ecb_service_server::EcbService;
use common::proto::komp_ac::ecb::{
    EcbImportBatch, GetEcbPipelineStatusRequest, GetEcbPipelineStatusResponse,
    ListEcbConversionEvidenceRequest, ListEcbConversionEvidenceResponse,
    PreviewEcbConversionRequest, PreviewEcbConversionResponse,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

#[derive(Debug)]
pub struct EcbServiceImpl {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl EcbService for EcbServiceImpl {
    async fn preview_ecb_conversion(
        &self,
        request: Request<PreviewEcbConversionRequest>,
    ) -> Result<Response<PreviewEcbConversionResponse>, Status> {
        rbac::authorize_ecb(&self.db_pool, &request, &request.get_ref().profile_name).await?;
        let response = preview_ecb_conversion(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn list_ecb_conversion_evidence(
        &self,
        request: Request<ListEcbConversionEvidenceRequest>,
    ) -> Result<Response<ListEcbConversionEvidenceResponse>, Status> {
        rbac::authorize_ecb(&self.db_pool, &request, &request.get_ref().profile_name).await?;
        let response = list_ecb_conversion_evidence(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    /// One pipeline feeds every profile, so this is authorized against the
    /// whole ECB object rather than one profile's: a caller who may read only
    /// one profile's conversions has no business reading the import log.
    async fn get_ecb_pipeline_status(
        &self,
        request: Request<GetEcbPipelineStatusRequest>,
    ) -> Result<Response<GetEcbPipelineStatusResponse>, Status> {
        rbac::authorize(&self.db_pool, &request, ALL_ECB, action::READ).await?;

        // Every failure here is the store or the clock, never the caller's
        // input: the only field is a limit, and it is clamped rather than
        // rejected.
        let status = ecb_pipeline_status(&self.db_pool, request.into_inner().batch_limit)
            .await
            .map_err(|error| crate::error::internal(error.to_string()))?;

        Ok(Response::new(GetEcbPipelineStatusResponse {
            verified_through_date: status.verified_through_date.map(|date| date.to_string()),
            latest_verifiable_date: status.latest_verifiable_date.to_string(),
            healthy: status.healthy,
            days_behind: status.days_behind,
            import_running: status.import_running,
            next_import_at: status.next_import_at.to_string(),
            batches: status.batches.into_iter().map(batch_message).collect(),
            covered_currencies: status.covered_currencies,
            transactions_postable_through: status
                .transactions_postable_through
                .map(|date| date.to_string()),
            statements_postable_through: status
                .statements_postable_through
                .map(|date| date.to_string()),
        }))
    }
}

fn batch_message(batch: EcbImportBatchRow) -> EcbImportBatch {
    EcbImportBatch {
        batch_id: batch.batch_id,
        status: batch.status,
        requested_from: batch.requested_from.to_string(),
        requested_through: batch.requested_through.to_string(),
        endpoint: batch.endpoint,
        started_at: batch.started_at.to_string(),
        completed_at: batch.completed_at.map(|value| value.to_string()),
        verified_through_date: batch.verified_through_date.map(|date| date.to_string()),
        observation_count: batch.observation_count,
        inserted_observation_count: batch.inserted_observation_count,
        error_message: batch.error_message,
    }
}

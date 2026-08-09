use crate::auth::logic::rbac;
use crate::ecb::preview_ecb_conversion;
use crate::tables_data::handlers::list_ecb_conversion_evidence;
use common::proto::komp_ac::ecb::ecb_service_server::EcbService;
use common::proto::komp_ac::ecb::{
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
}

use crate::tables_data::handlers::list_ecb_conversion_evidence;
use common::proto::komp_ac::ecb::ecb_service_server::EcbService;
use common::proto::komp_ac::ecb::{
    ListEcbConversionEvidenceRequest, ListEcbConversionEvidenceResponse,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

#[derive(Debug)]
pub struct EcbServiceImpl {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl EcbService for EcbServiceImpl {
    async fn list_ecb_conversion_evidence(
        &self,
        request: Request<ListEcbConversionEvidenceRequest>,
    ) -> Result<Response<ListEcbConversionEvidenceResponse>, Status> {
        let response = list_ecb_conversion_evidence(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

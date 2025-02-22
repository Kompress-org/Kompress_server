// src/server/services/uctovnictvo_service.rs
use tonic::{Request, Response, Status};
use common::proto::multieko2::uctovnictvo::{
    uctovnictvo_server::Uctovnictvo,
    PostUctovnictvoRequest, UctovnictvoResponse, GetUctovnictvoRequest, PutUctovnictvoRequest,
};
use crate::uctovnictvo::handlers::{
    post_uctovnictvo, get_uctovnictvo, get_uctovnictvo_count,
    get_uctovnictvo_by_position, put_uctovnictvo,
};
use common::proto::multieko2::common::{Empty, CountResponse, PositionRequest};
use sqlx::PgPool;

#[derive(Debug)]
pub struct UctovnictvoService {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl Uctovnictvo for UctovnictvoService {
    async fn post_uctovnictvo(
        &self,
        request: Request<PostUctovnictvoRequest>,
    ) -> Result<Response<UctovnictvoResponse>, Status> {
        let response = post_uctovnictvo(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_uctovnictvo(
        &self,
        request: Request<GetUctovnictvoRequest>,
    ) -> Result<Response<UctovnictvoResponse>, Status> {
        let response = get_uctovnictvo(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_uctovnictvo_count(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<CountResponse>, Status> {
        let response = get_uctovnictvo_count(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_uctovnictvo_by_position(
        &self,
        request: Request<PositionRequest>,
    ) -> Result<Response<UctovnictvoResponse>, Status> {
        let response = get_uctovnictvo_by_position(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn put_uctovnictvo(
        &self,
        request: Request<PutUctovnictvoRequest>,
    ) -> Result<Response<UctovnictvoResponse>, Status> {
        let response = put_uctovnictvo(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

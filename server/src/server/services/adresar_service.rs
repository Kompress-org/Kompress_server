// src/server/services/adresar_service.rs
use tonic::{Request, Response, Status};
use common::proto::multieko2::adresar::{
    adresar_server::Adresar,
    PostAdresarRequest, AdresarResponse, GetAdresarRequest, PutAdresarRequest,
    DeleteAdresarRequest, DeleteAdresarResponse,
};
use common::proto::multieko2::common::{Empty, CountResponse, PositionRequest};
use crate::adresar::handlers::{
    post_adresar, get_adresar, put_adresar, delete_adresar,
    get_adresar_count, get_adresar_by_position,
};
use sqlx::PgPool;

#[derive(Debug)]
pub struct AdresarService {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl Adresar for AdresarService {
    async fn post_adresar(
        &self,
        request: Request<PostAdresarRequest>,
    ) -> Result<Response<AdresarResponse>, Status> {
        let response = post_adresar(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_adresar(
        &self,
        request: Request<GetAdresarRequest>,
    ) -> Result<Response<AdresarResponse>, Status> {
        let response = get_adresar(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn put_adresar(
        &self,
        request: Request<PutAdresarRequest>,
    ) -> Result<Response<AdresarResponse>, Status> {
        let response = put_adresar(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn delete_adresar(
        &self,
        request: Request<DeleteAdresarRequest>,
    ) -> Result<Response<DeleteAdresarResponse>, Status> {
        let response = delete_adresar(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_adresar_count(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<CountResponse>, Status> {
        let response = get_adresar_count(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_adresar_by_position(
        &self,
        request: Request<PositionRequest>,
    ) -> Result<Response<AdresarResponse>, Status> {
        let response = get_adresar_by_position(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

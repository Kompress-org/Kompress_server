// src/server/services/table_structure_service.rs
use tonic::{Request, Response, Status};
use common::proto::multieko2::table_structure::table_structure_service_server::TableStructureService;
use common::proto::multieko2::table_structure::TableStructureResponse;
use common::proto::multieko2::common::Empty;
use crate::table_structure::handlers::{
    get_adresar_table_structure, get_uctovnictvo_table_structure,
};
use sqlx::PgPool;

#[derive(Debug)]
pub struct TableStructureHandler {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl TableStructureService for TableStructureHandler {
    async fn get_adresar_table_structure(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<TableStructureResponse>, Status> {
        let response = get_adresar_table_structure(&self.db_pool, request.into_inner())
            .await?;
        Ok(Response::new(response))
    }

    async fn get_uctovnictvo_table_structure(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<TableStructureResponse>, Status> {
        let response = get_uctovnictvo_table_structure(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

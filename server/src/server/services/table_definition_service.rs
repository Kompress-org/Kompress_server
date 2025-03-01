// src/server/services/table_definition_service.rs
use tonic::{Request, Response, Status};
use common::proto::multieko2::table_definition::{
    table_definition_server::TableDefinition,
    PostTableDefinitionRequest, TableDefinitionResponse
};
use sqlx::PgPool;
use crate::table_definition::handlers::post_table_definition;

#[derive(Debug)]
pub struct TableDefinitionService {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl TableDefinition for TableDefinitionService {
    async fn post_table_definition(
        &self,
        request: Request<PostTableDefinitionRequest>,
    ) -> Result<Response<TableDefinitionResponse>, Status> {
        let response = post_table_definition(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

// server/src/server/services/table_definition_service.rs
use tonic::{Request, Response, Status};
use common::proto::multieko2::{
    common::Empty,
    table_definition::{
        table_definition_server::TableDefinition,
        PostTableDefinitionRequest, TableDefinitionResponse, ProfileTreeResponse
    }
};
use sqlx::PgPool;
use crate::table_definition::handlers::{post_table_definition, get_profile_tree};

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

    async fn get_profile_tree(
        &self,
        request: Request<Empty>, // Changed from Request<()>
    ) -> Result<Response<ProfileTreeResponse>, Status> {
        get_profile_tree::get_profile_tree(&self.db_pool, request).await
    }
}

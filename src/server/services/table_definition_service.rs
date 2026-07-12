// src/server/services/table_definition_service.rs
use crate::table_definition::handlers::{
    add_money_table_columns, add_table_columns, copy_profile, delete_table,
    get_column_alias_rename_history, get_profile_details, get_profile_tree,
    post_money_table_definition, post_table_definition, rename_column_alias,
};
use common::proto::komp_ac::{
    common::Empty,
    table_definition::{
        table_definition_server::TableDefinition, AddMoneyTableColumnsRequest,
        AddTableColumnsRequest, DeleteTableRequest, CopyProfileRequest, CopyProfileResponse,
        DeleteTableResponse, GetColumnAliasRenameHistoryRequest,
        GetColumnAliasRenameHistoryResponse, GetProfileDetailsRequest, GetProfileDetailsResponse,
        PostMoneyTableDefinitionRequest, PostTableDefinitionRequest, ProfileTreeResponse,
        RenameColumnAliasRequest,
        RenameColumnAliasResponse, TableDefinitionResponse,
    },
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

#[derive(Debug)]
pub struct TableDefinitionService {
    pub db_pool: PgPool,
}

impl TableDefinitionService {
    pub fn new(db_pool: PgPool) -> Self {
        Self { db_pool }
    }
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

    async fn add_table_columns(
        &self,
        request: Request<AddTableColumnsRequest>,
    ) -> Result<Response<TableDefinitionResponse>, Status> {
        let response = add_table_columns(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn post_money_table_definition(
        &self,
        request: Request<PostMoneyTableDefinitionRequest>,
    ) -> Result<Response<TableDefinitionResponse>, Status> {
        let response = post_money_table_definition(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn add_money_table_columns(
        &self,
        request: Request<AddMoneyTableColumnsRequest>,
    ) -> Result<Response<TableDefinitionResponse>, Status> {
        let response = add_money_table_columns(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_profile_tree(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ProfileTreeResponse>, Status> {
        get_profile_tree::get_profile_tree(&self.db_pool, request).await
    }

    async fn get_profile_details(
        &self,
        request: Request<GetProfileDetailsRequest>,
    ) -> Result<Response<GetProfileDetailsResponse>, Status> {
        get_profile_details::get_profile_details(&self.db_pool, request).await
    }

    async fn copy_profile(
        &self,
        request: Request<CopyProfileRequest>,
    ) -> Result<Response<CopyProfileResponse>, Status> {
        let response = copy_profile(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn get_column_alias_rename_history(
        &self,
        request: Request<GetColumnAliasRenameHistoryRequest>,
    ) -> Result<Response<GetColumnAliasRenameHistoryResponse>, Status> {
        let response = get_column_alias_rename_history::get_column_alias_rename_history(
            &self.db_pool,
            request.into_inner(),
        )
        .await?;
        Ok(Response::new(response))
    }

    async fn rename_column_alias(
        &self,
        request: Request<RenameColumnAliasRequest>,
    ) -> Result<Response<RenameColumnAliasResponse>, Status> {
        let response = rename_column_alias(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn delete_table(
        &self,
        request: Request<DeleteTableRequest>,
    ) -> Result<Response<DeleteTableResponse>, Status> {
        let response = delete_table(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

// src/table_script/grpc.rs
use crate::table_script::operations::{
    get_table_scripts, hydrate_script_dependencies, post_table_script,
};
use common::proto::komp_ac::table_script::{
    GetTableScriptsRequest, GetTableScriptsResponse, HydrateScriptDependenciesRequest,
    HydrateScriptDependenciesResponse, PostTableScriptRequest, TableScriptResponse,
    table_script_server::TableScript,
};
use crate::auth::rbac;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

pub struct TableScriptService {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl TableScript for TableScriptService {
    async fn hydrate_script_dependencies(
        &self,
        request: Request<HydrateScriptDependenciesRequest>,
    ) -> Result<Response<HydrateScriptDependenciesResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::SCRIPT).await?;
        let response = hydrate_script_dependencies(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn post_table_script(
        &self,
        request: Request<PostTableScriptRequest>,
    ) -> Result<Response<TableScriptResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::SCRIPT).await?;
        let request = request.into_inner();
        let response = post_table_script(&self.db_pool, request).await?;
        Ok(Response::new(response))
    }

    async fn get_table_scripts(
        &self,
        request: Request<GetTableScriptsRequest>,
    ) -> Result<Response<GetTableScriptsResponse>, Status> {
        // Scripts are computation the system runs, not rows: reading them is a
        // structural act even though they hang off a table.
        rbac::authorize_area(&self.db_pool, &request, rbac::area::SCRIPT).await?;
        let response = get_table_scripts(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

// src/table_script/grpc.rs
use crate::auth::rbac;
use crate::table_script::operations::{
    get_table_scripts, hydrate_script_dependencies, post::post_table_script_for_actor,
};
use common::proto::kompress::table_script::{
    GetTableScriptsRequest, GetTableScriptsResponse, HydrateScriptDependenciesRequest,
    HydrateScriptDependenciesResponse, PostTableScriptRequest, TableScriptResponse,
    table_script_server::TableScript,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

pub struct TableScriptService {
    pub db_pool: PgPool,
}

async fn authorize_script_consumption<T>(
    db_pool: &PgPool,
    request: &Request<T>,
    profile_name: &str,
    table_name: &str,
) -> Result<(), Status> {
    let role = rbac::role_of(db_pool, request).await?;
    if rbac::enforce(&role, rbac::area::SCRIPT, rbac::MANAGE)
        .map_err(|error| crate::error::internal(error.to_string()))?
    {
        return Ok(());
    }

    // The client executes these scripts to render computed fields on existing
    // rows as well as while editing them. Reading the table is therefore a
    // script-consumption capability, without granting structural script access.
    rbac::authorize_table_for_role_any(
        db_pool,
        &role,
        profile_name,
        table_name,
        &[
            rbac::action::READ,
            rbac::action::INSERT,
            rbac::action::UPDATE,
        ],
    )
    .await
}

#[tonic::async_trait]
impl TableScript for TableScriptService {
    async fn hydrate_script_dependencies(
        &self,
        request: Request<HydrateScriptDependenciesRequest>,
    ) -> Result<Response<HydrateScriptDependenciesResponse>, Status> {
        authorize_script_consumption(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?;
        let response = hydrate_script_dependencies(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn post_table_script(
        &self,
        request: Request<PostTableScriptRequest>,
    ) -> Result<Response<TableScriptResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::SCRIPT).await?;
        let actor = rbac::claims(&request)?.sub;
        let response = post_table_script_for_actor(&self.db_pool, request.into_inner(), Some(actor)).await?;
        Ok(Response::new(response))
    }

    async fn get_table_scripts(
        &self,
        request: Request<GetTableScriptsRequest>,
    ) -> Result<Response<GetTableScriptsResponse>, Status> {
        authorize_script_consumption(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?;
        let response = get_table_scripts(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

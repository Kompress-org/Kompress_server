// src/server/services/table_script_service.rs
use crate::table_script::handlers::dependency_analyzer::ScriptDependencyContext;
use crate::table_script::handlers::{hydrate_script_dependencies, post_table_script};
use crate::table_script::repo::{get_dependencies_for_script, get_scripts_for_table};
use common::proto::komp_ac::table_script::{
    GetTableScriptsRequest, GetTableScriptsResponse, HydrateScriptDependenciesRequest,
    HydrateScriptDependenciesResponse, PostTableScriptRequest, ScriptDependency, StoredTableScript,
    TableScriptResponse, table_script_server::TableScript,
};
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
        let response = hydrate_script_dependencies(&self.db_pool, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn post_table_script(
        &self,
        request: Request<PostTableScriptRequest>,
    ) -> Result<Response<TableScriptResponse>, Status> {
        let request = request.into_inner();
        let response = post_table_script(&self.db_pool, request).await?;
        Ok(Response::new(response))
    }

    async fn get_table_scripts(
        &self,
        request: Request<GetTableScriptsRequest>,
    ) -> Result<Response<GetTableScriptsResponse>, Status> {
        let request = request.into_inner();

        let schema = sqlx::query!(
            "SELECT id FROM schemas WHERE name = $1",
            request.profile_name
        )
        .fetch_optional(&self.db_pool)
        .await
        .map_err(|e| Status::internal(format!("Profile lookup error: {}", e)))?;

        let schema_id = schema
            .ok_or_else(|| Status::not_found("Profile not found"))?
            .id;

        let table_exists = sqlx::query_scalar!(
            "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
            schema_id,
            request.table_name
        )
        .fetch_optional(&self.db_pool)
        .await
        .map_err(|e| Status::internal(format!("Table lookup error: {}", e)))?;

        if table_exists.is_none() {
            return Err(Status::not_found("Table not found"));
        }

        let scripts = get_scripts_for_table(&self.db_pool, schema_id, &request.table_name)
            .await
            .map_err(|e| Status::internal(format!("Failed to fetch table scripts: {}", e)))?;

        let mut out = Vec::with_capacity(scripts.len());
        for script in scripts {
            let deps = get_dependencies_for_script(&self.db_pool, script.id)
                .await
                .map_err(|e| {
                    Status::internal(format!(
                        "Failed to fetch dependencies for script {}: {}",
                        script.id, e
                    ))
                })?;

            let dependencies = deps
                .into_iter()
                .map(|dep| {
                    let (column, operation, via_table, name_in_script) = match dep.context {
                        Some(ScriptDependencyContext::ColumnAccess {
                            column,
                            name_in_script,
                        }) => (column, String::new(), String::new(), name_in_script),
                        Some(ScriptDependencyContext::RelatedAggregate {
                            operation,
                            column,
                            via_table,
                            ..
                        }) => (
                            column.unwrap_or_default(),
                            operation,
                            via_table,
                            dep.target_table_name.clone(),
                        ),
                        Some(ScriptDependencyContext::QuantityEffect {
                            operation,
                            column,
                            name_in_script,
                        }) => (column, operation, String::new(), name_in_script),
                        None => (
                            String::new(),
                            String::new(),
                            String::new(),
                            dep.target_table_name.clone(),
                        ),
                    };

                    ScriptDependency {
                        target_table: dep.target_table_name,
                        dependency_type: dep.dependency_type,
                        column,
                        operation,
                        via_table,
                        link_column: dep.link_column.unwrap_or_default(),
                        name_in_script,
                    }
                })
                .collect();

            out.push(StoredTableScript {
                id: script.id,
                target_column: script.target_column,
                target_column_type: script.target_column_type,
                script: script.script,
                description: script.description.unwrap_or_default(),
                dependencies,
            });
        }

        Ok(Response::new(GetTableScriptsResponse { scripts: out }))
    }
}

// src/server/services/table_script_service.rs
use crate::shared::script_naming::ScriptNaming;
use crate::table_script::handlers::dependency_analyzer::ScriptDependencyContext;
use crate::table_script::handlers::{hydrate_script_dependencies, post_table_script};
use crate::table_script::repo::{get_dependencies_for_script, get_scripts_for_table};
use common::proto::komp_ac::table_script::{
    GetTableScriptsRequest, GetTableScriptsResponse, HydrateScriptDependenciesRequest,
    HydrateScriptDependenciesResponse, PostTableScriptRequest, ScriptDependency, StoredTableScript,
    TableScriptResponse, table_script_server::TableScript,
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
        let request = request.into_inner();

        let schema = sqlx::query!(
            "SELECT id FROM schemas WHERE name = $1",
            request.profile_name
        )
        .fetch_optional(&self.db_pool)
        .await
        .map_err(|e| crate::shared::error::internal(format!("Profile lookup error: {}", e)))?;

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
        .map_err(|e| crate::shared::error::internal(format!("Table lookup error: {}", e)))?;

        let Some(table_definition_id) = table_exists else {
            return Err(Status::not_found("Table not found"));
        };

        // Scripts are kept in real column names. Nothing outside the server has
        // ever heard of those, so every one of them is named back here.
        let mut naming_tx = self
            .db_pool
            .begin()
            .await
            .map_err(|e| crate::shared::error::internal(format!("Failed to read column names: {}", e)))?;
        let naming = ScriptNaming::load(&mut naming_tx, schema_id, table_definition_id).await?;
        naming_tx
            .rollback()
            .await
            .map_err(|e| crate::shared::error::internal(format!("Failed to read column names: {}", e)))?;

        let scripts = get_scripts_for_table(&self.db_pool, schema_id, &request.table_name)
            .await
            .map_err(|e| crate::shared::error::internal(format!("Failed to fetch table scripts: {}", e)))?;

        let mut out = Vec::with_capacity(scripts.len());
        for script in scripts {
            let deps = get_dependencies_for_script(&self.db_pool, script.id)
                .await
                .map_err(|e| {
                    crate::shared::error::internal(format!(
                        "Failed to fetch dependencies for script {}: {}",
                        script.id, e
                    ))
                })?;

            let mut dependencies = Vec::with_capacity(deps.len());
            for dep in deps {
                let target_table = dep.target_table_name.clone();
                // A dependency's column belongs to the table it points at, and
                // its first argument is a link on the table the script is on.
                // Both are stored by real name and both are named back here.
                let (column, operation, via_table, name_in_script) = match dep.context {
                    Some(ScriptDependencyContext::ColumnAccess {
                        column,
                        name_in_script,
                    }) => (
                        naming.column_to_alias(&target_table, &column)?,
                        String::new(),
                        String::new(),
                        naming.anchor_to_alias(&name_in_script)?,
                    ),
                    Some(ScriptDependencyContext::QuantityEffect {
                        operation,
                        column,
                        name_in_script,
                    }) => (
                        naming.column_to_alias(&target_table, &column)?,
                        operation,
                        String::new(),
                        naming.anchor_to_alias(&name_in_script)?,
                    ),
                    // An aggregate names a table, which has no alias to restore.
                    Some(ScriptDependencyContext::RelatedAggregate {
                        operation,
                        column,
                        via_table,
                        ..
                    }) => {
                        let column = match column {
                            Some(column) => naming.column_to_alias(&target_table, &column)?,
                            None => String::new(),
                        };
                        (column, operation, via_table, target_table.clone())
                    }
                    None => (
                        String::new(),
                        String::new(),
                        String::new(),
                        target_table.clone(),
                    ),
                };

                dependencies.push(ScriptDependency {
                    target_table: dep.target_table_name,
                    dependency_type: dep.dependency_type,
                    column,
                    operation,
                    via_table,
                    link_column: dep.link_column.unwrap_or_default(),
                    name_in_script,
                });
            }

            out.push(StoredTableScript {
                id: script.id,
                target_column: naming.own_column_to_alias(&script.target_column)?,
                target_column_type: script.target_column_type,
                script: naming.to_alias(&script.script)?,
                description: script.description.unwrap_or_default(),
                dependencies,
            });
        }

        Ok(Response::new(GetTableScriptsResponse { scripts: out }))
    }
}

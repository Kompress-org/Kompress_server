// src/server/services/table_script_service.rs
use crate::table_script::handlers::dependency_analyzer::ScriptDependencyContext;
use crate::table_script::handlers::{hydrate_script_dependencies, post_table_script};
use crate::table_script::repo::{get_dependencies_for_script, get_scripts_for_table};
use common::proto::komp_ac::table_script::{
    table_script_server::TableScript, GetTableScriptsRequest, GetTableScriptsResponse,
    HydrateScriptDependenciesRequest, HydrateScriptDependenciesResponse, PostTableScriptRequest,
    ScriptDependency, StoredTableScript, TableScriptResponse,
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

            let mut dependencies = deps
                .into_iter()
                .map(|dep| {
                    let (column, operation, via_table) = match dep.context {
                        Some(ScriptDependencyContext::ColumnAccess { column }) => {
                            (column, String::new(), String::new())
                        }
                        Some(ScriptDependencyContext::RelatedAggregate {
                            operation,
                            column,
                            via_table,
                            ..
                        }) => (column.unwrap_or_default(), operation, via_table),
                        None => (String::new(), String::new(), String::new()),
                    };

                    ScriptDependency {
                        target_table: dep.target_table_name,
                        dependency_type: dep.dependency_type,
                        column,
                        query_fragment: String::new(),
                        operation,
                        via_table,
                        from_currency: String::new(),
                        to_currency: String::new(),
                        source: String::new(),
                        as_of_date: String::new(),
                    }
                })
                .collect::<Vec<_>>();
            let fx_dependencies = sqlx::query(
                r#"SELECT from_currency, to_currency, source, as_of_date
                   FROM script_fx_dependencies
                   WHERE script_id = $1
                   ORDER BY id"#,
            )
            .bind(script.id)
            .fetch_all(&self.db_pool)
            .await
            .map_err(|error| {
                Status::internal(format!(
                    "Failed to fetch FX dependencies for script {}: {}",
                    script.id, error
                ))
            })?;
            for dependency in fx_dependencies {
                let from_currency: String = sqlx::Row::try_get(&dependency, "from_currency")
                    .map_err(|error| Status::internal(format!("Invalid FX dependency: {}", error)))?;
                let to_currency: String = sqlx::Row::try_get(&dependency, "to_currency")
                    .map_err(|error| Status::internal(format!("Invalid FX dependency: {}", error)))?;
                let source: String = sqlx::Row::try_get(&dependency, "source")
                    .map_err(|error| Status::internal(format!("Invalid FX dependency: {}", error)))?;
                let as_of_date: Option<chrono::NaiveDate> =
                    sqlx::Row::try_get(&dependency, "as_of_date")
                        .map_err(|error| Status::internal(format!("Invalid FX dependency: {}", error)))?;
                dependencies.push(ScriptDependency {
                    target_table: String::new(),
                    dependency_type: "fx_conversion".to_string(),
                    column: String::new(),
                    query_fragment: String::new(),
                    operation: String::new(),
                    via_table: String::new(),
                    from_currency,
                    to_currency,
                    source,
                    as_of_date: as_of_date.map(|date| date.to_string()).unwrap_or_default(),
                });
            }

            out.push(StoredTableScript {
                id: script.id,
                target_column: script.target_column,
                target_column_type: script.target_column_type,
                script: script.script,
                description: script.description.unwrap_or_default(),
                dependencies,
                recompute_on_dependency_change: script.recompute_on_dependency_change,
            });
        }

        Ok(Response::new(GetTableScriptsResponse { scripts: out }))
    }
}

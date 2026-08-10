use sqlx::PgPool;
use tonic::Status;

use common::proto::komp_ac::table_script::{
    GetTableScriptsRequest, GetTableScriptsResponse, ScriptDependency, StoredTableScript,
};

use crate::script_support::naming::ScriptNaming;
use crate::table_script::dependencies::ScriptDependencyContext;
use crate::table_script::repo::{get_dependencies_for_script, get_scripts_for_table};

pub async fn get_table_scripts(
    db_pool: &PgPool,
    request: GetTableScriptsRequest,
) -> Result<GetTableScriptsResponse, Status> {
    let schema = sqlx::query!(
        "SELECT id FROM schemas WHERE name = $1",
        request.profile_name
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Profile lookup error: {error}")))?;

    let schema_id = schema
        .ok_or_else(|| Status::not_found("Profile not found"))?
        .id;

    let table_definition_id = sqlx::query_scalar!(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2",
        schema_id,
        request.table_name
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup error: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;

    // Scripts are kept in real column names. Nothing outside the server has
    // ever heard of those, so every one of them is named back here.
    let mut naming_tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to read column names: {error}")))?;
    let naming = ScriptNaming::load(&mut naming_tx, schema_id, table_definition_id).await?;
    naming_tx
        .rollback()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to read column names: {error}")))?;

    let scripts = get_scripts_for_table(db_pool, schema_id, &request.table_name)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to fetch table scripts: {error}")))?;

    let mut stored_scripts = Vec::with_capacity(scripts.len());
    for script in scripts {
        let dependencies = get_dependencies_for_script(db_pool, script.id)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to fetch dependencies for script {}: {error}",
                    script.id
                ))
            })?;

        let mut response_dependencies = Vec::with_capacity(dependencies.len());
        for dependency in dependencies {
            let target_table = dependency.target_table_name.clone();
            // A dependency's column belongs to the table it points at, and
            // its first argument is a link on the table the script is on.
            // Both are stored by real name and both are named back here.
            let (column, operation, via_table, name_in_script) = match dependency.context {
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

            response_dependencies.push(ScriptDependency {
                target_table: dependency.target_table_name,
                dependency_type: dependency.dependency_type,
                column,
                operation,
                via_table,
                link_column: dependency.link_column.unwrap_or_default(),
                name_in_script,
            });
        }

        stored_scripts.push(StoredTableScript {
            id: script.id,
            target_column: naming.own_column_to_alias(&script.target_column)?,
            target_column_type: script.target_column_type,
            script: naming.to_alias(&script.script)?,
            description: script.description.unwrap_or_default(),
            dependencies: response_dependencies,
        });
    }

    Ok(GetTableScriptsResponse {
        scripts: stored_scripts,
    })
}

use sqlx::PgPool;
use tonic::Status;

use common::proto::kompress::table_script::{
    GetTableScriptsRequest, GetTableScriptsResponse, ScriptDependency, StoredTableScript,
};

use crate::script_support::naming::ScriptNaming;
use crate::table_script::dependencies::ScriptDependencyContext;
use crate::table_script::repo::{get_dependencies_for_script, get_scripts_for_table};

pub async fn get_table_scripts(
    db_pool: &PgPool,
    request: GetTableScriptsRequest,
) -> Result<GetTableScriptsResponse, Status> {
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        &request.table_name,
    )
    .await?;
    let schema_id = resolved.schema_id;
    let table_definition_id = resolved.table_definition_id;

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

    let scripts = get_scripts_for_table(db_pool, schema_id, &resolved.table_name)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to fetch table scripts: {error}"))
        })?;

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
            let presence_only = matches!(
                &dependency.context,
                ScriptDependencyContext::ColumnAccess { presence_only: true, .. }
            );
            // A dependency's column belongs to the table it points at, and
            // its first argument is a link on the table the script is on.
            // Both are stored by real name and both are named back here.
            let (column, operation, via_table, name_in_script) = match dependency.context {
                ScriptDependencyContext::ColumnAccess {
                    column,
                    name_in_script,
                    ..
                } => (
                    naming.column_to_alias(&target_table, &column)?,
                    None,
                    String::new(),
                    if dependency.link_column.is_some() {
                        naming.link_anchor_to_alias(&name_in_script)?
                    } else {
                        target_table.clone()
                    },
                ),
                ScriptDependencyContext::LedgerEffect {
                    operation,
                    column,
                    name_in_script,
                } => (
                    naming.column_to_alias(&target_table, &column)?,
                    Some(common::proto::kompress::table_script::script_dependency::Operation::LedgerOperation(
                        common::proto::kompress::table_script::LedgerEffectOperation::from(operation).into(),
                    )),
                    String::new(),
                    naming.link_anchor_to_alias(&name_in_script)?,
                ),
                // An aggregate names a table, which has no alias to restore.
                ScriptDependencyContext::RelatedAggregate {
                    operation,
                    column,
                    via_table,
                    ..
                } => {
                    let column = match column {
                        Some(column) => naming.column_to_alias(&target_table, &column)?,
                        None => String::new(),
                    };
                    (column, Some(common::proto::kompress::table_script::script_dependency::Operation::AggregateOperation(
                        common::proto::kompress::table_script::AggregateOperation::from(operation).into(),
                    )), via_table, target_table.clone())
                }
            };

            response_dependencies.push(ScriptDependency {
                target_table: dependency.target_table_name,
                dependency_type: common::proto::kompress::table_script::ScriptDependencyKind::from(
                    dependency.dependency_type,
                )
                .into(),
                column,
                operation,
                via_table,
                link_column: dependency.link_column.unwrap_or_default(),
                name_in_script,
                presence_only,
            });
        }

        stored_scripts.push(StoredTableScript {
            id: script.id,
            target_column: naming.own_column_to_alias(&script.target_column)?,
            target_column_type: script.target_column_type.to_string(),
            script: naming.to_alias(&script.script)?,
            description: script.description.unwrap_or_default(),
            dependencies: response_dependencies,
            enforcement: script.enforcement.to_proto(),
            display_equation: script.display_equation.unwrap_or_default(),
        });
    }

    Ok(GetTableScriptsResponse {
        scripts: stored_scripts,
    })
}

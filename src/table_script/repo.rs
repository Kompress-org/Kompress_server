// src/table_script/repo.rs
use anyhow::Result;
use sqlx::PgPool;

use crate::table_script::handlers::dependency_analyzer::ScriptDependencyContext;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TableScriptRecord {
    pub id: i64,
    pub target_column: String,
    pub target_column_type: String,
    pub script: String,
    pub description: Option<String>,
    pub recompute_on_dependency_change: bool,
}

#[derive(Debug, Clone)]
pub struct ScriptDependencyRecord {
    pub script_id: i64,
    pub source_table_id: i64,
    pub target_table_id: i64,
    pub target_table_name: String,
    pub dependency_type: String,
    pub context: Option<ScriptDependencyContext>,
}

pub async fn get_dependencies_for_script(
    db: &PgPool,
    script_id: i64,
) -> Result<Vec<ScriptDependencyRecord>> {
    let rows = sqlx::query!(
        r#"
        SELECT sd.script_id, sd.source_table_id, sd.target_table_id, td.table_name as target_table_name, sd.dependency_type, sd.context_info
        FROM script_dependencies sd
        JOIN table_definitions td ON td.id = sd.target_table_id
        WHERE script_id = $1
        ORDER BY sd.source_table_id, sd.target_table_id
        "#,
        script_id
    )
    .fetch_all(db)
    .await?;

    let mut out = Vec::new();
    for r in rows {
        let context = match r.context_info {
            Some(value) => Some(serde_json::from_value::<ScriptDependencyContext>(value)?),
            None => None,
        };

        out.push(ScriptDependencyRecord {
            script_id: r.script_id,
            source_table_id: r.source_table_id,
            target_table_id: r.target_table_id,
            target_table_name: r.target_table_name,
            dependency_type: r.dependency_type,
            context,
        });
    }

    Ok(out)
}

pub async fn get_scripts_for_table(
    db: &PgPool,
    schema_id: i64,
    table_name: &str,
) -> Result<Vec<TableScriptRecord>> {
    sqlx::query_as::<_, TableScriptRecord>(
        r#"
        SELECT id, target_column, target_column_type, script, description,
               recompute_on_dependency_change
        FROM table_scripts
        WHERE schema_id = $1 AND target_table = $2
        UNION ALL
        SELECT posting.id, '' AS target_column, 'POSTING' AS target_column_type,
               posting.script, posting.description,
               FALSE AS recompute_on_dependency_change
        FROM table_posting_scripts posting
        JOIN table_definitions owner ON owner.id = posting.table_definition_id
        WHERE owner.schema_id = $1
          AND owner.table_name = $2
          AND posting.trigger_kind = 'after_insert'
          AND posting.active = TRUE
        ORDER BY target_column
        "#,
    )
    .bind(schema_id)
    .bind(table_name)
    .fetch_all(db)
    .await
    .map_err(Into::into)
}

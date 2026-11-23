// src/table_script/repo.rs
use anyhow::Result;
use sqlx::PgPool;

use crate::table_script::dependencies::{DependencyKind, ScriptDependencyContext};

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TableScriptRecord {
    pub id: i64,
    pub target_column: String,
    #[sqlx(try_from = "String")]
    pub target_column_type: common::field_type::FieldType,
    pub script: String,
    pub description: Option<String>,
    #[sqlx(try_from = "String")]
    pub enforcement: common::blueprint::ScriptEnforcement,
}

#[derive(Debug, Clone)]
pub struct ScriptDependencyRecord {
    pub script_id: i64,
    pub source_table_id: i64,
    pub target_table_id: i64,
    pub target_table_name: String,
    /// The link this dependency travels, by the name it currently carries.
    /// `None` for a self-reference or an aggregate, neither of which travels a
    /// single link.
    pub link_column: Option<String>,
    pub dependency_type: DependencyKind,
    pub context: ScriptDependencyContext,
}

pub async fn get_dependencies_for_script(
    db: &PgPool,
    script_id: i64,
) -> Result<Vec<ScriptDependencyRecord>> {
    let rows = sqlx::query_as::<_, (i64, i64, i64, String, Option<String>, String, Option<serde_json::Value>)>(
        r#"
        SELECT sd.script_id, sd.source_table_id, sd.target_table_id,
               td.table_name as target_table_name,
               link_column.display_name AS link_column,
               sd.dependency_type, sd.context_info
        FROM script_dependencies sd
        JOIN active_table_definitions td ON td.id = sd.target_table_id
        LEFT JOIN table_definition_columns link_column ON link_column.id = sd.link_column_id
        WHERE script_id = $1
        ORDER BY sd.source_table_id, sd.target_table_id
        "#,
    )
    .bind(script_id)
    .fetch_all(db)
    .await?;

    let mut out = Vec::new();
    for (script_id, source_table_id, target_table_id, target_table_name, link_column, dependency_type, context_info) in rows {
        let context = serde_json::from_value::<ScriptDependencyContext>(
            context_info
                .ok_or_else(|| anyhow::anyhow!("Script dependency is missing its context"))?,
        )?;
        let dependency_type: DependencyKind = dependency_type.parse()?;
        if context.kind() != dependency_type {
            anyhow::bail!("Script dependency kind does not match its context");
        }

        out.push(ScriptDependencyRecord {
            script_id,
            source_table_id,
            target_table_id,
            target_table_name,
            link_column,
            dependency_type,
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
        SELECT id, target_column, target_column_type, script, description, enforcement
        FROM table_scripts
        WHERE schema_id = $1 AND target_table = $2
        ORDER BY target_column
        "#,
    )
    .bind(schema_id)
    .bind(table_name)
    .fetch_all(db)
    .await
    .map_err(Into::into)
}

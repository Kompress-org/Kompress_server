// src/table_script/repo.rs
use anyhow::Result;
use sqlx::PgPool;

use crate::table_script::dependencies::{DependencyKind, ScriptDependencyContext};

#[derive(Debug, Clone)]
pub struct TableScriptRecord {
    pub id: i64,
    pub target_column: String,
    pub target_column_type: common::field_type::FieldType,
    pub script: String,
    pub description: Option<String>,
    pub display_equation: Option<String>,
    pub enforcement: common::blueprint::ScriptEnforcement,
    pub applies_after_id: i64,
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
    let rows = sqlx::query!(
        r#"
        SELECT sd.script_id, sd.source_table_id, sd.target_table_id,
               td.table_name AS target_table_name,
               link_column.display_name AS "link_column?",
               sd.dependency_type, sd.context_info
        FROM script_dependencies sd
        JOIN table_definitions td ON td.id = sd.target_table_id AND td.deleted = FALSE
        LEFT JOIN table_definition_columns link_column ON link_column.id = sd.link_column_id
        WHERE script_id = $1
        ORDER BY sd.source_table_id, sd.target_table_id
        "#,
        script_id,
    )
    .fetch_all(db)
    .await?;

    let mut out = Vec::new();
    for row in rows {
        let context = serde_json::from_value::<ScriptDependencyContext>(
            row.context_info
                .ok_or_else(|| anyhow::anyhow!("Script dependency is missing its context"))?,
        )?;
        let dependency_type: DependencyKind = row.dependency_type.parse()?;
        if context.kind() != dependency_type {
            anyhow::bail!("Script dependency kind does not match its context");
        }

        out.push(ScriptDependencyRecord {
            script_id: row.script_id,
            source_table_id: row.source_table_id,
            target_table_id: row.target_table_id,
            target_table_name: row.target_table_name,
            link_column: row.link_column,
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
    let rows = sqlx::query!(
        r#"
        SELECT id, target_column, target_column_type, script, description, display_equation,
               enforcement, applies_after_id
        FROM table_scripts
        WHERE schema_id = $1 AND target_table = $2
        ORDER BY target_column
        "#,
        schema_id,
        table_name,
    )
    .fetch_all(db)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(TableScriptRecord {
                id: row.id,
                target_column: row.target_column,
                target_column_type: row.target_column_type.try_into()?,
                script: row.script,
                description: row.description,
                display_equation: row.display_equation,
                enforcement: row.enforcement.try_into()?,
                applies_after_id: row.applies_after_id,
            })
        })
        .collect()
}

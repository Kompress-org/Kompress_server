// src/table_script/repo.rs
use anyhow::Result;
use sqlx::PgPool;

use crate::table_script::handlers::dependency_analyzer::ScriptDependencyContext;

#[derive(Debug, Clone)]
pub struct ScriptDependencyRecord {
    pub script_id: i64,
    pub source_table_id: i64,
    pub target_table_id: i64,
    pub dependency_type: String,
    pub context: Option<ScriptDependencyContext>,
}

pub async fn get_dependencies_for_script(
    db: &PgPool,
    script_id: i64,
) -> Result<Vec<ScriptDependencyRecord>> {
    let rows = sqlx::query!(
        r#"
        SELECT script_id, source_table_id, target_table_id, dependency_type, context_info
        FROM script_dependencies
        WHERE script_id = $1
        ORDER BY source_table_id, target_table_id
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
            dependency_type: r.dependency_type,
            context,
        });
    }

    Ok(out)
}

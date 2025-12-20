// src/table_validation/repo.rs

use anyhow::Result;
use serde_json::Value;
use sqlx::PgPool;

pub struct ValidationRuleRow {
    pub data_key: String,
    pub config: Value,
}

pub async fn get_table_def_id(db: &PgPool, profile_name: &str, table_name: &str) -> Result<i64> {
    let rec = sqlx::query!(
        r#"
        SELECT td.id
        FROM table_definitions td
        JOIN schemas s ON td.schema_id = s.id
        WHERE s.name = $1 AND td.table_name = $2
        "#,
        profile_name,
        table_name
    )
    .fetch_one(db)
    .await?;

    Ok(rec.id)
}

pub async fn get_validations(db: &PgPool, table_def_id: i64) -> Result<Vec<ValidationRuleRow>> {
    let rows = sqlx::query!(
        r#"
        SELECT data_key, config
        FROM table_validation_rules
        WHERE table_def_id = $1
        "#,
        table_def_id
    )
    .fetch_all(db)
    .await?;

    Ok(rows
        .into_iter()
        .map(|r| ValidationRuleRow {
            data_key: r.data_key,
            config: r.config,
        })
        .collect())
}

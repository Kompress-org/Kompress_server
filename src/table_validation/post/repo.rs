// src/table_validation/repo.rs

use anyhow::Result;
use serde_json::Value;
use sqlx::{PgPool, Row};

pub struct ValidationRuleRow {
    pub data_key: String,
    pub config: Value,
}

pub struct ReusableValidationRuleRow {
    pub name: String,
    pub description: Option<String>,
    pub config: Value,
}

pub struct ValidationSetRow {
    pub name: String,
    pub description: Option<String>,
    pub rule_names: Vec<String>,
    pub configs: Vec<Value>,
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

pub async fn get_schema_id(db: &PgPool, profile_name: &str) -> Result<i64> {
    let rec = sqlx::query!("SELECT id FROM schemas WHERE name = $1", profile_name)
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

pub async fn upsert_reusable_rule(
    db: &PgPool,
    schema_id: i64,
    name: &str,
    description: Option<&str>,
    config: Value,
) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO validation_rule_definitions (
            schema_id, name, description, config, updated_at
        )
        VALUES ($1, $2, $3, $4, now())
        ON CONFLICT (schema_id, name)
        DO UPDATE SET
            description = EXCLUDED.description,
            config = EXCLUDED.config,
            updated_at = now()
        "#,
    )
    .bind(schema_id)
    .bind(name)
    .bind(description)
    .bind(config)
    .execute(db)
    .await?;

    Ok(())
}

pub async fn list_reusable_rules(
    db: &PgPool,
    schema_id: i64,
) -> Result<Vec<ReusableValidationRuleRow>> {
    let rows = sqlx::query(
        r#"
        SELECT name, description, config
        FROM validation_rule_definitions
        WHERE schema_id = $1
        ORDER BY name
        "#,
    )
    .bind(schema_id)
    .fetch_all(db)
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| ReusableValidationRuleRow {
            name: row.get("name"),
            description: row.get("description"),
            config: row.get("config"),
        })
        .collect())
}

pub async fn delete_reusable_rule(db: &PgPool, schema_id: i64, name: &str) -> Result<u64> {
    let result = sqlx::query(
        r#"
        DELETE FROM validation_rule_definitions
        WHERE schema_id = $1 AND name = $2
        "#,
    )
    .bind(schema_id)
    .bind(name)
    .execute(db)
    .await?;

    Ok(result.rows_affected())
}

pub async fn upsert_validation_set(
    db: &PgPool,
    schema_id: i64,
    name: &str,
    description: Option<&str>,
    rule_names: &[String],
) -> Result<()> {
    let mut tx = db.begin().await?;

    let set_id: i64 = sqlx::query(
        r#"
        INSERT INTO validation_sets (
            schema_id, name, description, updated_at
        )
        VALUES ($1, $2, $3, now())
        ON CONFLICT (schema_id, name)
        DO UPDATE SET
            description = EXCLUDED.description,
            updated_at = now()
        RETURNING id
        "#,
    )
    .bind(schema_id)
    .bind(name)
    .bind(description)
    .fetch_one(&mut *tx)
    .await?
    .get("id");

    sqlx::query("DELETE FROM validation_set_rules WHERE set_id = $1")
        .bind(set_id)
        .execute(&mut *tx)
        .await?;

    for (position, rule_name) in rule_names.iter().enumerate() {
        let rule_id: i64 = sqlx::query(
            r#"
            SELECT id
            FROM validation_rule_definitions
            WHERE schema_id = $1 AND name = $2
            "#,
        )
        .bind(schema_id)
        .bind(rule_name)
        .fetch_one(&mut *tx)
        .await?
        .get("id");

        sqlx::query(
            r#"
            INSERT INTO validation_set_rules (set_id, rule_id, position)
            VALUES ($1, $2, $3)
            "#,
        )
        .bind(set_id)
        .bind(rule_id)
        .bind(position as i32)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(())
}

pub async fn list_validation_sets(db: &PgPool, schema_id: i64) -> Result<Vec<ValidationSetRow>> {
    let rows = sqlx::query(
        r#"
        SELECT
            vs.name,
            vs.description,
            COALESCE(array_agg(vrd.name ORDER BY vsr.position) FILTER (WHERE vrd.id IS NOT NULL), '{}') AS rule_names,
            COALESCE(jsonb_agg(vrd.config ORDER BY vsr.position) FILTER (WHERE vrd.id IS NOT NULL), '[]'::jsonb) AS configs
        FROM validation_sets vs
        LEFT JOIN validation_set_rules vsr ON vsr.set_id = vs.id
        LEFT JOIN validation_rule_definitions vrd ON vrd.id = vsr.rule_id
        WHERE vs.schema_id = $1
        GROUP BY vs.id, vs.name, vs.description
        ORDER BY vs.name
        "#,
    )
    .bind(schema_id)
    .fetch_all(db)
    .await?;

    rows.into_iter()
        .map(|row| {
            let configs_json: Value = row.get("configs");
            let configs = serde_json::from_value(configs_json)?;

            Ok(ValidationSetRow {
                name: row.get("name"),
                description: row.get("description"),
                rule_names: row.get("rule_names"),
                configs,
            })
        })
        .collect()
}

pub async fn get_validation_set(
    db: &PgPool,
    schema_id: i64,
    name: &str,
) -> Result<Option<ValidationSetRow>> {
    let row = sqlx::query(
        r#"
        SELECT
            vs.name,
            vs.description,
            COALESCE(array_agg(vrd.name ORDER BY vsr.position) FILTER (WHERE vrd.id IS NOT NULL), '{}') AS rule_names,
            COALESCE(jsonb_agg(vrd.config ORDER BY vsr.position) FILTER (WHERE vrd.id IS NOT NULL), '[]'::jsonb) AS configs
        FROM validation_sets vs
        LEFT JOIN validation_set_rules vsr ON vsr.set_id = vs.id
        LEFT JOIN validation_rule_definitions vrd ON vrd.id = vsr.rule_id
        WHERE vs.schema_id = $1 AND vs.name = $2
        GROUP BY vs.id, vs.name, vs.description
        "#,
    )
    .bind(schema_id)
    .bind(name)
    .fetch_optional(db)
    .await?;

    row.map(|row| {
        let configs_json: Value = row.get("configs");
        let configs = serde_json::from_value(configs_json)?;

        Ok(ValidationSetRow {
            name: row.get("name"),
            description: row.get("description"),
            rule_names: row.get("rule_names"),
            configs,
        })
    })
    .transpose()
}

pub async fn delete_validation_set(db: &PgPool, schema_id: i64, name: &str) -> Result<u64> {
    let result = sqlx::query(
        r#"
        DELETE FROM validation_sets
        WHERE schema_id = $1 AND name = $2
        "#,
    )
    .bind(schema_id)
    .bind(name)
    .execute(db)
    .await?;

    Ok(result.rows_affected())
}

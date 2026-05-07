// src/table_validation/repo.rs

use anyhow::Result;
use serde_json::Value;
use sqlx::{PgPool, Row};

pub struct ValidationRuleRow {
    pub data_key: String,
    pub config: Value,
}

pub struct ReusableValidationRuleRow {
    pub id: i64,
    pub name: String,
    pub description: Option<String>,
    pub config: Value,
}

pub enum ValidationSetItemInput {
    GlobalRuleName(String),
    GlobalRuleId(i64),
    InlineRule {
        name: Option<String>,
        description: Option<String>,
        config: Value,
    },
}

pub enum ValidationSetItemRow {
    GlobalRule {
        id: i64,
        name: String,
        description: Option<String>,
        config: Value,
        position: i32,
    },
    InlineRule {
        name: Option<String>,
        description: Option<String>,
        config: Value,
        position: i32,
    },
}

pub struct ValidationSetRow {
    pub name: String,
    pub description: Option<String>,
    pub items: Vec<ValidationSetItemRow>,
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
        SELECT id, name, description, config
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
            id: row.get("id"),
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
    items: &[ValidationSetItemInput],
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

    for (position, item) in items.iter().enumerate() {
        match item {
            ValidationSetItemInput::GlobalRuleName(rule_name) => {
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

                insert_global_set_item(&mut tx, set_id, rule_id, position as i32).await?;
            }
            ValidationSetItemInput::GlobalRuleId(rule_id) => {
                let rule_id: i64 = sqlx::query(
                    r#"
                    SELECT id
                    FROM validation_rule_definitions
                    WHERE schema_id = $1 AND id = $2
                    "#,
                )
                .bind(schema_id)
                .bind(rule_id)
                .fetch_one(&mut *tx)
                .await?
                .get("id");

                insert_global_set_item(&mut tx, set_id, rule_id, position as i32).await?;
            }
            ValidationSetItemInput::InlineRule {
                name,
                description,
                config,
            } => {
                sqlx::query(
                    r#"
                    INSERT INTO validation_set_rules (
                        set_id, item_kind, position, inline_name, inline_description, inline_config
                    )
                    VALUES ($1, 'inline_rule', $2, $3, $4, $5)
                    "#,
                )
                .bind(set_id)
                .bind(position as i32)
                .bind(name)
                .bind(description)
                .bind(config)
                .execute(&mut *tx)
                .await?;
            }
        }
    }

    tx.commit().await?;
    Ok(())
}

async fn insert_global_set_item(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    set_id: i64,
    rule_id: i64,
    position: i32,
) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO validation_set_rules (set_id, item_kind, rule_id, position)
        VALUES ($1, 'global_rule', $2, $3)
        "#,
    )
    .bind(set_id)
    .bind(rule_id)
    .bind(position)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

pub async fn list_validation_sets(db: &PgPool, schema_id: i64) -> Result<Vec<ValidationSetRow>> {
    let rows = sqlx::query(
        r#"
        SELECT
            vs.name,
            vs.description,
            vsr.position,
            vsr.item_kind,
            vrd.id AS global_rule_id,
            vrd.name AS global_rule_name,
            vrd.description AS global_rule_description,
            vrd.config AS global_config,
            vsr.inline_name,
            vsr.inline_description,
            vsr.inline_config
        FROM validation_sets vs
        LEFT JOIN validation_set_rules vsr ON vsr.set_id = vs.id
        LEFT JOIN validation_rule_definitions vrd
            ON vrd.id = vsr.rule_id AND vrd.schema_id = vs.schema_id
        WHERE vs.schema_id = $1
        ORDER BY vs.name, vsr.position
        "#,
    )
    .bind(schema_id)
    .fetch_all(db)
    .await?;

    validation_set_rows_from_flat_rows(rows)
}

pub async fn get_validation_set(
    db: &PgPool,
    schema_id: i64,
    name: &str,
) -> Result<Option<ValidationSetRow>> {
    let rows = sqlx::query(
        r#"
        SELECT
            vs.name,
            vs.description,
            vsr.position,
            vsr.item_kind,
            vrd.id AS global_rule_id,
            vrd.name AS global_rule_name,
            vrd.description AS global_rule_description,
            vrd.config AS global_config,
            vsr.inline_name,
            vsr.inline_description,
            vsr.inline_config
        FROM validation_sets vs
        LEFT JOIN validation_set_rules vsr ON vsr.set_id = vs.id
        LEFT JOIN validation_rule_definitions vrd
            ON vrd.id = vsr.rule_id AND vrd.schema_id = vs.schema_id
        WHERE vs.schema_id = $1 AND vs.name = $2
        ORDER BY vsr.position
        "#,
    )
    .bind(schema_id)
    .bind(name)
    .fetch_all(db)
    .await?;

    let mut sets = validation_set_rows_from_flat_rows(rows)?;
    Ok(sets.pop())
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

fn validation_set_rows_from_flat_rows(rows: Vec<sqlx::postgres::PgRow>) -> Result<Vec<ValidationSetRow>> {
    let mut sets = Vec::new();

    for row in rows {
        let name: String = row.get("name");
        let description: Option<String> = row.get("description");

        if sets
            .last()
            .is_none_or(|set: &ValidationSetRow| set.name != name)
        {
            sets.push(ValidationSetRow {
                name: name.clone(),
                description,
                items: Vec::new(),
            });
        }

        let position: Option<i32> = row.get("position");
        let Some(position) = position else {
            continue;
        };

        let item_kind: String = row.get("item_kind");
        let item = match item_kind.as_str() {
            "global_rule" => ValidationSetItemRow::GlobalRule {
                id: row.get::<Option<i64>, _>("global_rule_id").ok_or_else(|| {
                    anyhow::anyhow!("Validation set references a missing global rule")
                })?,
                name: row
                    .get::<Option<String>, _>("global_rule_name")
                    .ok_or_else(|| {
                        anyhow::anyhow!("Validation set references a missing global rule")
                    })?,
                description: row.get("global_rule_description"),
                config: row.get::<Option<Value>, _>("global_config").ok_or_else(|| {
                    anyhow::anyhow!("Validation set references a missing global rule")
                })?,
                position,
            },
            "inline_rule" => ValidationSetItemRow::InlineRule {
                name: row.get("inline_name"),
                description: row.get("inline_description"),
                config: row.get::<Option<Value>, _>("inline_config").ok_or_else(|| {
                    anyhow::anyhow!("Validation set inline rule is missing config")
                })?,
                position,
            },
            _ => {
                return Err(anyhow::anyhow!(
                    "Validation set contains unknown item kind '{}'",
                    item_kind
                ));
            }
        };

        let set = sets
            .last_mut()
            .expect("set row should have been initialized before item push");
        set.items.push(item);
    }

    Ok(sets)
}

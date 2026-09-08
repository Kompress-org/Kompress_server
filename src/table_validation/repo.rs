// src/table_validation/repo.rs

use anyhow::Result;
use serde_json::Value;
use sqlx::{PgPool, Row};
use common::alias::canonical_alias;

#[derive(Clone, Copy, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
enum ValidationSetItemKind {
    GlobalRule,
    InlineRule,
}

pub struct ValidationRuleRow {
    pub data_key: String,
    pub display_name: Option<String>,
    pub config: Value,
    pub locked: bool,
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

pub async fn get_table_def_id(db: &PgPool, profile_name: &str, table_name: &str) -> Result<i64, tonic::Status> {
    Ok(crate::catalog::shared::table_resolution::resolve_visible_table(db, profile_name, table_name)
        .await?
        .table_definition_id)
}

pub async fn get_schema_id(db: &PgPool, profile_name: &str) -> Result<i64> {
    let rec = sqlx::query!("SELECT id FROM schemas WHERE name = $1", profile_name)
        .fetch_one(db)
        .await?;

    Ok(rec.id)
}

pub async fn get_validations(db: &PgPool, table_def_id: i64) -> Result<Vec<ValidationRuleRow>> {
    let rows = sqlx::query(
        r#"
        SELECT validation.data_key, column_meta.display_name, validation.config,
               validation.locked
        FROM table_validation_rules validation
        LEFT JOIN table_definition_columns column_meta
          ON column_meta.table_definition_id = validation.table_def_id
         AND column_meta.physical_name = validation.data_key
        WHERE validation.table_def_id = $1
        "#,
    )
    .bind(table_def_id)
    .fetch_all(db)
    .await?;

    Ok(rows
        .into_iter()
        .map(|r| ValidationRuleRow {
            data_key: r.get("data_key"),
            display_name: r.get("display_name"),
            config: r.get("config"),
            locked: r.get("locked"),
        })
        .collect())
}

pub async fn resolve_column_alias(
    db: &PgPool,
    table_def_id: i64,
    alias: &str,
) -> Result<Option<String>> {
    let rows = sqlx::query_as::<_, (String, String)>(
        r#"
        SELECT display_name, physical_name
        FROM table_definition_columns
        WHERE table_definition_id = $1
        "#,
    )
    .bind(table_def_id)
    .fetch_all(db)
    .await?;
    let canonical = canonical_alias(alias);
    Ok(rows
        .into_iter()
        .find(|(display_name, _)| canonical_alias(display_name) == canonical)
        .map(|(_, physical_name)| physical_name))
}

pub async fn is_field_validation_locked(
    db: &PgPool,
    table_def_id: i64,
    data_key: &str,
) -> Result<bool> {
    let locked = sqlx::query_scalar::<_, Option<bool>>(
        r#"
        SELECT locked
        FROM table_validation_rules
        WHERE table_def_id = $1 AND data_key = $2
        "#,
    )
    .bind(table_def_id)
    .bind(data_key)
    .fetch_optional(db)
    .await?
    .flatten()
    .unwrap_or(false);

    Ok(locked)
}

pub async fn has_locked_field_validations(db: &PgPool, table_def_id: i64) -> Result<bool> {
    let has_locked = sqlx::query_scalar::<_, bool>(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM table_validation_rules
            WHERE table_def_id = $1 AND locked = TRUE
        )
        "#,
    )
    .bind(table_def_id)
    .fetch_one(db)
    .await?;

    Ok(has_locked)
}

pub async fn lock_field_validation(
    db: &PgPool,
    table_def_id: i64,
    data_key: &str,
    config: Value,
) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO table_validation_rules (
            table_def_id, data_key, config, locked, updated_at
        )
        VALUES ($1, $2, $3, TRUE, now())
        ON CONFLICT (table_def_id, data_key)
        DO UPDATE SET
            locked = TRUE,
            updated_at = now()
        "#,
    )
    .bind(table_def_id)
    .bind(data_key)
    .bind(config)
    .execute(db)
    .await?;

    Ok(())
}

pub async fn upsert_reusable_rule(
    db: &PgPool,
    name: &str,
    description: Option<&str>,
    config: Value,
) -> Result<()> {
    sqlx::query(
        r#"
        INSERT INTO validation_rule_definitions (
            schema_id, name, description, config, updated_at
        )
        VALUES (NULL, $1, $2, $3, now())
        ON CONFLICT (name) WHERE schema_id IS NULL
        DO UPDATE SET
            description = EXCLUDED.description,
            config = EXCLUDED.config,
            updated_at = now()
        "#,
    )
    .bind(name)
    .bind(description)
    .bind(config)
    .execute(db)
    .await?;

    Ok(())
}

pub async fn list_reusable_rules(db: &PgPool) -> Result<Vec<ReusableValidationRuleRow>> {
    let rows = sqlx::query(
        r#"
        SELECT id, name, description, config
        FROM validation_rule_definitions
        WHERE schema_id IS NULL
        ORDER BY name
        "#,
    )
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

pub async fn delete_reusable_rule(db: &PgPool, name: &str) -> Result<u64> {
    let result = sqlx::query(
        r#"
        DELETE FROM validation_rule_definitions
        WHERE schema_id IS NULL AND name = $1
        "#,
    )
    .bind(name)
    .execute(db)
    .await?;

    Ok(result.rows_affected())
}

pub async fn upsert_validation_set(
    db: &PgPool,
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
        VALUES (NULL, $1, $2, now())
        ON CONFLICT (name) WHERE schema_id IS NULL
        DO UPDATE SET
            description = EXCLUDED.description,
            updated_at = now()
        RETURNING id
        "#,
    )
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
                    WHERE schema_id IS NULL AND name = $1
                    "#,
                )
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
                    WHERE schema_id IS NULL AND id = $1
                    "#,
                )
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

pub async fn list_validation_sets(db: &PgPool) -> Result<Vec<ValidationSetRow>> {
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
        LEFT JOIN validation_rule_definitions vrd ON vrd.id = vsr.rule_id
        WHERE vs.schema_id IS NULL
        ORDER BY vs.name, vsr.position
        "#,
    )
    .fetch_all(db)
    .await?;

    validation_set_rows_from_flat_rows(rows)
}

pub async fn get_validation_set(db: &PgPool, name: &str) -> Result<Option<ValidationSetRow>> {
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
        LEFT JOIN validation_rule_definitions vrd ON vrd.id = vsr.rule_id
        WHERE vs.schema_id IS NULL AND vs.name = $1
        ORDER BY vsr.position
        "#,
    )
    .bind(name)
    .fetch_all(db)
    .await?;

    let mut sets = validation_set_rows_from_flat_rows(rows)?;
    Ok(sets.pop())
}

pub async fn delete_validation_set(db: &PgPool, name: &str) -> Result<u64> {
    let result = sqlx::query(
        r#"
        DELETE FROM validation_sets
        WHERE schema_id IS NULL AND name = $1
        "#,
    )
    .bind(name)
    .execute(db)
    .await?;

    Ok(result.rows_affected())
}

fn validation_set_rows_from_flat_rows(
    rows: Vec<sqlx::postgres::PgRow>,
) -> Result<Vec<ValidationSetRow>> {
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

        let item_kind: ValidationSetItemKind = row.try_get("item_kind")?;
        let item = match item_kind {
            ValidationSetItemKind::GlobalRule => ValidationSetItemRow::GlobalRule {
                id: row.get::<Option<i64>, _>("global_rule_id").ok_or_else(|| {
                    anyhow::anyhow!("Validation set references a missing global rule")
                })?,
                name: row
                    .get::<Option<String>, _>("global_rule_name")
                    .ok_or_else(|| {
                        anyhow::anyhow!("Validation set references a missing global rule")
                    })?,
                description: row.get("global_rule_description"),
                config: row
                    .get::<Option<Value>, _>("global_config")
                    .ok_or_else(|| {
                        anyhow::anyhow!("Validation set references a missing global rule")
                    })?,
                position,
            },
            ValidationSetItemKind::InlineRule => ValidationSetItemRow::InlineRule {
                name: row.get("inline_name"),
                description: row.get("inline_description"),
                config: row
                    .get::<Option<Value>, _>("inline_config")
                    .ok_or_else(|| {
                        anyhow::anyhow!("Validation set inline rule is missing config")
                    })?,
                position,
            },
        };

        let set = sets
            .last_mut()
            .expect("set row should have been initialized before item push");
        set.items.push(item);
    }

    Ok(sets)
}

#[cfg(test)]
mod error_propagation_tests {
    #[tokio::test]
    async fn table_lookup_preserves_database_failure() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        pool.close().await;

        let status = super::get_table_def_id(&pool, "profile", "table").await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(status.message().contains("reference: "));
        let detail = std::error::Error::source(&status).unwrap().to_string();
        assert!(detail.contains(&sqlx::Error::PoolClosed.to_string()));
        assert!(!status.message().contains(&sqlx::Error::PoolClosed.to_string()));
    }
}

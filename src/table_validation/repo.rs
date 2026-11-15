// src/table_validation/repo.rs

use anyhow::Result;
use common::alias::canonical_alias;
use serde_json::Value;
use sqlx::{PgPool, Row};

use crate::column_types::storage::Storage;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequiredSettingSource {
    User,
    Reset,
    Unchanged,
    Module,
}

pub(crate) async fn lock_table(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
) -> Result<(), tonic::Status> {
    let _: i64 = sqlx::query_scalar(
        "SELECT id FROM table_definitions
         WHERE id = $1 AND deleted = FALSE FOR UPDATE",
    )
    .bind(table_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    crate::catalog::shared::features::require(
        &mut **tx,
        table_id,
        common::proto::komp_ac::table_definition::CatalogFeature::Validation,
    )
    .await
}

pub(crate) async fn store_field_validation(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    physical: &str,
    mut validation: common::proto::komp_ac::table_validation::FieldValidation,
    origin: RequiredSettingSource,
    declared_storage: Option<&crate::catalog::module_tables::table_spec::StorageSpec>,
) -> Result<i64, tonic::Status> {
    use super::config::{deserialize_field_validation, serialize_field_validation};
    use crate::table_definition::models::ColumnDeclaration;
    use tonic::Status;

    let table = sqlx::query(
        "SELECT definition.schema_id, owner.name AS profile, definition.table_name, definition.columns,
                definition.row_revision, definition.deleted, binding.storage
         FROM table_definitions definition JOIN schemas owner ON owner.id = definition.schema_id
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.id = $1 FOR UPDATE OF definition",
    ).bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    // Module registration also reaches retired tables, so the source comes from
    // the locked row rather than from a load that skips deleted tables.
    let mut source = crate::catalog::shared::table_source::from_metadata(
        table.try_get("schema_id").map_err(crate::error::internal)?,
        table.try_get("profile").map_err(crate::error::internal)?,
        table
            .try_get("table_name")
            .map_err(crate::error::internal)?,
        table.try_get("storage").map_err(crate::error::internal)?,
    )?;
    let linked_values: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definition_link_projections p JOIN table_definition_columns c ON c.id = p.output_column_id WHERE c.table_definition_id = $1)",
    ).bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    source.lookup = linked_values
        .then(|| crate::table_definition::operations::link_lookup::view_name(table_id));
    if let Some(storage) = declared_storage {
        source.storage = Some(storage.clone());
    }
    if origin != RequiredSettingSource::Module
        && table
            .try_get::<bool, _>("deleted")
            .map_err(crate::error::internal)?
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-b6946aa0eb35",
        ));
    }
    let (column_id, alias, field_type, hidden, generated, saved_override): (i64, String, String, bool, Option<String>, Option<bool>) = sqlx::query_as(
        "SELECT id, display_name, field_type, hidden_from_forms, generated_from_physical_column, module_required_override
         FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
    ).bind(table_id).bind(physical).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-a55ebfd6d2bb"))?;
    let field_type = common::field_type::FieldType::parse(&field_type)
        .map_err(crate::error::internal)?;
    let mut definitions: Vec<ColumnDeclaration> =
        serde_json::from_value(table.try_get("columns").map_err(crate::error::internal)?)
            .map_err(crate::error::internal)?;
    let definition = definitions
        .iter_mut()
        .find(|column| column.name == alias)
        .ok_or_else(|| crate::error::internal("Column definition is missing"))?;
    let old = sqlx::query_as::<_, (Value, bool)>(
        "SELECT config, locked FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2 FOR UPDATE",
    ).bind(table_id).bind(physical).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let current = old
        .as_ref()
        .map(|(config, _)| deserialize_field_validation(physical.into(), config.clone()))
        .transpose()
        .map_err(crate::error::internal)?;
    validation.data_key = physical.into();
    if origin == RequiredSettingSource::Unchanged {
        validation.required = current
            .as_ref()
            .map_or(definition.required, |current| current.required);
    }
    let requirement_changed = definition.required != validation.required
        || current.as_ref().map_or(validation.required, |current| {
            current.required != validation.required
        });
    if !validation.required
        && source.storage.as_ref().is_some_and(|storage| {
            storage
                .columns
                .iter()
                .any(|column| column.physical_name == physical && column.not_null)
        })
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-3f37f2420216",
            &[("v0", format!("{}", alias))],
        ));
    }
    if validation.required && hidden {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-af945969b0cc",
            &[("v0", format!("{}", alias))],
        ));
    }
    if requirement_changed {
        let restrictions = crate::capabilities::registry()
            .column_restrictions(&mut **tx, table_id)
            .await?;
        if !validation.required
            && restrictions
                .get(&column_id)
                .is_some_and(|policy| policy.required)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-bb9239aef9bc",
                &[("v0", format!("{}", alias))],
            ));
        }
        if origin != RequiredSettingSource::Module
            && (generated.is_some()
                || !crate::table_definition::models::column_semantics(&field_type, None).renameable)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-2db2e2e1a2d1",
                &[("v0", format!("{}", alias))],
            ));
        }
        if validation.required {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "LOCK TABLE {} IN SHARE MODE",
                source.physical_relation()
            )))
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            let quoted = crate::catalog::shared::schema_qualifier::quote_identifier(physical);
            let effective_type = declared_storage
                .and_then(|storage| {
                    storage
                        .columns
                        .iter()
                        .find(|column| column.physical_name == physical)
                })
                .map_or_else(|| Ok(field_type.clone()), |column| {
                    crate::catalog::module_tables::table_spec::storage_field_type(column.column_type)
                })?;
            let empty_text =
                if Storage::of(&effective_type) == Some(Storage::Text) {
                    format!(" OR {quoted} = ''")
                } else {
                    String::new()
                };
            let empty: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT EXISTS (SELECT 1 FROM {} catalog_rows WHERE deleted = FALSE AND ({quoted} IS NULL{empty_text}))",
                source.read_sql(),
            ))).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if empty {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-0a99174da663",
                    &[("v0", format!("{}", alias))],
                ));
            }
        }
    }
    let config = serialize_field_validation(&validation)?;
    let changed = old
        .as_ref()
        .is_none_or(|(previous, locked)| previous != &config || (!*locked && validation.locked));
    if changed
        && (old.as_ref().is_some_and(|(_, locked)| *locked)
            || current.as_ref().is_some_and(|current| current.locked))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-ffe21af3e171",
            &[("v0", format!("{}", alias))],
        ));
    }
    let required_override = match origin {
        RequiredSettingSource::User => Some(validation.required),
        RequiredSettingSource::Reset => None,
        _ => saved_override,
    };
    let override_changed = source.catalog_managed() && saved_override != required_override;
    let metadata_changed = definition.required != validation.required;
    definition.required = validation.required;
    if changed {
        sqlx::query(
            "INSERT INTO table_validation_rules (table_def_id, data_key, config, locked, updated_at)
             VALUES ($1, $2, $3, $4, now()) ON CONFLICT (table_def_id, data_key) DO UPDATE
             SET config = EXCLUDED.config, locked = table_validation_rules.locked OR EXCLUDED.locked, updated_at = now()",
        ).bind(table_id).bind(physical).bind(config).bind(validation.locked)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    if override_changed {
        sqlx::query(
            "UPDATE table_definition_columns SET module_required_override = $2 WHERE id = $1",
        )
        .bind(column_id)
        .bind(required_override)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    if changed || metadata_changed || override_changed {
        sqlx::query_scalar(
            "UPDATE table_definitions SET columns = $2 WHERE id = $1 RETURNING row_revision",
        )
        .bind(table_id)
        .bind(serde_json::to_value(definitions).map_err(crate::error::internal)?)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)
    } else {
        table
            .try_get("row_revision")
            .map_err(crate::error::internal)
    }
}

pub(crate) async fn restore_field_validation(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    physical: &str,
    config: Value,
    locked: bool,
) -> Result<(), tonic::Status> {
    crate::catalog::shared::features::require(
        &mut **tx,
        table_id,
        common::proto::komp_ac::table_definition::CatalogFeature::Validation,
    )
    .await?;
    let mut validation = super::config::deserialize_field_validation(physical.to_owned(), config)
        .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
    validation.locked = locked;
    let validation = super::config::validate_and_normalize_stored_field_validation(
        &mut **tx, table_id, physical, validation,
    )
    .await?;
    store_field_validation(
        tx,
        table_id,
        physical,
        validation,
        RequiredSettingSource::Unchanged,
        None,
    )
    .await?;
    Ok(())
}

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

pub async fn get_table_def_id(
    db: impl sqlx::PgExecutor<'_>,
    profile_name: &str,
    table_name: &str,
) -> Result<i64, tonic::Status> {
    Ok(
        crate::catalog::shared::table_resolution::resolve_visible_table(
            db,
            profile_name,
            table_name,
        )
        .await?
        .table_definition_id,
    )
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
    db: impl sqlx::PgExecutor<'_>,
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
    db: impl sqlx::PgExecutor<'_>,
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

pub async fn has_locked_field_validations(
    db: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
) -> Result<bool> {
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

pub async fn get_validation_set(
    db: impl sqlx::PgExecutor<'_>,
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

        let status = super::get_table_def_id(&pool, "profile", "table")
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(status.message().contains("reference: "));
        let detail = std::error::Error::source(&status).unwrap().to_string();
        assert!(detail.contains(&sqlx::Error::PoolClosed.to_string()));
        assert!(
            !status
                .message()
                .contains(&sqlx::Error::PoolClosed.to_string())
        );
    }
}

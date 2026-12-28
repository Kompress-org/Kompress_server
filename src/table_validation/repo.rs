// src/table_validation/repo.rs

use anyhow::Result;
use common::alias::canonical_alias;
use serde_json::Value;
use sqlx::PgPool;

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
    let _: i64 = sqlx::query_scalar!(
        "SELECT id FROM table_definitions
         WHERE id = $1 AND deleted = FALSE FOR UPDATE",
        table_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    crate::catalog::shared::features::require(
        &mut **tx,
        table_id,
        common::proto::kompress::table_definition::CatalogFeature::Validation,
    )
    .await
}

pub(crate) async fn store_field_validation(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    physical: &str,
    mut validation: common::proto::kompress::table_validation::FieldValidation,
    origin: RequiredSettingSource,
    declared_storage: Option<&crate::catalog::module_tables::table_spec::StorageSpec>,
) -> Result<i64, tonic::Status> {
    use super::config::{deserialize_field_validation, serialize_field_validation};
    use crate::table_definition::models::ColumnDeclaration;
    use tonic::Status;

    let table = sqlx::query!(
        r#"SELECT definition.schema_id, owner.name AS profile, definition.table_name, definition.columns,
                definition.row_revision, definition.deleted, binding.storage AS "storage?"
         FROM table_definitions definition JOIN schemas owner ON owner.id = definition.schema_id
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.id = $1 FOR UPDATE OF definition"#,
        table_id,
    ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    // Module registration also reaches retired tables, so the source comes from
    // the locked row rather than from a load that skips deleted tables.
    let mut source = crate::catalog::shared::table_source::from_metadata(
        table.schema_id,
        table.profile,
        table.table_name,
        table.storage,
    )?;
    if let Some(storage) = declared_storage {
        source.storage = Some(storage.clone());
    }
    let source = crate::catalog::shared::link_paths::load(&mut **tx, table_id, true, Some(source)).await?;
    if origin != RequiredSettingSource::Module && table.deleted {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-b6946aa0eb35",
        ));
    }
    let column = sqlx::query!(
        "SELECT id, display_name, field_type, hidden_from_forms, generated_from_physical_column, module_required_override
         FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
        table_id,
        physical,
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-a55ebfd6d2bb"))?;
    let column_id = column.id;
    let alias = column.display_name;
    let hidden = column.hidden_from_forms;
    let generated = column.generated_from_physical_column;
    let saved_override = column.module_required_override;
    let field_type = common::field_type::FieldType::parse(&column.field_type)
        .map_err(crate::error::internal)?;
    let mut definitions: Vec<ColumnDeclaration> =
        serde_json::from_value(table.columns)
            .map_err(crate::error::internal)?;
    let definition = definitions
        .iter_mut()
        .find(|column| column.name == alias)
        .ok_or_else(|| crate::error::internal("Column definition is missing"))?;
    let old = sqlx::query!(
        "SELECT config, locked FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2 FOR UPDATE",
        table_id,
        physical,
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let current = old
        .as_ref()
        .map(|row| deserialize_field_validation(physical.into(), row.config.clone()))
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
    if validation.required && field_type == common::field_type::FieldType::EinvoiceStatus {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-invoice-status-required"));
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
        if !matches!(
            origin,
            RequiredSettingSource::Module | RequiredSettingSource::Unchanged
        ) && (generated.is_some()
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
    super::config::omit_program_options(&field_type, &mut validation);
    let config = serialize_field_validation(&validation)?;
    let changed = old
        .as_ref()
        .is_none_or(|row| row.config != config || (!row.locked && validation.locked));
    if changed
        && (old.as_ref().is_some_and(|row| row.locked)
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
        sqlx::query!(
            "INSERT INTO table_validation_rules (table_def_id, data_key, config, locked, updated_at)
             VALUES ($1, $2, $3, $4, now()) ON CONFLICT (table_def_id, data_key) DO UPDATE
             SET config = EXCLUDED.config, locked = table_validation_rules.locked OR EXCLUDED.locked, updated_at = now()",
            table_id,
            physical,
            config,
            validation.locked,
        )
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    if override_changed {
        sqlx::query!(
            "UPDATE table_definition_columns SET module_required_override = $2 WHERE id = $1",
            column_id,
            required_override,
        )
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    if changed || metadata_changed || override_changed {
        sqlx::query_scalar!(
            "UPDATE table_definitions SET columns = $2 WHERE id = $1 RETURNING row_revision",
            table_id,
            serde_json::to_value(definitions).map_err(crate::error::internal)?,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)
    } else {
        Ok(table.row_revision)
    }
}

pub(crate) async fn restore_field_validation(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    physical: &str,
    config: Value,
    locked: bool,
    required: RequiredSettingSource,
) -> Result<(), tonic::Status> {
    crate::catalog::shared::features::require(
        &mut **tx,
        table_id,
        common::proto::kompress::table_definition::CatalogFeature::Validation,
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
        required,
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
    pub display_name: String,
    pub field_type: common::field_type::FieldType,
    pub config: Option<Value>,
    pub locked: bool,
}

impl ValidationRuleRow {
    pub fn validation(self) -> Result<common::proto::kompress::table_validation::FieldValidation, serde_json::Error> {
        let mut validation = match self.config {
            Some(config) => super::config::deserialize_field_validation(self.display_name, config)?,
            None => super::config::empty_field_validation(self.display_name),
        };
        validation.locked = self.locked;
        super::config::apply_program_options(&self.field_type, &mut validation);
        Ok(validation)
    }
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
    Ok(crate::catalog::repo::profiles::id_by_name(db, profile_name)
        .await
        .and_then(crate::catalog::repo::required)?)
}

pub async fn get_validations(db: impl sqlx::PgExecutor<'_>, table_def_id: i64) -> Result<Vec<ValidationRuleRow>> {
    let rows = sqlx::query!(
        r#"SELECT c.physical_name AS "data_key?", c.display_name AS "display_name?", c.field_type AS "field_type?",
                  v.config AS "config?", v.locked AS "locked?"
           FROM (SELECT physical_name, display_name, field_type, ordinal
                 FROM table_definition_columns WHERE table_definition_id = $1) c
           FULL JOIN (SELECT data_key, config, locked FROM table_validation_rules WHERE table_def_id = $1) v
             ON v.data_key = c.physical_name
           ORDER BY c.ordinal"#,
        table_def_id,
    )
    .fetch_all(db)
    .await?;
    let mut rules = Vec::new();
    for row in rows {
        let (Some(data_key), Some(display_name), Some(kind)) = (row.data_key, row.display_name, row.field_type) else {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-f195468051d5").into());
        };
        let field_type = crate::table_definition::models::decode_field_type(&kind, "field_type")?;
        if row.config.is_some() || crate::column_types::registry::program_options(&field_type).is_some() {
            rules.push(ValidationRuleRow {
                data_key, display_name, field_type, config: row.config, locked: row.locked.unwrap_or(false),
            });
        }
    }
    Ok(rules)
}

pub async fn resolve_column_alias(
    db: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
    alias: &str,
) -> Result<Option<String>> {
    Ok(resolve_column(db, table_def_id, alias).await?.map(|(physical, _)| physical))
}

pub(crate) async fn resolve_column(
    db: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
    alias: &str,
) -> Result<Option<(String, common::field_type::FieldType)>> {
    let rows = sqlx::query!(
        r#"
        SELECT display_name, physical_name, field_type
        FROM table_definition_columns
        WHERE table_definition_id = $1
        "#,
        table_def_id,
    )
    .fetch_all(db)
    .await?;
    let canonical = canonical_alias(alias);
    let Some(row) = rows.into_iter().find(|row| canonical_alias(&row.display_name) == canonical) else {
        return Ok(None);
    };
    let field_type = crate::table_definition::models::decode_field_type(&row.field_type, "field_type")?;
    Ok(Some((row.physical_name, field_type)))
}

pub async fn is_field_validation_locked(
    db: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
    data_key: &str,
) -> Result<bool> {
    let locked = sqlx::query_scalar!(
        r#"
        SELECT locked
        FROM table_validation_rules
        WHERE table_def_id = $1 AND data_key = $2
        "#,
        table_def_id,
        data_key,
    )
    .fetch_optional(db)
    .await?
    .unwrap_or(false);

    Ok(locked)
}

pub async fn has_locked_field_validations(
    db: impl sqlx::PgExecutor<'_>,
    table_def_id: i64,
) -> Result<bool> {
    let has_locked = sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM table_validation_rules
            WHERE table_def_id = $1 AND locked = TRUE
        ) AS "exists!"
        "#,
        table_def_id,
    )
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
    sqlx::query!(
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
        name,
        description,
        config,
    )
    .execute(db)
    .await?;

    Ok(())
}

pub async fn list_reusable_rules(db: &PgPool) -> Result<Vec<ReusableValidationRuleRow>> {
    sqlx::query_as!(
        ReusableValidationRuleRow,
        r#"
        SELECT id, name, description, config
        FROM validation_rule_definitions
        WHERE schema_id IS NULL
        ORDER BY name
        "#,
    )
    .fetch_all(db)
    .await
    .map_err(Into::into)
}

pub async fn delete_reusable_rule(db: &PgPool, name: &str) -> Result<u64> {
    let result = sqlx::query!(
        r#"
        DELETE FROM validation_rule_definitions
        WHERE schema_id IS NULL AND name = $1
        "#,
        name,
    )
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

    let set_id: i64 = sqlx::query_scalar!(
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
        name,
        description,
    )
    .fetch_one(&mut *tx)
    .await?;

    sqlx::query!("DELETE FROM validation_set_rules WHERE set_id = $1", set_id)
        .execute(&mut *tx)
        .await?;

    for (position, item) in items.iter().enumerate() {
        match item {
            ValidationSetItemInput::GlobalRuleName(rule_name) => {
                let rule_id: i64 = sqlx::query_scalar!(
                    r#"
                    SELECT id
                    FROM validation_rule_definitions
                    WHERE schema_id IS NULL AND name = $1
                    "#,
                    rule_name,
                )
                .fetch_one(&mut *tx)
                .await?;

                insert_global_set_item(&mut tx, set_id, rule_id, position as i32).await?;
            }
            ValidationSetItemInput::GlobalRuleId(rule_id) => {
                let rule_id: i64 = sqlx::query_scalar!(
                    r#"
                    SELECT id
                    FROM validation_rule_definitions
                    WHERE schema_id IS NULL AND id = $1
                    "#,
                    rule_id,
                )
                .fetch_one(&mut *tx)
                .await?;

                insert_global_set_item(&mut tx, set_id, rule_id, position as i32).await?;
            }
            ValidationSetItemInput::InlineRule {
                name,
                description,
                config,
            } => {
                sqlx::query!(
                    r#"
                    INSERT INTO validation_set_rules (
                        set_id, item_kind, position, inline_name, inline_description, inline_config
                    )
                    VALUES ($1, 'inline_rule', $2, $3, $4, $5)
                    "#,
                    set_id,
                    position as i32,
                    name.as_deref(),
                    description.as_deref(),
                    config,
                )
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
    sqlx::query!(
        r#"
        INSERT INTO validation_set_rules (set_id, item_kind, rule_id, position)
        VALUES ($1, 'global_rule', $2, $3)
        "#,
        set_id,
        rule_id,
        position,
    )
    .execute(&mut **tx)
    .await?;

    Ok(())
}

pub async fn list_validation_sets(db: &PgPool) -> Result<Vec<ValidationSetRow>> {
    let rows = sqlx::query_as!(
        FlatValidationSetRow,
        r#"
        SELECT
            vs.name,
            vs.description,
            vsr.position AS "position?",
            vsr.item_kind AS "item_kind?: ValidationSetItemKind",
            vrd.id AS "global_rule_id?",
            vrd.name AS "global_rule_name?",
            vrd.description AS global_rule_description,
            vrd.config AS "global_config?",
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
    let rows = sqlx::query_as!(
        FlatValidationSetRow,
        r#"
        SELECT
            vs.name,
            vs.description,
            vsr.position AS "position?",
            vsr.item_kind AS "item_kind?: ValidationSetItemKind",
            vrd.id AS "global_rule_id?",
            vrd.name AS "global_rule_name?",
            vrd.description AS global_rule_description,
            vrd.config AS "global_config?",
            vsr.inline_name,
            vsr.inline_description,
            vsr.inline_config
        FROM validation_sets vs
        LEFT JOIN validation_set_rules vsr ON vsr.set_id = vs.id
        LEFT JOIN validation_rule_definitions vrd ON vrd.id = vsr.rule_id
        WHERE vs.schema_id IS NULL AND vs.name = $1
        ORDER BY vsr.position
        "#,
        name,
    )
    .fetch_all(db)
    .await?;

    let mut sets = validation_set_rows_from_flat_rows(rows)?;
    Ok(sets.pop())
}

pub async fn delete_validation_set(db: &PgPool, name: &str) -> Result<u64> {
    let result = sqlx::query!(
        r#"
        DELETE FROM validation_sets
        WHERE schema_id IS NULL AND name = $1
        "#,
        name,
    )
    .execute(db)
    .await?;

    Ok(result.rows_affected())
}

struct FlatValidationSetRow {
    name: String,
    description: Option<String>,
    position: Option<i32>,
    item_kind: Option<ValidationSetItemKind>,
    global_rule_id: Option<i64>,
    global_rule_name: Option<String>,
    global_rule_description: Option<String>,
    global_config: Option<Value>,
    inline_name: Option<String>,
    inline_description: Option<String>,
    inline_config: Option<Value>,
}

fn validation_set_rows_from_flat_rows(
    rows: Vec<FlatValidationSetRow>,
) -> Result<Vec<ValidationSetRow>> {
    let mut sets = Vec::new();

    for row in rows {
        let name: String = row.name;
        let description: Option<String> = row.description;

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

        let position: Option<i32> = row.position;
        let Some(position) = position else {
            continue;
        };

        let item_kind = row
            .item_kind
            .ok_or_else(|| anyhow::anyhow!("Validation set item is missing its kind"))?;
        let item = match item_kind {
            ValidationSetItemKind::GlobalRule => ValidationSetItemRow::GlobalRule {
                id: row.global_rule_id.ok_or_else(|| {
                    anyhow::anyhow!("Validation set references a missing global rule")
                })?,
                name: row.global_rule_name
                    .ok_or_else(|| {
                        anyhow::anyhow!("Validation set references a missing global rule")
                    })?,
                description: row.global_rule_description,
                config: row.global_config
                    .ok_or_else(|| {
                        anyhow::anyhow!("Validation set references a missing global rule")
                    })?,
                position,
            },
            ValidationSetItemKind::InlineRule => ValidationSetItemRow::InlineRule {
                name: row.inline_name,
                description: row.inline_description,
                config: row.inline_config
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
            status
                .message()
                .contains(&sqlx::Error::PoolClosed.to_string())
        );
    }
}

use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use common::alias::canonical_alias;
use common::proto::komp_ac::table_definition::{
    OptionValueAlias, SetColumnOptionAliasesRequest, SetColumnOptionAliasesResponse,
};
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use tonic::Status;
use uuid::Uuid;

pub async fn set_column_option_aliases(
    db_pool: &DatabaseContext,
    request: SetColumnOptionAliasesRequest,
) -> Result<SetColumnOptionAliasesResponse, Status> {
    set_column_option_aliases_for_actor(db_pool, request, None).await
}

pub(crate) async fn set_column_option_aliases_for_actor(
    db_pool: &DatabaseContext,
    request: SetColumnOptionAliasesRequest,
    actor_id: Option<Uuid>,
) -> Result<SetColumnOptionAliasesResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool.begin().await.map_err(crate::error::internal)?;
    let response =
        execute_set_column_option_aliases(&mut tx, request, actor_id, OptionValueNaming::Public)
            .await?;
    schema_change
        .commit(tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(response)
}

#[derive(Clone, Copy)]
pub(crate) enum OptionValueNaming {
    Public,
    Stored,
}

pub(crate) async fn execute_set_column_option_aliases(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    request: SetColumnOptionAliasesRequest,
    actor_id: Option<Uuid>,
    naming: OptionValueNaming,
) -> Result<SetColumnOptionAliasesResponse, Status> {
    let profile_name = super::post_table_definition::validate_profile_scope(&request.profile_name)?;
    let table_name = super::post_table_definition::validate_table_identifier(
        &request.table_name,
        TableIdentifierKind::UserTable,
    )?;
    if request.expected_row_version < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }

    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        &profile_name,
        &table_name,
    )
    .await?;
    let row_version = sqlx::query_scalar::<_, i64>(
        "SELECT row_revision FROM active_table_definitions WHERE id = $1 FOR UPDATE",
    )
    .bind(resolved.table_definition_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?;
    crate::catalog::shared::features::require(
        &mut **tx,
        resolved.table_definition_id,
        common::proto::komp_ac::table_definition::CatalogFeature::ColumnOptionAliases,
    )
    .await?;
    if row_version != request.expected_row_version {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", format!("{}", request.expected_row_version)),
                ("v1", format!("{}", row_version)),
            ],
        ));
    }

    let column = sqlx::query(
        r#"SELECT column_definition.field_type, column_definition.physical_name,
                  column_definition.display_name,
                  validation.config
           FROM table_definition_columns column_definition
           LEFT JOIN table_validation_rules validation
             ON validation.table_def_id = column_definition.table_definition_id
            AND validation.data_key = column_definition.physical_name
           WHERE column_definition.id = $1 AND column_definition.child_link_column_id IS NULL
             AND column_definition.table_definition_id = $2"#,
    )
    .bind(request.column_id)
    .bind(resolved.table_definition_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Column lookup failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-34d7f8032b81"))?;
    let field_type = crate::table_definition::models::read_field_type(&column, "field_type")
        .map_err(|error| crate::error::internal(format!("Invalid column metadata: {error}")))?;
    let physical_name: String = column
        .try_get("physical_name")
        .map_err(|error| crate::error::internal(format!("Invalid column metadata: {error}")))?;
    let column_name: String = column
        .try_get("display_name")
        .map_err(|error| crate::error::internal(format!("Invalid column metadata: {error}")))?;
    let config: Option<serde_json::Value> = column
        .try_get("config")
        .map_err(|error| crate::error::internal(format!("Invalid column validation: {error}")))?;
    let vocabulary = crate::catalog::shared::option_aliases::option_vocabulary(
        &field_type,
        &physical_name,
        config,
    )?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-0280a03725e5"))?;
    let old_override_rows = sqlx::query(
        r#"SELECT canonical_value, display_alias
           FROM column_option_value_aliases
           WHERE column_id = $1"#,
    )
    .bind(request.column_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load current option aliases: {error}"))
    })?;
    let old_overrides = old_override_rows
        .into_iter()
        .map(|row| {
            Ok((
                row.try_get::<String, _>("canonical_value")?,
                row.try_get::<String, _>("display_alias")?,
            ))
        })
        .collect::<Result<HashMap<_, _>, sqlx::Error>>()
        .map_err(|error| {
            crate::error::internal(format!("Invalid current option alias: {error}"))
        })?;

    let canonical_values = vocabulary
        .values
        .iter()
        .map(|value| canonical_alias(value))
        .collect::<HashSet<_>>();
    let mut seen_values = HashSet::new();
    let mut seen_aliases = HashSet::new();
    let mut aliases = Vec::with_capacity(request.aliases.len());
    for requested in request.aliases {
        let requested_value = requested.value.trim();
        let value_from_alias = old_overrides
            .iter()
            .filter(|_| matches!(naming, OptionValueNaming::Public))
            .find(|(_, alias)| canonical_alias(alias) == canonical_alias(requested_value))
            .map(|(value, _)| value.clone());
        let value = value_from_alias
            .or_else(|| {
                vocabulary
                    .values
                    .iter()
                    .find(|value| {
                        if matches!(naming, OptionValueNaming::Public)
                            && old_overrides.contains_key(*value)
                        {
                            return false;
                        }
                        if vocabulary.case_insensitive {
                            value.eq_ignore_ascii_case(requested_value)
                        } else {
                            value.as_str() == requested_value
                        }
                    })
                    .cloned()
            })
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-f981c9637b3b",
                    &[("v0", format!("{}", requested.value))],
                )
            })?;
        if !seen_values.insert(value.clone()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-4a5dc9d64ec9",
                &[("v0", format!("{}", value))],
            ));
        }
        let alias = crate::catalog::shared::aliasing::validate_visible_alias(
            &requested.alias,
            "Option alias",
        )?;
        if alias == value {
            continue;
        }
        let canonical = canonical_alias(&alias);
        if canonical_values.contains(&canonical) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-43dcfc824fb5",
                &[("v0", format!("{}", alias))],
            ));
        }
        if !seen_aliases.insert(canonical) {
            return Err(crate::i18n::status_args(
                tonic::Code::AlreadyExists,
                "server-template-bd23f0e3bc52",
                &[("v0", format!("{}", alias))],
            ));
        }
        aliases.push(OptionValueAlias { value, alias });
    }

    sqlx::query("DELETE FROM column_option_value_aliases WHERE column_id = $1")
        .bind(request.column_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to replace option aliases: {error}"))
        })?;
    for alias in &aliases {
        sqlx::query(
            r#"INSERT INTO column_option_value_aliases
               (column_id, canonical_value, display_alias, canonical_display_alias)
               VALUES ($1, $2, $3, $4)"#,
        )
        .bind(request.column_id)
        .bind(&alias.value)
        .bind(&alias.alias)
        .bind(canonical_alias(&alias.alias))
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store option alias: {error}"))
        })?;
    }

    let overrides = aliases
        .iter()
        .map(|alias| (alias.value.clone(), alias.alias.clone()))
        .collect::<HashMap<_, _>>();
    let old_effective = crate::catalog::shared::option_aliases::effective_aliases(
        &vocabulary.values,
        &old_overrides,
    );
    let effective_aliases =
        crate::catalog::shared::option_aliases::effective_aliases(&vocabulary.values, &overrides);
    let changes = old_effective
        .iter()
        .zip(&effective_aliases)
        .map(
            |(old, new)| crate::catalog::shared::alias_history::AliasChange {
                kind: crate::catalog::shared::alias_history::AliasKind::Option,
                column_id: request.column_id,
                column_name: column_name.clone(),
                option_value: Some(new.value.clone()),
                old_alias: Some(old.alias.clone()),
                new_alias: Some(new.alias.clone()),
            },
        );
    crate::catalog::shared::alias_history::record_alias_changes(
        tx,
        crate::catalog::shared::alias_history::AliasChangeContext {
            profile_name: &resolved.schema_name,
            table_definition_id: resolved.table_definition_id,
            table_name: &resolved.table_name,
            actor_id,
        },
        changes,
    )
    .await?;

    let row_version = sqlx::query_scalar::<_, i64>(
        "UPDATE table_definitions SET columns = columns WHERE id = $1 RETURNING row_revision",
    )
    .bind(resolved.table_definition_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to update table revision: {error}")))?;
    Ok(SetColumnOptionAliasesResponse {
        success: true,
        message: crate::i18n::text_args(
            "server-final-f1feb5c48516",
            &[
                ("v0", format!("{}", profile_name)),
                ("v1", format!("{}", table_name)),
            ],
        ),
        column_id: request.column_id,
        aliases: crate::catalog::shared::option_aliases::public_aliases(
            &vocabulary.values,
            &overrides,
        ),
        row_version,
    })
}

pub(crate) async fn restore_option_aliases(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    physical: &str,
    aliases: &[common::blueprint::OptionAliasContract],
) -> Result<(), Status> {
    if aliases.is_empty() {
        return Ok(());
    }
    let (profile_name, table_name, column_id, expected_row_version) = sqlx::query_as::<_, (String, String, i64, i64)>(
        "SELECT profile.name, definition.table_name, column_meta.id, definition.row_revision
         FROM active_table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         JOIN table_definition_columns column_meta ON column_meta.table_definition_id = definition.id
         WHERE definition.id = $1 AND column_meta.physical_name = $2",
    ).bind(table_id).bind(physical).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    execute_set_column_option_aliases(
        tx,
        SetColumnOptionAliasesRequest {
            profile_name,
            table_name,
            column_id,
            expected_row_version,
            aliases: aliases
                .iter()
                .map(|alias| OptionValueAlias {
                    value: alias.canonical_value.clone(),
                    alias: alias.display_alias.clone(),
                })
                .collect(),
        },
        None,
        OptionValueNaming::Stored,
    )
    .await?;
    Ok(())
}

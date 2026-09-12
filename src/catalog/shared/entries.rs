use sqlx::{Postgres, Transaction};
use std::collections::HashMap;
use tonic::Status;

use crate::table_definition::managed_table::{ManagedTableDefinition, link_version_column_name};
use crate::table_validation::config::{default_field_validation, serialize_field_validation};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValidationPolicy {
    None,
    Defaults,
}

pub(crate) async fn remove_catalog_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    physical_names: &[String],
) -> Result<(), Status> {
    sqlx::query("DELETE FROM table_validation_rules WHERE table_def_id = $1 AND data_key = ANY($2)")
        .bind(table_id).bind(physical_names).execute(&mut **tx).await.map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = ANY($2)")
        .bind(table_id).bind(physical_names).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(crate) async fn create_catalog_entry(
    tx: &mut Transaction<'_, Postgres>,
    definition: &ManagedTableDefinition,
    validation: ValidationPolicy,
) -> Result<i64, Status> {
    let stored_columns_json = serde_json::to_value(&definition.stored_columns)
        .map_err(|error| crate::error::internal(format!("Failed to serialize columns: {error}")))?;
    let stored_indexes_json = serde_json::to_value(&definition.indexes)
        .map_err(|error| crate::error::internal(format!("Failed to serialize indexes: {error}")))?;

    let table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO table_definitions
           (schema_id, table_name, columns, indexes, table_kind, row_display_columns, is_global, default_currency)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
           RETURNING id"#,
    )
    .bind(definition.schema_id)
    .bind(&definition.table_name)
    .bind(stored_columns_json)
    .bind(stored_indexes_json)
    .bind(definition.table_kind.as_str())
    .bind(&definition.row_display_columns)
    .bind(definition.global)
    .bind(&definition.default_currency)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        if error.as_database_error().is_some_and(|database_error| {
            database_error.constraint() == Some("idx_table_definitions_schema_table")
        }) {
            return Status::already_exists("Table already exists in this profile");
        }
        crate::error::internal(format!("Database error: {error}"))
    })?;

    // A generated column stores its parent by physical column, so the parent's
    // physical name has to be known before any row is written. Every column in
    // this table has one already -- they are assigned before this runs.
    let physical_by_display = definition
        .columns
        .iter()
        .map(|column| (column.display_name.as_str(), column.physical_name.as_str()))
        .collect::<HashMap<_, _>>();

    let mut column_ids = HashMap::new();
    for column in &definition.columns {
        let generated_from_physical_column = match &column.generated_from_display_name {
            Some(parent) => Some(physical_by_display.get(parent.as_str()).copied().ok_or_else(
                || {
                    crate::error::internal(format!(
                        "Column '{}' is generated from '{parent}', which this table does not have",
                        column.display_name
                    ))
                },
            )?),
            None => None,
        };
        let column_id = sqlx::query_scalar::<_, i64>(
            r#"INSERT INTO table_definition_columns (
                   table_definition_id, ordinal, physical_name, display_name, canonical_display_name,
                   field_type, rounding, currency,
                   generated_from_physical_column, generated_role
               ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
               RETURNING id"#,
        )
        .bind(table_definition_id)
        .bind(column.ordinal)
        .bind(&column.physical_name)
        .bind(&column.display_name)
        .bind(common::alias::canonical_alias(&column.display_name))
        .bind(&column.field_type)
        .bind(column.rounding.as_storage_str())
        .bind(&column.currency)
        .bind(generated_from_physical_column)
        .bind(column.generated_role)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to save column mapping: {error}")))?;
        column_ids.insert(column.display_name.clone(), column_id);
    }

    if validation == ValidationPolicy::Defaults {
        for column in &definition.columns {
            let validation = default_field_validation(
                column.physical_name.clone(),
                &column.field_type,
                column.required,
            );
            let default_config = serialize_field_validation(&validation)?;
            sqlx::query(
                r#"INSERT INTO table_validation_rules (table_def_id, data_key, config)
               VALUES ($1, $2, $3)
               ON CONFLICT (table_def_id, data_key) DO NOTHING"#,
            )
            .bind(table_definition_id)
            .bind(&column.physical_name)
            .bind(default_config)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to insert default validation rule for column {}: {error}",
                    column.display_name
                ))
            })?;
        }
    }

    for (linked_id, link_name) in &definition.links {
        let column_id = column_ids.get(link_name).ok_or_else(|| {
            crate::error::internal(format!("Link '{link_name}' has no column of its own"))
        })?;
        let physical_name = definition
            .columns
            .iter()
            .find(|column| &column.display_name == link_name)
            .map(|column| column.physical_name.as_str())
            .ok_or_else(|| {
                crate::error::internal(format!("Link '{link_name}' has no physical column"))
            })?;
        sqlx::query(
            r#"INSERT INTO table_definition_links
               (column_id, source_table_id, linked_table_id, version_column_name)
               VALUES ($1, $2, $3, $4)"#,
        )
        .bind(column_id)
        .bind(table_definition_id)
        .bind(linked_id)
        .bind(link_version_column_name(physical_name))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to save link: {error}")))?;
    }

    Ok(table_definition_id)
}


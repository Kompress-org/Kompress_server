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
    let used: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM record_version_hooks h
         JOIN table_definition_columns c ON c.table_definition_id = h.table_id
         CROSS JOIN LATERAL jsonb_each_text(h.bindings) field
         WHERE h.table_id = $1 AND c.physical_name = ANY($2) AND c.id = field.value::bigint)",
    ).bind(table_id).bind(physical_names).fetch_one(&mut **tx).await.map_err(crate::error::database)?;
    if used {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-version-column-used"));
    }
    sqlx::query!(
        "DELETE FROM table_validation_rules WHERE table_def_id = $1 AND data_key = ANY($2)",
        table_id,
        physical_names,
    )
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    sqlx::query("DELETE FROM table_row_value_overrides WHERE table_definition_id = $1 AND target_column = ANY($2)")
        .bind(table_id).bind(physical_names).execute(&mut **tx).await.map_err(crate::error::internal)?;
    sqlx::query!("DELETE FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = ANY($2)", table_id, physical_names)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(crate) async fn create_catalog_entry(
    tx: &mut Transaction<'_, Postgres>,
    definition: &ManagedTableDefinition,
    validation: ValidationPolicy,
) -> Result<i64, Status> {
    let table_definition_id = reserve_catalog_entry(tx, definition).await?;
    let column_ids = insert_catalog_columns(tx, table_definition_id, &definition.columns).await?;
    if validation == ValidationPolicy::Defaults {
        for column in &definition.columns {
            let validation = default_field_validation(
                column.physical_name.clone(),
                &column.field_type,
                column.required,
            );
            let default_config = serialize_field_validation(&validation)?;
            sqlx::query!(
                r#"INSERT INTO table_validation_rules (table_def_id, data_key, config)
               VALUES ($1, $2, $3)
               ON CONFLICT (table_def_id, data_key) DO NOTHING"#,
                table_definition_id,
                &column.physical_name,
                default_config,
            )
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

    attach_catalog_links(tx, table_definition_id, definition, &column_ids).await?;
    crate::table_definition::child_references::sync_for_child_table(tx, table_definition_id)
        .await?;
    Ok(table_definition_id)
}

pub(crate) async fn reserve_catalog_entry(
    tx: &mut Transaction<'_, Postgres>,
    definition: &ManagedTableDefinition,
) -> Result<i64, Status> {
    let stored_columns_json = serde_json::to_value(&definition.stored_columns)
        .map_err(|error| crate::error::internal(format!("Failed to serialize columns: {error}")))?;
    let stored_indexes_json = serde_json::to_value(&definition.indexes)
        .map_err(|error| crate::error::internal(format!("Failed to serialize indexes: {error}")))?;

    let table_definition_id = sqlx::query_scalar!(
        r#"INSERT INTO table_definitions
           (schema_id, table_name, columns, indexes, table_kind, row_display_columns, is_global, default_currency)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
           RETURNING id"#,
        definition.schema_id,
        &definition.table_name,
        stored_columns_json,
        stored_indexes_json,
        definition.table_kind.as_str(),
        &definition.row_display_columns,
        definition.global,
        definition.default_currency.as_deref(),
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        if error.as_database_error().is_some_and(|database_error| {
            database_error.constraint() == Some("idx_table_definitions_schema_table")
        }) {
            return crate::i18n::status(tonic::Code::AlreadyExists, "server-f6d23c125538");
        }
        crate::error::internal(format!("Database error: {error}"))
    })?;

    Ok(table_definition_id)
}

pub(crate) async fn insert_catalog_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
) -> Result<HashMap<String, i64>, Status> {
    let mut column_ids = HashMap::new();
    for column in columns {
        let row_currency = crate::column_types::row_currency::stored(&column.row_currency);
        let column_id = sqlx::query_scalar!(
            r#"INSERT INTO table_definition_columns (
                   table_definition_id, ordinal, physical_name, display_name, canonical_display_name,
                   field_type, rounding, currency,
                   generated_from_physical_column, generated_role, hidden_from_forms, invoice_template_managed,
                   currency_column, currency_fill, currency_source_link, currency_source_column
               ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
               RETURNING id"#,
            table_definition_id,
            column.ordinal,
            &column.physical_name,
            &column.display_name,
            common::alias::canonical_alias(&column.display_name),
            column.field_type.to_string(),
            column.rounding.as_storage_str(),
            column.currency.as_deref(),
            column.generated_from_physical_column.as_deref(),
            column.generated_role.as_deref(),
            column.hidden_from_forms,
            column.invoice_template_managed,
            row_currency.currency_column,
            row_currency.fill,
            row_currency.source_link,
            row_currency.source_column,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to save column mapping: {error}")))?;
        column_ids.insert(column.display_name.clone(), column_id);
    }

    Ok(column_ids)
}

async fn attach_catalog_links(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    definition: &ManagedTableDefinition,
    column_ids: &HashMap<String, i64>,
) -> Result<(), Status> {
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
        attach_catalog_link(
            tx,
            table_definition_id,
            *column_id,
            physical_name,
            *linked_id,
            definition.stored_columns.iter().find(|column| &column.name == link_name)
                .map_or(common::proto::kompress::table_definition::LinkMode::Lookup, |column| column.link_mode),
        )
        .await?;
    }

    Ok(())
}

pub(crate) async fn attach_catalog_link(
    tx: &mut Transaction<'_, Postgres>,
    source_id: i64,
    column_id: i64,
    physical: &str,
    target_id: i64,
    mode: common::proto::kompress::table_definition::LinkMode,
) -> Result<(), Status> {
    sqlx::query!(
        "INSERT INTO table_definition_links (column_id, source_table_id, linked_table_id, version_column_name, mode) VALUES ($1, $2, $3, $4, $5)",
        column_id, source_id, target_id, link_version_column_name(physical), mode as i16,
    ).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

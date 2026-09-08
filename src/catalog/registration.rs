use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use sqlx::{Postgres, Row, Transaction};
use std::collections::HashMap;
use tonic::Status;

use super::table_spec::TableSpec;
use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind, link_version_column_name,
};
use crate::table_validation::config::{default_field_validation, serialize_field_validation};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValidationPolicy {
    None,
    Defaults,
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
           (schema_id, table_name, columns, indexes, table_kind, row_display_columns, is_global)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           RETURNING id"#,
    )
    .bind(definition.schema_id)
    .bind(&definition.table_name)
    .bind(stored_columns_json)
    .bind(stored_indexes_json)
    .bind(definition.table_kind.as_str())
    .bind(&definition.row_display_columns)
    .bind(definition.global)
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

pub async fn register_exposed(
    tx: &mut Transaction<'_, Postgres>,
    owner_module: &str,
    schema_id: i64,
    profile_name: &str,
    exposure: &super::exposure::ExposedTable,
) -> Result<i64, Status> {
    let control: String = sqlx::query_scalar(
        "SELECT namespace.nspname FROM schemas profile
         JOIN pg_class relation ON relation.oid = profile.tableoid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         WHERE profile.id = $1",
    ).bind(schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let spec = exposure.resolve(&mut **tx, profile_name, &control).await?;
    register(tx, owner_module, schema_id, profile_name, &spec).await
}

/// Attaches module-owned storage after its migrations have run. This function
/// reconciles catalog metadata and installs automatic search tracking triggers.
pub async fn register(
    tx: &mut Transaction<'_, Postgres>,
    owner_module: &str,
    schema_id: i64,
    profile_name: &str,
    spec: &TableSpec,
) -> Result<i64, Status> {
    spec.validate()?;
    let owner: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1 FOR UPDATE")
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    if owner != profile_name {
        return Err(Status::invalid_argument(
            "Catalog owner does not match the profile",
        ));
    }
    let selected = crate::capabilities::for_profile_on(&mut **tx, profile_name).await?;
    if !selected.ids().contains(&owner_module) {
        return Err(Status::failed_precondition(
            "The table's module is not enabled",
        ));
    }
    super::storage_contract::provision_lifecycle(&mut **tx, spec).await?;
    super::storage_contract::validate(&mut **tx, spec).await?;
    let installed_search_tracking = install_search_tracking(tx, schema_id, spec).await?;
    let columns = spec
        .storage
        .columns
        .iter()
        .map(|column| ColumnDefinition {
            name: column.display_name.clone(),
            field_type: column.column_type.field_type().into(),
            required: column.required,
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let existing = sqlx::query(
        "SELECT definition.id, definition.deleted, binding.owner_module, binding.storage,
                definition.columns, definition.row_display_columns
         FROM table_definitions definition
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.canonical_table_name = $2",
    )
    .bind(schema_id)
    .bind(common::alias::canonical_table_name(&spec.name))
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let storage_json = serde_json::to_value(&spec.storage).map_err(crate::error::internal)?;
    let columns_json = serde_json::to_value(&columns).map_err(crate::error::internal)?;
    if let Some(row) = &existing {
        let deleted: bool = row.try_get("deleted").map_err(crate::error::internal)?;
        let module: Option<String> = row
            .try_get("owner_module")
            .map_err(crate::error::internal)?;
        let storage: Option<serde_json::Value> =
            row.try_get("storage").map_err(crate::error::internal)?;
        let display: Vec<String> = row
            .try_get("row_display_columns")
            .map_err(crate::error::internal)?;
        let stored_columns: serde_json::Value =
            row.try_get("columns").map_err(crate::error::internal)?;
        if !deleted
            && module.as_deref() == Some(owner_module)
            && storage.as_ref() == Some(&storage_json)
            && display == spec.row_display_columns
            && stored_columns == columns_json
        {
            let id = row.try_get("id").map_err(crate::error::internal)?;
            super::storage_contract::validate_navigation(&mut **tx, spec, id).await?;
            if installed_search_tracking {
                crate::search::enqueue_table_search_reindex(tx, profile_name, &spec.name)
                    .await.map_err(crate::error::internal)?;
            }
            return Ok(id);
        }
    }
    let collision: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE canonical_table_name = $1 AND deleted = FALSE
         AND schema_id <> $2 AND (is_global = TRUE OR $3))",
    ).bind(common::alias::canonical_table_name(&spec.name)).bind(schema_id)
        .bind(profile_name == super::table_resolution::GLOBAL_SCHEMA_NAME)
        .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if collision {
        return Err(Status::already_exists(
            "Declared table conflicts with a visible table",
        ));
    }
    let table_id = if let Some(existing) = existing {
        let previous: Option<String> = existing
            .try_get("owner_module")
            .map_err(crate::error::internal)?;
        let deleted: bool = existing
            .try_get("deleted")
            .map_err(crate::error::internal)?;
        if previous.is_none() || (previous.as_deref() != Some(owner_module) && !deleted) {
            return Err(Status::already_exists(
                "The declared table name belongs to another table",
            ));
        }
        let id: i64 = existing.try_get("id").map_err(crate::error::internal)?;
        validate_column_changes(tx, id, spec).await?;
        sqlx::query("UPDATE table_definitions SET columns = $2, row_display_columns = $3, deleted = FALSE WHERE id = $1")
            .bind(id).bind(columns_json)
            .bind(&spec.row_display_columns).execute(&mut **tx).await.map_err(crate::error::internal)?;
        let names = spec
            .storage
            .columns
            .iter()
            .map(|column| column.physical_name.clone())
            .collect::<Vec<_>>();
        sqlx::query("DELETE FROM table_definition_columns WHERE table_definition_id = $1 AND NOT (physical_name = ANY($2))")
            .bind(id).bind(&names).execute(&mut **tx).await.map_err(crate::error::internal)?;
        sqlx::query("UPDATE table_definition_columns SET ordinal = -ordinal, canonical_display_name = '__registration_' || id WHERE table_definition_id = $1")
            .bind(id).execute(&mut **tx).await.map_err(crate::error::internal)?;
        for (index, column) in spec.storage.columns.iter().enumerate() {
            // Physical identity keeps grants, projections and dependencies attached.
            sqlx::query(
                "INSERT INTO table_definition_columns (table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type, rounding)
                 VALUES ($1, $2, $3, $4, $5, $6, 'none')
                 ON CONFLICT (table_definition_id, physical_name) DO UPDATE
                 SET ordinal = EXCLUDED.ordinal, display_name = EXCLUDED.display_name, canonical_display_name = EXCLUDED.canonical_display_name, field_type = EXCLUDED.field_type",
            ).bind(id).bind(i32::try_from(index + 1).map_err(crate::error::internal)?)
                .bind(&column.physical_name).bind(&column.display_name)
                .bind(common::alias::canonical_alias(&column.display_name)).bind(column.column_type.field_type())
                .execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        id
    } else {
        let definition = ManagedTableDefinition {
            schema_id,
            global: profile_name == super::table_resolution::GLOBAL_SCHEMA_NAME,
            profile_name: profile_name.into(),
            table_name: spec.name.clone(),
            stored_columns: columns,
            columns: spec
                .storage
                .columns
                .iter()
                .enumerate()
                .map(|(index, column)| ManagedColumnDefinition {
                    ordinal: (index + 1) as i32,
                    display_name: column.display_name.clone(),
                    physical_name: column.physical_name.clone(),
                    field_type: column.column_type.field_type().into(),
                    rounding: MoneyRounding::None,
                    currency: None,
                    required: column.required,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    generated_from_display_name: None,
                    generated_role: None,
                })
                .collect(),
            indexes: Vec::new(),
            links: Vec::new(),
            row_display_columns: spec.row_display_columns.clone(),
            table_kind: ManagedTableKind::System,
        };
        create_catalog_entry(tx, &definition, ValidationPolicy::None).await?
    };
    sqlx::query(
        "INSERT INTO table_storage_bindings (table_definition_id, owner_module, storage) VALUES ($1, $2, $3)
         ON CONFLICT (table_definition_id) DO UPDATE SET owner_module = EXCLUDED.owner_module, storage = EXCLUDED.storage",
    ).bind(table_id).bind(owner_module).bind(storage_json)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    super::storage_contract::validate_navigation(&mut **tx, spec, table_id).await?;
    crate::search::enqueue_table_search_reindex(tx, profile_name, &spec.name)
        .await
        .map_err(crate::error::internal)?;
    Ok(table_id)
}

async fn install_search_tracking(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    spec: &TableSpec,
) -> Result<bool, Status> {
    let control: String = sqlx::query_scalar(
        "SELECT namespace.nspname FROM schemas profile
         JOIN pg_class relation ON relation.oid = profile.tableoid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         WHERE profile.id = $1",
    ).bind(schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let relation = super::schema_qualifier::qualified_table_name(&spec.storage.schema, &spec.storage.relation);
    let mut changed = false;
    for (name, events, kind, trigger_type) in [
        ("track_exposed_search_rows", "AFTER INSERT OR UPDATE OR DELETE", "ROW", 29_i16),
        ("track_exposed_search_truncate", "BEFORE TRUNCATE", "STATEMENT", 34_i16),
    ] {
        let installed: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass($1)
             AND tgname = $2 AND tgenabled = 'O' AND tgtype = $4
             AND tgfoid = 'public.track_exposed_table_search'::regproc AND tgargs = $3)",
        ).bind(&relation).bind(name).bind(format!("{control}\0").into_bytes()).bind(trigger_type)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if !installed {
            changed = true;
            let sql = format!(
                "CREATE OR REPLACE TRIGGER {name} {events} ON {relation} FOR EACH {kind}
                 EXECUTE FUNCTION public.track_exposed_table_search('{}')",
                control.replace('\'', "''"),
            );
            sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
    }
    Ok(changed)
}

async fn validate_column_changes(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    spec: &TableSpec,
) -> Result<(), Status> {
    let columns = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT id, physical_name, field_type FROM table_definition_columns WHERE table_definition_id = $1",
    ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let changed = columns
        .iter()
        .filter(|(_, physical, field_type)| {
            !spec.storage.columns.iter().any(|column| {
                column.physical_name == *physical
                    && column.column_type.field_type() == field_type.as_str()
            })
        })
        .map(|(id, _, _)| *id)
        .collect::<Vec<_>>();
    if changed.is_empty() {
        return Ok(());
    }
    let restrictions = crate::capabilities::registry()
        .column_restrictions(&mut **tx, table_id)
        .await?;
    for id in &changed {
        if let Some(message) = restrictions.get(id).and_then(|policy| policy.remove_error) {
            return Err(Status::failed_precondition(message));
        }
    }
    let depended_on: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $1)
         OR EXISTS (SELECT 1 FROM script_dependencies WHERE target_table_id = $1)
         OR EXISTS (SELECT 1 FROM table_definition_link_projections WHERE source_column_id = ANY($2))",
    ).bind(table_id).bind(&changed).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if depended_on {
        return Err(Status::failed_precondition(
            "Declared columns cannot be removed or retyped while scripts or projections depend on them",
        ));
    }
    Ok(())
}

pub(crate) async fn deactivate(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    owner_module: &str,
) -> Result<(), Status> {
    sqlx::query(
        "UPDATE table_definitions definition SET deleted = TRUE FROM table_storage_bindings binding
         WHERE binding.table_definition_id = definition.id AND definition.schema_id = $1 AND binding.owner_module = $2",
    ).bind(schema_id).bind(owner_module).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(crate) async fn validate_deactivation(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    owner_module: &str,
) -> Result<(), Status> {
    let ids = sqlx::query_scalar::<_, i64>(
        "SELECT definition.id FROM table_definitions definition JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.deleted = FALSE AND binding.owner_module = $2",
    ).bind(schema_id).bind(owner_module).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for id in ids {
        let source = super::table_source::load(&mut **tx, id).await?;
        let has_rows: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} visible_rows)",
            source.read_sql()
        )))
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let linked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_definition_links link JOIN table_definitions source ON source.id = link.source_table_id
             WHERE link.linked_table_id = $1 AND source.deleted = FALSE)
             OR EXISTS (SELECT 1 FROM table_row_archives WHERE table_definition_id = $1)",
        ).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if has_rows || linked {
            return Err(Status::failed_precondition(
                "Module tables still contain rows, history, or incoming links",
            ));
        }
    }
    Ok(())
}

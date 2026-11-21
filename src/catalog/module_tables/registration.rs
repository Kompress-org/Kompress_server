use common::field_type::FieldType;
use common::proto::komp_ac::table_definition::MoneyRounding;
use crate::table_definition::models::ColumnDeclaration;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use super::table_spec::TableSpec;
use crate::catalog::shared::entries::{ValidationPolicy, create_catalog_entry};
use crate::table_definition::managed_table::{
    ManagedColumnDefinition, ManagedTableDefinition, ManagedTableKind,
};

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
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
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
    let selected = crate::capabilities::for_profile_on(&mut **tx, profile_name).await?;
    let owner = crate::capabilities::runtime::TableOwner::try_from(owner_module)?;
    if !selected.permits_table_owner(owner) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-47842b38d83c",
        ));
    }
    register_storage(tx, owner_module, schema_id, profile_name, spec).await
}

pub(crate) async fn register_global_exposed(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    exposure: &super::exposure::ExposedTable,
) -> Result<i64, Status> {
    let profile = crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
    let (schema_id, control): (i64, String) = sqlx::query_as(
        "SELECT profile.id, namespace.nspname FROM schemas profile
         JOIN pg_class relation ON relation.oid = profile.tableoid
         JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
         WHERE profile.name = $1",
    )
    .bind(profile)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let spec = exposure.resolve(&mut **tx, profile, &control).await?;
    if spec.storage.catalog_managed()
        || !matches!(&spec.storage.row_scope, super::table_spec::RowScope::All)
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-cb1797c9568f",
        ));
    }
    register_storage(tx, owner, schema_id, profile, &spec).await
}

async fn register_storage(
    tx: &mut Transaction<'_, Postgres>,
    owner_module: &str,
    schema_id: i64,
    profile_name: &str,
    spec: &TableSpec,
) -> Result<i64, Status> {
    spec.validate()?;
    let (spec, link_targets) = super::processing::resolve(tx, profile_name, spec).await?;
    let spec = &spec;
    let owner: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1 FOR UPDATE")
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    if owner != profile_name {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-0c99d5cdbd41",
        ));
    }
    if spec.storage.catalog_managed()
        && spec.storage.schema != profile_name
        && matches!(&spec.storage.row_scope, super::table_spec::RowScope::All)
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-e424714b21af",
        ));
    }
    super::storage_contract::provision_lifecycle(&mut **tx, spec).await?;
    super::storage_contract::validate(&mut **tx, spec).await?;
    let installed_search_tracking = install_search_tracking(tx, schema_id, spec).await?;
    let existing = sqlx::query(
        "SELECT definition.id, definition.deleted, binding.owner_module, binding.storage, binding.defaults,
                definition.columns, definition.row_display_columns, definition.module_row_display_columns_override
         FROM table_definitions definition
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.canonical_table_name = $2
         FOR UPDATE OF definition",
    )
    .bind(schema_id)
    .bind(common::alias::canonical_table_name(&spec.name))
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let storage_json = serde_json::to_value(&spec.storage).map_err(crate::error::internal)?;
    let defaults_json = serde_json::to_value(&spec.defaults).map_err(crate::error::internal)?;
    let mut saved_columns = Vec::new();
    let mut display_override: Option<Vec<String>> = None;
    if let Some(row) = &existing {
        let module: Option<String> = row
            .try_get("owner_module")
            .map_err(crate::error::internal)?;
        if module.as_deref() == Some(owner_module) {
            saved_columns = super::processing::load_column_settings(
                tx,
                row.try_get("id").map_err(crate::error::internal)?,
            )
            .await?;
            if spec.storage.catalog_managed() {
                display_override = row
                    .try_get("module_row_display_columns_override")
                    .map_err(crate::error::internal)?;
            }
        }
    }
    let configuration =
        super::processing::configure(spec, &saved_columns, display_override.as_deref())?;
    if let Some(row) = &existing {
        let table_id: i64 = row.try_get("id").map_err(crate::error::internal)?;
        let hidden: Vec<String> = sqlx::query_scalar(
            "SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL AND hidden_from_forms = TRUE",
        ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for column in &configuration.columns {
            if hidden.contains(&column.storage.physical_name)
                && (column.required
                    || display_override
                        .as_ref()
                        .unwrap_or(&spec.defaults.row_display_columns)
                        .contains(&column.storage.physical_name))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-12bfe79879ce",
                    &[
                        ("v0", format!("{}", profile_name)),
                        ("v1", format!("{}", spec.name)),
                        ("v2", format!("{}", column.display_name)),
                    ],
                ));
            }
        }
    }
    let columns = configuration
        .columns
        .iter()
        .map(|column| {
            Ok(ColumnDeclaration {
                required: column.required,
                ..ColumnDeclaration::new(
                    column.display_name.clone(),
                    super::processing::field_type(spec, &column.storage)?,
                )
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let columns_json = serde_json::to_value(&columns).map_err(crate::error::internal)?;
    if let Some(row) = &existing {
        let deleted: bool = row.try_get("deleted").map_err(crate::error::internal)?;
        let module: Option<String> = row
            .try_get("owner_module")
            .map_err(crate::error::internal)?;
        let storage: Option<serde_json::Value> =
            row.try_get("storage").map_err(crate::error::internal)?;
        let defaults: Option<serde_json::Value> =
            row.try_get("defaults").map_err(crate::error::internal)?;
        let display: Vec<String> = row
            .try_get("row_display_columns")
            .map_err(crate::error::internal)?;
        let stored_columns: serde_json::Value =
            row.try_get("columns").map_err(crate::error::internal)?;
        if !deleted
            && module.as_deref() == Some(owner_module)
            && storage.as_ref() == Some(&storage_json)
            && defaults.as_ref() == Some(&defaults_json)
            && display == configuration.row_display_columns
            && stored_columns == columns_json
        {
            let id = row.try_get("id").map_err(crate::error::internal)?;
            super::processing::reconcile_required_validations(tx, id, spec, &configuration).await?;
            super::storage_contract::validate_navigation(&mut **tx, spec, id).await?;
            if installed_search_tracking {
                crate::search::enqueue_table_search_reindex(tx, profile_name, &spec.name)
                    .await
                    .map_err(crate::error::internal)?;
            }
            super::processing::register(tx, id, spec, &link_targets, &configuration).await?;
            return Ok(id);
        }
    }
    let collision: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE canonical_table_name = $1 AND deleted = FALSE
         AND schema_id <> $2 AND (is_global = TRUE OR $3))",
    ).bind(common::alias::canonical_table_name(&spec.name)).bind(schema_id)
        .bind(profile_name == crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME)
        .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if collision {
        return Err(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-d57c662e2218",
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
            return Err(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-1f205b365877",
            ));
        }
        let id: i64 = existing.try_get("id").map_err(crate::error::internal)?;
        if previous.as_deref() != Some(owner_module) {
            sqlx::query("UPDATE table_definition_columns SET module_required_override = NULL WHERE table_definition_id = $1")
                .bind(id).execute(&mut **tx).await.map_err(crate::error::internal)?;
            sqlx::query("UPDATE table_definitions SET module_row_display_columns_override = NULL WHERE id = $1")
                .bind(id).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        if let Some(previous) = existing
            .try_get::<Option<serde_json::Value>, _>("storage")
            .map_err(crate::error::internal)?
        {
            let previous = serde_json::from_value(previous).map_err(crate::error::internal)?;
            super::processing::validate_change(tx, id, &previous, &spec.storage).await?;
            super::processing::reconcile_required_validations(tx, id, spec, &configuration).await?;
        }
        validate_column_changes(tx, id, spec).await?;
        sqlx::query("UPDATE table_definitions SET columns = $2, row_display_columns = $3, deleted = FALSE WHERE id = $1")
            .bind(id).bind(columns_json)
            .bind(&configuration.row_display_columns).execute(&mut **tx).await.map_err(crate::error::internal)?;
        let names = spec
            .storage
            .columns
            .iter()
            .map(|column| column.physical_name.clone())
            .collect::<Vec<_>>();
        let removed = sqlx::query_scalar::<_, String>(
            "SELECT physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL AND NOT (physical_name = ANY($2))",
        ).bind(id).bind(&names).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        if !removed.is_empty() {
            crate::capabilities::registry()
                .remove_columns(
                    tx,
                    id,
                    &removed.iter().map(String::as_str).collect::<Vec<_>>(),
                )
                .await?;
            crate::catalog::shared::entries::remove_catalog_columns(tx, id, &removed).await?;
        }
        crate::catalog::shared::aliasing::stage_column_presentation(tx, id).await?;
        for (index, column) in configuration.columns.iter().enumerate() {
            // Physical identity keeps grants, projections and dependencies attached.
            sqlx::query(
                "INSERT INTO table_definition_columns (table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type, rounding, hidden_from_forms)
                 VALUES ($1, $2, $3, $4, $5, $6, 'none', $7)
                 ON CONFLICT (table_definition_id, scope_schema_id, physical_name) DO UPDATE
                 SET ordinal = EXCLUDED.ordinal, display_name = EXCLUDED.display_name, canonical_display_name = EXCLUDED.canonical_display_name, field_type = EXCLUDED.field_type",
            ).bind(id).bind(i32::try_from(index + 1).map_err(crate::error::internal)?)
                .bind(&column.storage.physical_name).bind(&column.display_name)
                .bind(common::alias::canonical_alias(&column.display_name)).bind(super::processing::field_type(spec, &column.storage)?.to_string())
                .bind(spec.defaults.columns.iter().any(|default| default.physical_name == column.storage.physical_name && default.hidden_from_forms))
                .execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        crate::table_definition::child_references::place_staged_after_columns(tx, id).await?;
        id
    } else {
        let definition = ManagedTableDefinition {
            default_currency: None,
            schema_id,
            global: profile_name == crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME,
            profile_name: profile_name.into(),
            table_name: spec.name.clone(),
            stored_columns: columns,
            columns: configuration
                .columns
                .iter()
                .enumerate()
                .map(|(index, column)| Ok(ManagedColumnDefinition {
                    virtual_value: false,
                    ordinal: (index + 1) as i32,
                    display_name: column.display_name.clone(),
                    physical_name: column.storage.physical_name.clone(),
                    field_type: super::processing::field_type(spec, &column.storage)?,
                    rounding: MoneyRounding::None,
                    currency: None,
                    row_currency: Default::default(),
                    required: column.required,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    generated_from_physical_column: None,
                    generated_role: None,
                    hidden_from_forms: spec.defaults.columns.iter().any(|default| default.physical_name == column.storage.physical_name && default.hidden_from_forms),
                    invoice_template_managed: false,
                    option_aliases: Vec::new(),
                }))
                .collect::<Result<_, Status>>()?,
            indexes: Vec::new(),
            links: Vec::new(),
            row_display_columns: configuration.row_display_columns.clone(),
            table_kind: match crate::capabilities::registry().system_table_policy(&spec.name) {
                Some(policy) if policy.access == crate::capabilities::contracts::SystemAccess::Editable => {
                    ManagedTableKind::SystemEditable
                }
                None if spec.storage.catalog_managed() => ManagedTableKind::SystemEditable,
                _ => ManagedTableKind::SystemLocked,
            },
        };
        create_catalog_entry(tx, &definition, ValidationPolicy::None).await?
    };
    sqlx::query(
        "INSERT INTO table_storage_bindings (table_definition_id, owner_module, storage, defaults) VALUES ($1, $2, $3, $4)
         ON CONFLICT (table_definition_id) DO UPDATE SET owner_module = EXCLUDED.owner_module, storage = EXCLUDED.storage, defaults = EXCLUDED.defaults",
    ).bind(table_id).bind(owner_module).bind(storage_json).bind(defaults_json)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    super::processing::register(tx, table_id, spec, &link_targets, &configuration).await?;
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
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let relation = crate::catalog::shared::schema_qualifier::qualified_table_name(
        &spec.storage.schema,
        &spec.storage.relation,
    );
    let mut changed = false;
    for (name, events, kind, trigger_type) in [
        (
            "track_exposed_search_rows",
            "AFTER INSERT OR UPDATE OR DELETE",
            "ROW",
            29_i16,
        ),
        (
            "track_exposed_search_truncate",
            "BEFORE TRUNCATE",
            "STATEMENT",
            34_i16,
        ),
    ] {
        let installed: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass($1)
             AND tgname = $2 AND tgenabled = 'O' AND tgtype = $4
             AND tgfoid = 'public.track_exposed_table_search'::regproc AND tgargs = $3)",
        )
        .bind(&relation)
        .bind(name)
        .bind(format!("{control}\0").into_bytes())
        .bind(trigger_type)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if !installed {
            changed = true;
            let sql = format!(
                "CREATE OR REPLACE TRIGGER {name} {events} ON {relation} FOR EACH {kind}
                 EXECUTE FUNCTION public.track_exposed_table_search('{}')",
                control.replace('\'', "''"),
            );
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        }
    }
    Ok(changed)
}

async fn validate_column_changes(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    spec: &TableSpec,
) -> Result<(), Status> {
    let columns = sqlx::query(
        "SELECT id, physical_name, field_type FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
    ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let columns = columns.into_iter().map(|row| {
        Ok((
            row.try_get::<i64, _>("id").map_err(crate::error::internal)?,
            row.try_get::<String, _>("physical_name").map_err(crate::error::internal)?,
            crate::table_definition::models::read_field_type(&row, "field_type")
                .map_err(crate::error::internal)?,
        ))
    }).collect::<Result<Vec<_>, Status>>()?;
    let declared = spec
        .storage
        .columns
        .iter()
        .map(|column| Ok((&column.physical_name, super::processing::field_type(spec, column)?)))
        .collect::<Result<Vec<_>, Status>>()?;
    let changed = columns
        .iter()
        .filter(|(_, physical, field_type)| {
            !declared
                .iter()
                .any(|(name, declared_type)| *name == physical && declared_type == field_type)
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
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-8731f2becd38",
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
    for &id in &ids {
        let source = crate::catalog::shared::table_source::load(&mut **tx, id).await?;
        let has_rows: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} visible_rows)",
            source.read_sql()
        )))
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let linked: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_definition_links link JOIN table_definitions source ON source.id = link.source_table_id
             WHERE link.linked_table_id = $1 AND source.deleted = FALSE AND NOT (source.id = ANY($2)))
             OR EXISTS (SELECT 1 FROM table_row_archives WHERE table_definition_id = $1)",
        ).bind(id).bind(&ids).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if has_rows || linked {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-1ba8150efb19",
            ));
        }
    }
    Ok(())
}

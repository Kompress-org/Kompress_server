use common::proto::komp_ac::table_definition::{
    GetModuleConfigurationRequest, ModuleConfiguration, ModuleScope as ProtoScope,
    SetModuleConfigurationRequest, module_scope,
};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{ModuleContext, registry};
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::db::DatabaseContext;

use super::selection::{SELECTION_LOCK, for_profile_on};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ModuleScope {
    Defaults,
    Profile(String),
}

impl ModuleScope {
    pub(crate) fn from_proto(scope: Option<ProtoScope>) -> Result<Self, Status> {
        match scope.and_then(|scope| scope.target) {
            Some(module_scope::Target::Defaults(_)) => Ok(Self::Defaults),
            Some(module_scope::Target::ProfileName(name)) => {
                let name = if name == GLOBAL_SCHEMA_NAME {
                    name
                } else {
                    crate::table_definition::operations::post_table_definition::validate_user_profile(&name)?
                };
                Ok(Self::Profile(name))
            }
            None => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-162d516fe391",
            )),
        }
    }

    pub(in crate::capabilities) fn to_proto(&self) -> ProtoScope {
        ProtoScope {
            target: Some(match self {
                Self::Defaults => {
                    module_scope::Target::Defaults(common::proto::komp_ac::common::Empty {})
                }
                Self::Profile(name) => module_scope::Target::ProfileName(name.clone()),
            }),
        }
    }
}

async fn configuration(
    executor: &mut sqlx::PgConnection,
    scope: &ModuleScope,
) -> Result<ModuleConfiguration, Status> {
    let selected = match scope {
        ModuleScope::Defaults => defaults_on(executor).await?,
        ModuleScope::Profile(name) => selection_for_creation_on(executor, name).await?,
    };
    let selected_modules = selected
        .ids()
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
    let accounting_currency = match scope {
        ModuleScope::Defaults => String::new(),
        ModuleScope::Profile(name) => sqlx::query_scalar::<_, Option<String>>(
            "SELECT accounting_currency FROM schemas WHERE name = $1",
        )
        .bind(name)
        .fetch_optional(&mut *executor)
        .await
        .map_err(crate::error::internal)?
        .flatten()
        .unwrap_or_default(),
    };
    let schema_id = match scope {
        ModuleScope::Defaults => None,
        ModuleScope::Profile(name) => sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
            .bind(name)
            .fetch_optional(&mut *executor)
            .await
            .map_err(crate::error::internal)?,
    };
    Ok(ModuleConfiguration {
        data_access_requests: super::data_access::requests(executor, schema_id).await?,
        accounting_currency,
        scope: Some(scope.to_proto()),
        available_modules: registry().ids().into_iter().map(str::to_string).collect(),
        modules: registry()
            .entries
            .iter()
            .map(
                |module| common::proto::komp_ac::table_definition::ModuleDescriptor {
                    id: module.id().into(),
                    exclusive_roles: module
                        .exclusive_roles()
                        .iter()
                        .map(|role| *role as i32)
                        .collect(),
                    column_roles: module
                        .column_roles()
                        .iter()
                        .map(|role| {
                            common::proto::komp_ac::table_definition::ModuleColumnRoleDescriptor {
                                name: role.role.name().into(),
                                field_type: role.field_type.to_string(),
                            }
                        })
                        .collect(),
                    field_types: module
                        .column_types()
                        .iter()
                        .map(
                            |column| common::proto::komp_ac::table_definition::ModuleFieldType {
                                name: column.kind.name().into(),
                                required_modules: column
                                    .required_modules
                                    .iter()
                                    .map(|id| (*id).into())
                                    .collect(),
                            },
                        )
                        .collect(),
                },
            )
            .collect(),
        effective_modules: selected_modules.clone(),
        selected_modules,
    })
}

pub(crate) async fn get_configuration(
    db: &DatabaseContext,
    request: GetModuleConfigurationRequest,
) -> Result<ModuleConfiguration, Status> {
    let scope = ModuleScope::from_proto(request.scope)?;
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let response = configuration(&mut tx, &scope).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(response)
}

async fn validate_deactivation(
    tx: &mut Transaction<'_, Postgres>,
    module: &super::Module,
    context: ModuleContext<'_>,
) -> Result<(), Status> {
    let columns = sqlx::query_as::<_, (String, Option<String>)>(
        r#"
        SELECT definition.table_name, column_definition.field_type
        FROM table_definitions definition
        LEFT JOIN table_definition_columns column_definition
            ON column_definition.table_definition_id = definition.id
        LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
        WHERE definition.schema_id = $1 AND binding.owner_module IS DISTINCT FROM $2
        "#,
    )
    .bind(context.schema_id)
    .bind(module.id())
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to inspect module-owned structures: {error}"
        ))
    })?;
    for (table, field_type) in columns {
        let owns_table = module
            .system_tables()
            .iter()
            .any(|policy| policy.name == table && policy.blocks_deactivation)
            || module.reserved_tables().contains(&table.as_str())
            || module.profile_blueprint().is_some_and(|blueprint| {
                blueprint
                    .provisioned_local_tables()
                    .contains(&table.as_str())
            });
        let field_type = field_type
            .map(|value| common::field_type::FieldType::parse(&value))
            .transpose().map_err(crate::error::internal)?;
        let owns_column = field_type.is_some_and(|field_type| {
            module
                .column_types()
                .iter()
                .any(|column| column.describes(&field_type))
        });
        if owns_table || owns_column {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-de9e7412d863",
                &[
                    ("v0", format!("{}", module.id())),
                    ("v1", format!("{}", context.profile_name)),
                ],
            ));
        }
    }
    crate::catalog::module_tables::registration::validate_deactivation(
        tx,
        context.schema_id,
        module.id(),
    )
    .await?;
    module.validate_deactivation(tx, context).await
}

pub(crate) async fn set_configuration(
    db: &DatabaseContext,
    request: SetModuleConfigurationRequest,
) -> Result<ModuleConfiguration, Status> {
    let scope = ModuleScope::from_proto(request.scope)?;
    let currency = if request.accounting_currency.is_empty() {
        None
    } else {
        if matches!(scope, ModuleScope::Defaults) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-ed250c7b852d",
            ));
        }
        Some(crate::column_types::money::normalize_currency_code(
            &request.accounting_currency,
        )?)
    };
    let selected = registry().selected(&request.enabled_modules)?;
    selected.validate_data_dependencies()?;
    let access_updates = super::data_access::parse_updates(request.data_access_updates, &selected)?;
    let profile_name = match &scope {
        ModuleScope::Profile(name) => name,
        ModuleScope::Defaults => {
            if !access_updates.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-137f35397b14",
                ));
            }
            let mut tx = db.begin().await.map_err(crate::error::internal)?;
            lock_configuration(&mut tx).await?;
            sqlx::query("DELETE FROM module_defaults")
                .execute(&mut *tx)
                .await
                .map_err(crate::error::internal)?;
            for module in selected.ids() {
                sqlx::query("INSERT INTO module_defaults (module_id) VALUES ($1)")
                    .bind(module)
                    .execute(&mut *tx)
                    .await
                    .map_err(crate::error::internal)?;
            }
            let response = configuration(&mut tx, &scope).await?;
            tx.commit().await.map_err(crate::error::internal)?;
            return Ok(response);
        }
    };
    crate::db::migrate_modules(db.pool(), &request.enabled_modules)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to migrate selected modules: {error}"))
        })?;
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db).await;
    let mut tx = db.begin().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to start module configuration transaction: {error}"
        ))
    })?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(SELECTION_LOCK)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock module configuration: {error}"))
        })?;
    let schema_id =
        sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1 FOR UPDATE")
            .bind(profile_name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-999930725d06"))?;
    if let Some(currency) = currency {
        set_accounting_currency(&mut tx, schema_id, &currency).await?;
    }
    let previous = for_profile_on(&mut tx, profile_name).await?;
    sqlx::query("DELETE FROM profile_modules WHERE scope_name = $1")
        .bind(profile_name)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to replace module selection: {error}"))
        })?;
    for module in &request.enabled_modules {
        sqlx::query(
            r#"
            INSERT INTO profile_modules (scope_name, module_id)
            VALUES ($1, $2)
            "#,
        )
        .bind(profile_name)
        .bind(module)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store module selection: {error}"))
        })?;
    }
    let current = for_profile_on(&mut tx, profile_name).await?;
    super::data_access::apply_updates(&mut tx, schema_id, &current, &access_updates).await?;
    let context = ModuleContext {
        schema_id,
        profile_name: profile_name,
        global: profile_name == GLOBAL_SCHEMA_NAME,
    };
    for module in &previous.entries {
        if !current.contains(module.id()) {
            validate_deactivation(&mut tx, module, context).await?;
            crate::catalog::module_tables::registration::deactivate(
                &mut tx,
                schema_id,
                module.id(),
            )
            .await?;
        }
    }
    for module in &current.entries {
        if !previous.contains(module.id()) {
            module.activate(&mut tx, context).await?;
            module.enabled(&mut tx, context).await?;
        }
    }
    if previous.ids() != current.ids() {
        for module in &current.entries {
            module.register_tables(&mut tx, context).await?;
        }
        enqueue_reindex(&mut tx, schema_id, profile_name).await?;
    }

    let response = configuration(&mut *tx, &scope).await?;
    schema_change.commit(tx).await.map_err(|error| {
        crate::error::internal(format!("Failed to commit module configuration: {error}"))
    })?;
    Ok(response)
}

async fn enqueue_reindex(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), Status> {
    let tables = sqlx::query_scalar::<_, String>(
        r#"
        SELECT table_name
        FROM table_definitions
        WHERE schema_id = $1
          AND deleted = FALSE
        "#,
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to list tables for module reindex: {error}"))
    })?;
    for table in tables {
        crate::search::enqueue_table_search_reindex(tx, profile_name, &table)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to schedule module reindex: {error}"))
            })?;
    }
    Ok(())
}

pub(crate) async fn activate_module(
    tx: &mut Transaction<'_, Postgres>,
    context: ModuleContext<'_>,
    module_id: &str,
) -> Result<(), Status> {
    let selected = for_profile_on(&mut **tx, context.profile_name).await?;
    let module = selected
        .entries
        .iter()
        .find(|module| module.id() == module_id)
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-47842b38d83c")
        })?;
    module.activate(tx, context).await
}

pub(crate) async fn defaults_on(
    connection: &mut sqlx::PgConnection,
) -> Result<super::CapabilityRegistry, Status> {
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
        .bind(SELECTION_LOCK)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    let ids =
        sqlx::query_scalar::<_, String>("SELECT module_id FROM module_defaults ORDER BY module_id")
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    registry().selected(&ids)
}

pub(crate) async fn selection_for_creation_on(
    connection: &mut sqlx::PgConnection,
    profile_name: &str,
) -> Result<super::CapabilityRegistry, Status> {
    let selected = for_profile_on(connection, profile_name).await?;
    let exists =
        sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
            .bind(profile_name)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
    if exists || profile_name == GLOBAL_SCHEMA_NAME {
        Ok(selected)
    } else {
        defaults_on(connection).await
    }
}

pub(crate) async fn initialize_profile_selection(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<(), Status> {
    if profile_name == GLOBAL_SCHEMA_NAME {
        return Ok(());
    }
    defaults_on(&mut **tx).await?;
    sqlx::query(
        "INSERT INTO profile_modules (scope_name, module_id)
         SELECT $1, module_id FROM module_defaults",
    )
    .bind(profile_name)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

pub(crate) async fn activate_profile(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), Status> {
    let selected = for_profile_on(&mut **tx, profile_name).await?;
    selected.validate_data_dependencies()?;
    let context = ModuleContext {
        schema_id,
        profile_name,
        global: profile_name == GLOBAL_SCHEMA_NAME,
    };
    for module in &selected.entries {
        module.activate(tx, context).await?;
    }
    Ok(())
}

/// Runs the switch-on step of the given modules, which are selected and
/// activated already. For a blueprint import that turns modules on.
pub(crate) async fn enable_modules(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
    module_ids: &[&str],
) -> Result<(), Status> {
    let selected = for_profile_on(&mut **tx, profile_name).await?;
    let context = ModuleContext {
        schema_id,
        profile_name,
        global: profile_name == GLOBAL_SCHEMA_NAME,
    };
    for module in &selected.entries {
        if module_ids.contains(&module.id()) {
            module.enabled(tx, context).await?;
        }
    }
    Ok(())
}

pub(crate) async fn lock_configuration(tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(SELECTION_LOCK)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock module configuration: {error}"))
        })?;
    Ok(())
}

/// Sets a profile's accounting currency once. The same currency again is
/// accepted; a different one is refused, as books kept in one currency cannot
/// move to another. One statement sets and reads it, so a concurrent writer
/// waits for the row and then sees the stored currency.
pub(crate) async fn set_accounting_currency(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    currency: &str,
) -> Result<(), Status> {
    let stored = sqlx::query_scalar::<_, Option<String>>(
        "UPDATE schemas SET accounting_currency = COALESCE(accounting_currency, $2) WHERE id = $1 RETURNING accounting_currency",
    )
    .bind(schema_id)
    .bind(currency)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-999930725d06"))?;
    if stored.as_deref() != Some(currency) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-d7b24c6abe33",
        ));
    }
    Ok(())
}

pub(crate) async fn copy_selection(
    tx: &mut Transaction<'_, Postgres>,
    source_profile: &str,
    target_profile: &str,
) -> Result<(), Status> {
    let source = sqlx::query_scalar::<_, String>(
        "SELECT module_id FROM profile_modules WHERE scope_name = $1 ORDER BY module_id",
    )
    .bind(source_profile)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load copied module selection: {error}"))
    })?;
    registry().selected(&source)?;
    let target = for_profile_on(&mut **tx, target_profile).await?;
    for module in source {
        sqlx::query(
            r#"
            INSERT INTO profile_modules (scope_name, module_id)
            VALUES ($1, $2)
            ON CONFLICT (scope_name, module_id) DO NOTHING
            "#,
        )
        .bind(target_profile)
        .bind(module)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to copy profile module selection: {error}"))
        })?;
    }
    let current = for_profile_on(&mut **tx, target_profile).await?;
    current.validate_data_dependencies()?;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(target_profile)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to find copied module scope: {error}"))
        })?;
    let context = ModuleContext {
        schema_id,
        profile_name: target_profile,
        global: false,
    };
    for module in &current.entries {
        if !target.contains(module.id()) {
            module.activate(tx, context).await?;
        }
    }
    if current.ids() != target.ids() {
        for module in &current.entries {
            module.register_tables(tx, context).await?;
        }
        enqueue_reindex(tx, schema_id, target_profile).await?;
    }
    Ok(())
}

pub(crate) async fn delete_selection(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<(), Status> {
    sqlx::query("DELETE FROM profile_modules WHERE scope_name = $1")
        .bind(profile_name)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to remove profile module selection: {error}"
            ))
        })?;
    Ok(())
}

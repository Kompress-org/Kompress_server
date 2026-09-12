use std::collections::BTreeSet;

use common::proto::komp_ac::table_definition::{
    GetModuleConfigurationRequest, ModuleConfiguration, ModuleScope as ProtoScope,
    SetModuleConfigurationRequest, module_scope,
};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::{ModuleContext, registry};
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::db::DatabaseContext;

use super::selection::{for_profile_on, SELECTION_LOCK};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ModuleScope {
    Global,
    Profile(String),
}

impl ModuleScope {
    pub(crate) fn from_proto(scope: Option<ProtoScope>) -> Result<Self, Status> {
        match scope.and_then(|scope| scope.target) {
            Some(module_scope::Target::Global(_)) => Ok(Self::Global),
            Some(module_scope::Target::ProfileName(name)) => {
                let name = crate::table_definition::operations::post_table_definition::validate_user_profile(&name)?;
                Ok(Self::Profile(name))
            }
            None => Err(Status::invalid_argument("Module scope is required")),
        }
    }

    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Global => GLOBAL_SCHEMA_NAME,
            Self::Profile(name) => name,
        }
    }

    pub(in crate::capabilities) fn to_proto(&self) -> ProtoScope {
        ProtoScope {
            target: Some(match self {
                Self::Global => {
                    module_scope::Target::Global(common::proto::komp_ac::common::Empty {})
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
    let rows = sqlx::query_as::<_, (String, String)>(
        r#"
        SELECT scope_name, module_id
        FROM profile_modules
        WHERE scope_name IN ('global', $1)
        ORDER BY scope_name, module_id
        "#,
    )
    .bind(scope.name())
    .fetch_all(&mut *executor)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to read module configuration: {error}"))
    })?;
    let selected_modules: Vec<_> = rows
        .iter()
        .filter(|(name, _)| name == scope.name())
        .map(|(_, id)| id.clone())
        .collect();
    let inherited_modules: Vec<_> = rows
        .iter()
        .filter(|(name, _)| name == GLOBAL_SCHEMA_NAME && scope.name() != GLOBAL_SCHEMA_NAME)
        .map(|(_, id)| id.clone())
        .collect();
    let effective: Vec<_> = selected_modules
        .iter()
        .chain(&inherited_modules)
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let effective = registry().selected(&effective)?;
    let accounting_currency = sqlx::query_scalar::<_, Option<String>>(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
    ).bind(scope.name()).fetch_optional(&mut *executor).await.map_err(crate::error::internal)?
        .flatten().unwrap_or_default();
    Ok(ModuleConfiguration {
        accounting_currency,
        scope: Some(scope.to_proto()),
        available_modules: registry().ids().into_iter().map(str::to_string).collect(),
        selected_modules,
        inherited_modules,
        effective_modules: effective.ids().into_iter().map(str::to_string).collect(),
    })
}

pub(crate) async fn get_configuration(
    db: &DatabaseContext,
    request: GetModuleConfigurationRequest,
) -> Result<ModuleConfiguration, Status> {
    let scope = ModuleScope::from_proto(request.scope)?;
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    configuration(&mut connection, &scope).await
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
        let owns_column = field_type.is_some_and(|field_type| {
            module
                .column_types()
                .iter()
                .any(|column| column.describes(&field_type))
        });
        if owns_table || owns_column {
            return Err(Status::failed_precondition(format!(
                "Module '{}' cannot be disabled while profile '{}' contains its table or column structures",
                module.id(),
                context.profile_name,
            )));
        }
    }
    crate::catalog::module_tables::registration::validate_deactivation(tx, context.schema_id, module.id()).await?;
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
        if matches!(scope, ModuleScope::Global) {
            return Err(Status::invalid_argument("Bookkeeping currency belongs to a profile, not global module settings"));
        }
        Some(crate::column_types::money::normalize_currency_code(&request.accounting_currency)?)
    };
    let selected = registry().selected(&request.enabled_modules)?;
    if matches!(scope, ModuleScope::Global) && selected.document_format()?.is_some() {
        return Err(Status::invalid_argument("Document modules must be selected for a profile, not globally"));
    }
    crate::db::migrate_modules(db.pool(), &request.enabled_modules).await
        .map_err(|error| crate::error::internal(format!("Failed to migrate selected modules: {error}")))?;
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
    if let Some(currency) = currency {
        let stored = sqlx::query_scalar::<_, Option<String>>(
            "SELECT accounting_currency FROM schemas WHERE name = $1 FOR UPDATE",
        ).bind(scope.name()).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
            .ok_or_else(|| Status::not_found("Profile not found"))?;
        if stored.as_ref().is_some_and(|stored| stored != &currency) {
            return Err(Status::failed_precondition("Profile accounting currency cannot change"));
        }
        if stored.is_none() {
            sqlx::query("UPDATE schemas SET accounting_currency = $2 WHERE name = $1")
                .bind(scope.name()).bind(&currency).execute(&mut *tx).await.map_err(crate::error::internal)?;
        }
    }
    let scopes = sqlx::query_scalar::<_, String>(
        r#"
        SELECT name
        FROM schemas
        UNION
        SELECT scope_name
        FROM profile_modules
        ORDER BY 1
        "#,
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to list module scopes: {error}")))?;
    let affected: Vec<_> = if matches!(scope, ModuleScope::Global) {
        scopes
    } else {
        vec![scope.name().to_string()]
    };
    let mut previous = Vec::new();
    for name in &affected {
        previous.push(for_profile_on(&mut tx, name).await?);
    }
    sqlx::query("DELETE FROM profile_modules WHERE scope_name = $1")
        .bind(scope.name())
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
        .bind(scope.name())
        .bind(module)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store module selection: {error}"))
        })?;
    }
    for (name, previous) in affected.iter().zip(previous) {
        let current = for_profile_on(&mut tx, name).await?;
        let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
            .bind(name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to resolve module scope: {error}"))
            })?;
        let Some(schema_id) = schema_id else {
            continue;
        };
        let context = ModuleContext {
            schema_id,
            profile_name: name,
            global: name == GLOBAL_SCHEMA_NAME,
        };
        for module in &previous.entries {
            if !current.contains(module.id()) {
                validate_deactivation(&mut tx, module, context).await?;
                crate::catalog::module_tables::registration::deactivate(&mut tx, schema_id, module.id()).await?;
            }
        }
        for module in &current.entries {
            if !previous.contains(module.id()) {
                module.activate(&mut tx, context).await?;
            }
        }
        if previous.ids() != current.ids() {
            enqueue_reindex(&mut tx, schema_id, name).await?;
        }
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
    let module = selected.entries.iter().find(|module| module.id() == module_id)
        .ok_or_else(|| Status::failed_precondition("The table's module is not enabled"))?;
    module.activate(tx, context).await
}

pub(crate) async fn activate_profile(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), Status> {
    let selected = for_profile_on(&mut **tx, profile_name).await?;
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

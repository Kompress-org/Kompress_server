use std::collections::BTreeSet;

use common::proto::komp_ac::table_definition::{
    GetModuleConfigurationRequest, ModuleConfiguration, ModuleScope as ProtoScope,
    SetModuleConfigurationRequest, module_scope,
};
use sqlx::{PgConnection, PgExecutor, PgPool, Postgres, Transaction};
use tonic::Status;

use super::{CapabilityRegistry, ModuleContext, registry};
use crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::db::DatabaseContext;

const SELECTION_LOCK: i64 = 20_260_907_001;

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

    fn to_proto(&self) -> ProtoScope {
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

pub(crate) async fn for_profile_on(
    connection: &mut PgConnection,
    profile_name: &str,
) -> Result<CapabilityRegistry<'static>, Status> {
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
        .bind(SELECTION_LOCK)
        .execute(&mut *connection)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock module selection: {error}"))
        })?;
    let ids = sqlx::query_scalar::<_, Vec<String>>(
        r#"
        SELECT COALESCE(
            ARRAY_AGG(DISTINCT selection.module_id ORDER BY selection.module_id)
                FILTER (WHERE selection.module_id IS NOT NULL),
            ARRAY[]::TEXT[]
        )
        FROM profile_modules selection
        WHERE selection.scope_name IN ('global', $1)
        "#,
    )
    .bind(profile_name)
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load profile modules: {error}")))?;
    registry().selected(&ids)
}

pub(crate) async fn for_profile(
    pool: &PgPool,
    profile_name: &str,
) -> Result<CapabilityRegistry<'static>, Status> {
    let mut tx = pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start module selection transaction: {error}"))
    })?;
    let selected = for_profile_on(&mut tx, profile_name).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to finish module selection transaction: {error}"))
    })?;
    Ok(selected)
}

pub(crate) async fn for_schema_on(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<CapabilityRegistry<'static>, Status> {
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
        .bind(SELECTION_LOCK)
        .execute(&mut *connection)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock module selection: {error}"))
        })?;
    let (_name, ids) = sqlx::query_as::<_, (String, Vec<String>)>(
        r#"
        SELECT scope.name, COALESCE(
            ARRAY_AGG(DISTINCT selection.module_id ORDER BY selection.module_id)
                FILTER (WHERE selection.module_id IS NOT NULL),
            ARRAY[]::TEXT[]
        )
        FROM schemas scope
        LEFT JOIN profile_modules selection
            ON selection.scope_name IN ('global', scope.name)
        WHERE scope.id = $1
        GROUP BY scope.name
        "#,
    )
    .bind(schema_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load schema modules: {error}")))?
    .ok_or_else(|| Status::not_found("Profile not found"))?;
    registry().selected(&ids)
}

pub(crate) async fn for_schema(
    pool: &PgPool,
    schema_id: i64,
) -> Result<CapabilityRegistry<'static>, Status> {
    let mut tx = pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start module selection transaction: {error}"))
    })?;
    let selected = for_schema_on(&mut tx, schema_id).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to finish module selection transaction: {error}"))
    })?;
    Ok(selected)
}

pub(crate) async fn for_table_on(
    connection: &mut PgConnection,
    table_definition_id: i64,
) -> Result<CapabilityRegistry<'static>, Status> {
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
        .bind(SELECTION_LOCK)
        .execute(&mut *connection)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock module selection: {error}"))
        })?;
    let (_name, ids) = sqlx::query_as::<_, (String, Vec<String>)>(
        r#"
        SELECT scope.name, COALESCE(
            ARRAY_AGG(DISTINCT selection.module_id ORDER BY selection.module_id)
                FILTER (WHERE selection.module_id IS NOT NULL),
            ARRAY[]::TEXT[]
        )
        FROM table_definitions definition
        JOIN schemas scope
            ON scope.id = definition.schema_id
        LEFT JOIN profile_modules selection
            ON selection.scope_name IN ('global', scope.name)
        WHERE definition.id = $1
        GROUP BY scope.name
        "#,
    )
    .bind(table_definition_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load table modules: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;
    registry().selected(&ids)
}

pub(crate) async fn for_table(
    pool: &PgPool,
    table_definition_id: i64,
) -> Result<CapabilityRegistry<'static>, Status> {
    let mut tx = pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start module selection transaction: {error}"))
    })?;
    let selected = for_table_on(&mut tx, table_definition_id).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to finish module selection transaction: {error}"))
    })?;
    Ok(selected)
}

pub(crate) async fn require_enabled_on(
    connection: &mut PgConnection,
    profile_name: &str,
    module: &str,
) -> Result<(), Status> {
    if !for_profile_on(connection, profile_name).await?.contains(module) {
        return Err(Status::failed_precondition(format!(
            "Module '{module}' is not enabled for '{profile_name}'"
        )));
    }
    Ok(())
}

pub(crate) async fn require_enabled(
    pool: &PgPool,
    profile_name: &str,
    module: &str,
) -> Result<(), Status> {
    if !for_profile(pool, profile_name).await?.contains(module) {
        return Err(Status::failed_precondition(format!(
            "Module '{module}' is not enabled for '{profile_name}'"
        )));
    }
    Ok(())
}

async fn configuration(
    executor: impl PgExecutor<'_>,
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
    .fetch_all(executor)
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
    Ok(ModuleConfiguration {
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
    configuration(&**db, &scope).await
}

async fn validate_deactivation(
    tx: &mut Transaction<'_, Postgres>,
    module: &super::module::Module,
    context: ModuleContext<'_>,
) -> Result<(), Status> {
    let columns = sqlx::query_as::<_, (String, Option<String>)>(
        r#"
        SELECT definition.table_name, column_definition.field_type
        FROM table_definitions definition
        LEFT JOIN table_definition_columns column_definition
            ON column_definition.table_definition_id = definition.id
        WHERE definition.schema_id = $1
        "#,
    )
    .bind(context.schema_id)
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
    crate::catalog::registration::validate_deactivation(tx, context.schema_id, module.id()).await?;
    module.validate_deactivation(tx, context).await
}

pub(crate) async fn set_configuration(
    db: &DatabaseContext,
    request: SetModuleConfigurationRequest,
) -> Result<ModuleConfiguration, Status> {
    let scope = ModuleScope::from_proto(request.scope)?;
    let selected = registry().selected(&request.enabled_modules)?;
    if matches!(scope, ModuleScope::Global) && selected.document_format()?.is_some() {
        return Err(Status::invalid_argument("Document modules must be selected for a profile, not globally"));
    }
    crate::db::migrate_modules(db.pool(), &request.enabled_modules).await
        .map_err(|error| crate::error::internal(format!("Failed to migrate selected modules: {error}")))?;
    let schema_change = crate::catalog::read_plan_cache::begin_schema_change(db).await;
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
                validate_deactivation(&mut tx, *module, context).await?;
                crate::catalog::registration::deactivate(&mut tx, schema_id, module.id()).await?;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(name: &str) -> Option<ProtoScope> {
        Some(if name == GLOBAL_SCHEMA_NAME {
            ModuleScope::Global.to_proto()
        } else {
            ModuleScope::Profile(name.into()).to_proto()
        })
    }

    fn request(name: &str, modules: &[&str]) -> SetModuleConfigurationRequest {
        SetModuleConfigurationRequest {
            scope: scope(name),
            enabled_modules: modules.iter().map(|id| (*id).into()).collect(),
        }
    }

    async fn setup(pool: &sqlx::PgPool) {
        crate::db::MIGRATOR.run(pool).await.unwrap();
        sqlx::query(
            "INSERT INTO schemas (name) VALUES ('first'), ('second')",
        )
        .execute(pool)
        .await
        .unwrap();
    }

    #[test]
    fn scope_requires_an_explicit_valid_target() {
        assert!(ModuleScope::from_proto(None).is_err());
        assert_eq!(
            ModuleScope::from_proto(scope("global")).unwrap(),
            ModuleScope::Global
        );
        assert_eq!(
            ModuleScope::from_proto(scope("first")).unwrap(),
            ModuleScope::Profile("first".into())
        );
        let invalid = Some(ProtoScope {
            target: Some(module_scope::Target::ProfileName("global".into())),
        });
        assert!(ModuleScope::from_proto(invalid).is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn document_modules_are_opt_in_profile_alternatives_and_share_migrations(pool: sqlx::PgPool) {
        setup(&pool).await;
        let db = DatabaseContext::uncached(pool.clone());
        let absent: bool = sqlx::query_scalar("SELECT to_regclass('document_templates') IS NULL AND to_regclass('first.document_runs') IS NULL")
            .fetch_one(&pool).await.unwrap();
        assert!(absent);
        assert!(crate::documents::list_enabled_document_templates(&pool, "first").await.is_err());
        assert!(set_configuration(&db, request("global", &["documents_typst"])).await.is_err());
        assert!(set_configuration(&db, request("first", &["documents_typst", "documents_text"])).await.is_err());
        set_configuration(&db, request("first", &["documents_typst"])).await.unwrap();
        let second_absent: bool = sqlx::query_scalar("SELECT to_regclass('second.document_runs') IS NULL")
            .fetch_one(&pool).await.unwrap();
        assert!(second_absent);
        set_configuration(&db, request("second", &["documents_text"])).await.unwrap();
        crate::db::migrate(&pool).await.unwrap();
        let shared: bool = sqlx::query_scalar(
            "SELECT to_regclass('public._sqlx_migrations_documents') IS NOT NULL
                AND to_regclass('public._sqlx_migrations_documents_typst') IS NULL
                AND to_regclass('public._sqlx_migrations_documents_text') IS NULL
                AND to_regclass('first.document_runs') IS NOT NULL
                AND to_regclass('second.document_runs') IS NOT NULL",
        ).fetch_one(&pool).await.unwrap();
        assert!(shared);
        set_configuration(&db, request("first", &[])).await.unwrap();
        assert!(crate::documents::list_enabled_document_templates(&pool, "first").await.is_err());
        set_configuration(&db, request("first", &["documents_text"])).await.unwrap();
        sqlx::query("INSERT INTO first.document_runs DEFAULT VALUES").execute(&pool).await.unwrap();
        let error = set_configuration(&db, request("first", &[])).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(set_configuration(&db, request("first", &["documents_typst"])).await.is_err());
        assert_eq!(for_profile(&pool, "first").await.unwrap().ids(), ["documents_text"]);
    }

    #[sqlx::test(migrations = false)]
    async fn global_selection_is_inherited_and_local_replacement_cannot_disable_it(
        pool: sqlx::PgPool,
    ) {
        setup(&pool).await;
        let db = DatabaseContext::new(pool.clone());
        assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
        set_configuration(&db, request("global", &["exchange_rates"]))
            .await
            .unwrap();
        let config = set_configuration(&db, request("first", &["exchange_rates"]))
            .await
            .unwrap();
        assert_eq!(config.selected_modules, ["exchange_rates"]);
        assert_eq!(config.inherited_modules, ["exchange_rates"]);
        assert_eq!(config.effective_modules, ["exchange_rates"]);
        let config = set_configuration(&db, request("first", &[])).await.unwrap();
        assert!(config.selected_modules.is_empty());
        assert_eq!(config.effective_modules, ["exchange_rates"]);
        assert_eq!(for_schema(&pool, 3).await.unwrap().ids(), ["exchange_rates"]);
        assert_eq!(
            for_profile(&pool, "future_profile").await.unwrap().ids(),
            ["exchange_rates"]
        );
        set_configuration(&db, request("second", &["exchange_rates"]))
            .await
            .unwrap();
        set_configuration(&db, request("global", &[]))
            .await
            .unwrap();
        assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
        assert_eq!(
            for_profile(&pool, "second").await.unwrap().ids(),
            ["exchange_rates"]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn invalid_or_in_use_selection_changes_leave_configuration_unchanged(pool: sqlx::PgPool) {
        setup(&pool).await;
        sqlx::query("UPDATE schemas SET accounting_currency = 'EUR' WHERE name = 'first'")
            .execute(&pool).await.unwrap();
        let db = DatabaseContext::new(pool.clone());
        set_configuration(&db, request("first", &["accounting"]))
            .await
            .unwrap();
        assert!(
            set_configuration(&db, request("first", &["unknown"]))
                .await
                .is_err()
        );
        assert!(
            set_configuration(&db, request("first", &["accounting", "accounting"]))
                .await
                .is_err()
        );
        sqlx::query("INSERT INTO table_definitions (schema_id, table_name, table_kind, columns, indexes) VALUES (2, 'ledger_accounts', 'system', '[]', '[]')")
            .execute(&pool).await.unwrap();
        let table_id: i64 = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = 2 AND table_name = 'ledger_accounts'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(for_table(&pool, table_id).await.unwrap().ids(), ["accounting"]);
        let error = set_configuration(&db, request("first", &[]))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            for_profile(&pool, "first").await.unwrap().ids(),
            ["accounting"]
        );
    }

    #[sqlx::test(migrations = false)]
    async fn transaction_selection_blocks_configuration_changes_until_completion(
        pool: sqlx::PgPool,
    ) {
        setup(&pool).await;
        let mut reader = pool.begin().await.unwrap();
        for_profile_on(&mut reader, "first").await.unwrap();
        let mut writer = pool.begin().await.unwrap();
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(SELECTION_LOCK)
            .fetch_one(&mut *writer)
            .await
            .unwrap();
        assert!(!locked);
        reader.rollback().await.unwrap();
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(SELECTION_LOCK)
            .fetch_one(&mut *writer)
            .await
            .unwrap();
        assert!(locked);
        writer.rollback().await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn conversion_module_can_be_disabled_without_removing_its_settings(pool: sqlx::PgPool) {
        setup(&pool).await;
        let db = DatabaseContext::new(pool.clone());
        let installed: bool = sqlx::query_scalar("SELECT to_regclass('exchange_rate_import_batches') IS NOT NULL")
            .fetch_one(&pool).await.unwrap();
        assert!(!installed);
        set_configuration(&db, request("first", &["exchange_rates"])).await.unwrap();
        let installed: bool = sqlx::query_scalar(
            r#"SELECT to_regclass('exchange_rate_import_batches') IS NOT NULL
                AND to_regclass('public._sqlx_migrations_exchange_rates') IS NOT NULL
                AND to_regclass('first.currency_conversions') IS NOT NULL
                AND to_regclass('first.currency_conversion_metadata') IS NOT NULL"#,
        ).fetch_one(&pool).await.unwrap();
        assert!(installed);
        sqlx::query("INSERT INTO profile_enabled_rate_sources (schema_id, source_id) VALUES (2, 'ecb')")
            .execute(&pool).await.unwrap();
        set_configuration(&db, request("first", &[])).await.unwrap();
        let selected = for_profile(&pool, "first").await.unwrap();
        assert_eq!(selected.currency_conversion().err().unwrap().code(), tonic::Code::FailedPrecondition);
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM profile_enabled_rate_sources WHERE schema_id = 2")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(count, 1);
        let migrations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM public._sqlx_migrations_exchange_rates")
            .fetch_one(&pool).await.unwrap();
        set_configuration(&db, request("first", &["exchange_rates"])).await.unwrap();
        let retained_migrations: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM public._sqlx_migrations_exchange_rates")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(retained_migrations, migrations);
    }

    #[sqlx::test(migrations = false)]
    async fn migration_failure_leaves_module_selection_unchanged(pool: sqlx::PgPool) {
        setup(&pool).await;
        crate::db::migrate_modules(&pool, &["exchange_rates".into()]).await.unwrap();
        sqlx::query(
            "UPDATE public._sqlx_migrations_exchange_rates
            SET checksum = $1",
        ).bind(vec![0_u8]).execute(&pool).await.unwrap();
        let db = DatabaseContext::new(pool.clone());
        let error = set_configuration(&db, request("first", &["exchange_rates"])).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
        let absent: bool = sqlx::query_scalar("SELECT to_regclass('first.currency_conversions') IS NULL")
            .fetch_one(&pool).await.unwrap();
        assert!(absent);
    }

    #[sqlx::test(migrations = false)]
    async fn activation_failure_keeps_completed_migrations_but_rolls_back_selection(pool: sqlx::PgPool) {
        setup(&pool).await;
        sqlx::query(
            "INSERT INTO table_definitions
                (id, schema_id, table_name, table_kind, columns, indexes, deleted)
            VALUES (10, 2, 'currency_conversions', 'system', '[]', '[]', TRUE)",
        ).execute(&pool).await.unwrap();
        let db = DatabaseContext::new(pool.clone());
        let error = set_configuration(&db, request("first", &["exchange_rates"])).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(for_profile(&pool, "first").await.unwrap().ids().is_empty());
        let installed: bool = sqlx::query_scalar(
            "SELECT to_regclass('exchange_rate_import_batches') IS NOT NULL
                AND to_regclass('public._sqlx_migrations_exchange_rates') IS NOT NULL",
        ).fetch_one(&pool).await.unwrap();
        assert!(installed);
    }

    #[sqlx::test(migrations = false)]
    async fn accounting_activation_leaves_unused_profiles_unprovisioned(pool: sqlx::PgPool) {
        setup(&pool).await;
        sqlx::query("UPDATE schemas SET accounting_currency = 'EUR' WHERE name = 'first'")
            .execute(&pool).await.unwrap();
        let db = DatabaseContext::new(pool.clone());
        for profile in ["first", "second"] {
            set_configuration(&db, request(profile, &["accounting"])).await.unwrap();
        }
        crate::db::migrate(&pool).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM table_definitions")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(count, 0);
        for profile in ["first", "second"] {
            set_configuration(&db, request(profile, &[])).await.unwrap();
            assert!(for_profile(&pool, profile).await.unwrap().ids().is_empty());
        }
    }

    #[sqlx::test(migrations = false)]
    async fn inherited_accounting_requires_currency_only_when_a_definition_provisions_storage(pool: sqlx::PgPool) {
        setup(&pool).await;
        let db = DatabaseContext::new(pool.clone());
        set_configuration(&db, request("global", &["accounting"])).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM table_definitions")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(count, 0);
        let mut table = common::proto::komp_ac::table_definition::PostTableDefinitionRequest {
            profile_name: "future".into(), table_name: "notes".into(),
            columns: vec![common::proto::komp_ac::table_definition::ColumnDefinition {
                name: "text".into(), field_type: "TEXT".into(), ..Default::default()
            }],
            row_display_columns: vec!["text".into()], ..Default::default()
        };
        crate::table_definition::post_table_definition(&db, table.clone()).await.unwrap();
        let unprovisioned: bool = sqlx::query_scalar(
            "SELECT accounting_currency IS NULL AND to_regclass('future.general_ledger') IS NULL
             FROM schemas WHERE name = 'future'",
        ).fetch_one(&pool).await.unwrap();
        assert!(unprovisioned);
        table.table_name = "accounts".into();
        table.columns[0].field_type = "ACCOUNT".into();
        let error = crate::table_definition::post_table_definition(&db, table.clone()).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("currency"));
        let rolled_back: bool = sqlx::query_scalar(
            "SELECT accounting_currency IS NULL
                AND to_regclass('future.general_ledger') IS NULL
                AND to_regclass('future.accounts') IS NULL
             FROM schemas WHERE name = 'future'",
        ).fetch_one(&pool).await.unwrap();
        assert!(rolled_back);
        table.accounting_currency = "EUR".into();
        crate::table_definition::post_table_definition(&db, table).await.unwrap();
        let installed: bool = sqlx::query_scalar(
            "SELECT accounting_currency = 'EUR'
                AND to_regclass('future.general_ledger') IS NOT NULL
                AND to_regclass('future.ledger_accounts') IS NOT NULL
                AND to_regclass('first.general_ledger') IS NULL
                AND to_regclass('second.general_ledger') IS NULL
                AND to_regclass('global.general_ledger') IS NULL
             FROM schemas WHERE name = 'future'",
        ).fetch_one(&pool).await.unwrap();
        assert!(installed);
        let tables: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, table_name FROM table_definitions ORDER BY id",
        ).fetch_all(&pool).await.unwrap();
        crate::db::migrate(&pool).await.unwrap();
        let retained: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, table_name FROM table_definitions ORDER BY id",
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(retained, tables);
    }

    #[sqlx::test(migrations = false)]
    async fn accounting_definition_conflict_rolls_back_provisioning(pool: sqlx::PgPool) {
        setup(&pool).await;
        sqlx::query("CREATE SCHEMA first").execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO table_definitions (id, schema_id, table_name, table_kind, columns, indexes, deleted) VALUES (10, 2, 'ledger_accounts', 'system', '[]', '[]', TRUE)")
            .execute(&pool).await.unwrap();
        let db = DatabaseContext::new(pool.clone());
        set_configuration(&db, request("first", &["accounting"])).await.unwrap();
        let error = crate::table_definition::post_table_definition(&db,
            common::proto::komp_ac::table_definition::PostTableDefinitionRequest {
                profile_name: "first".into(), table_name: "accounts".into(), accounting_currency: "EUR".into(),
                columns: vec![common::proto::komp_ac::table_definition::ColumnDefinition {
                    name: "code".into(), field_type: "ACCOUNT".into(), ..Default::default()
                }],
                row_display_columns: vec!["code".into()], ..Default::default()
            },
        ).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(for_profile(&pool, "first").await.unwrap().ids(), ["accounting"]);
        let state: bool = sqlx::query_scalar(
            "SELECT accounting_currency IS NULL
                AND to_regclass('first.general_ledger') IS NULL
                AND to_regclass('first.accounts') IS NULL
                AND to_regclass('public._sqlx_migrations_accounting') IS NOT NULL
             FROM schemas WHERE name = 'first'",
        ).fetch_one(&pool).await.unwrap();
        assert!(state);
    }


    #[sqlx::test(migrations = false)]
    async fn conversion_columns_follow_module_selection_without_changing_stored_rows(pool: sqlx::PgPool) {
        use common::proto::komp_ac::table_definition::{ColumnDefinition, GeneratedColumnAlias, PostTableDefinitionRequest};
        use common::proto::komp_ac::table_structure::{GetTableImportDescriptorRequest, GetTableStructureRequest};
        use common::proto::komp_ac::tables_data::{
            ArchiveTableDataRequest, GetTableDataRequest, GetTableDataVersionRequest,
            PostTableDataRequest, PutTableDataRequest,
        };
        use std::collections::HashMap;
        let text = |value: &str| prost_types::Value {
            kind: Some(prost_types::value::Kind::StringValue(value.into())),
        };
        setup(&pool).await;
        let db = DatabaseContext::new(pool.clone());
        set_configuration(&db, request("books", &["accounting"])).await.unwrap();
        crate::table_definition::post_table_definition(&db, PostTableDefinitionRequest {
            profile_name: "books".into(), table_name: "accounts".into(), accounting_currency: "EUR".into(),
            columns: vec![
                ColumnDefinition { name: "code".into(), field_type: "ACCOUNT".into(), ..Default::default() },
                ColumnDefinition { name: "note".into(), field_type: "TEXT".into(), ..Default::default() },
                ColumnDefinition { name: "original_amount".into(), field_type: "TEXT".into(), ..Default::default() },
            ],
            generated_aliases: vec![GeneratedColumnAlias {
                generated_name: "Account currency".into(), alias: "Denomination".into(),
            }],
            row_display_columns: vec!["code".into(), "Denomination".into(), "note".into()],
            ..Default::default()
        }).await.unwrap();
        crate::table_definition::post_table_definition(&db, PostTableDefinitionRequest {
            profile_name: "books".into(), table_name: "links".into(),
            columns: vec![ColumnDefinition {
                name: "entry".into(), field_type: "LINK(accounts)".into(), ..Default::default()
            }],
            row_display_columns: vec!["entry".into()], ..Default::default()
        }).await.unwrap();
        let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
        let inserted = crate::tables_data::post_table_data(&db, PostTableDataRequest {
            profile_name: "books".into(), table_name: "accounts".into(),
            data: HashMap::from([
                ("code".into(), text("311")), ("note".into(), text("before")),
                ("original_amount".into(), text("ordinary text")),
            ]),
        }, &indexer).await.unwrap();
        let linked = crate::tables_data::post_table_data(&db, PostTableDataRequest {
            profile_name: "books".into(), table_name: "links".into(),
            data: HashMap::from([("entry".into(), text(&inserted.inserted_id.to_string()))]),
        }, &indexer).await.unwrap();
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool).await.unwrap();
        let archived = crate::tables_data::archive_table_data(&db, ArchiveTableDataRequest {
            profile_name: "books".into(), table_name: "accounts".into(), id: inserted.inserted_id,
            expected_revision: inserted.row_revision,
        }, actor).await.unwrap();
        crate::tables_data::put_table_data(&db, PutTableDataRequest {
            profile_name: "books".into(), table_name: "accounts".into(), id: inserted.inserted_id,
            data: HashMap::from([("note".into(), text("after"))]), expected_revision: archived.row_revision,
        }, &indexer).await.unwrap();
        let stored: serde_json::Value = sqlx::query_scalar("SELECT to_jsonb(stored_row) FROM books.accounts stored_row WHERE id = $1")
            .bind(inserted.inserted_id).fetch_one(&pool).await.unwrap();
        let columns: Vec<(i64, String)> = sqlx::query_as(
            "SELECT column_definition.id, column_definition.physical_name
             FROM table_definition_columns column_definition
             JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = 'books' ORDER BY column_definition.id",
        ).fetch_all(&pool).await.unwrap();
        for enabled in [false, true, false, true] {
            let modules = if enabled { vec!["accounting", "exchange_rates"] } else { vec!["accounting"] };
            set_configuration(&db, request("books", &modules)).await.unwrap();
            let structure = crate::table_structure::get_table_structure(&pool, GetTableStructureRequest {
                profile_name: "books".into(), table_names: vec!["accounts".into(), "journal_lines".into(), "general_ledger".into()],
            }).await.unwrap();
            assert_eq!(structure.table_structures["accounts"].columns.iter().any(|column| column.name == "Denomination"), enabled);
            assert!(structure.table_structures["accounts"].columns.iter().any(|column| column.name == "original_amount"));
            assert_eq!(structure.table_structures["journal_lines"].columns.iter().any(|column| column.name == "original_amount"), enabled);
            assert!(structure.table_structures["journal_lines"].columns.iter().any(|column| column.name == "amount"));
            assert!(structure.table_structures["general_ledger"].columns.iter().any(|column| column.name == "currency"));
            let descriptor = crate::table_structure::get_table_import_descriptor(&pool, GetTableImportDescriptorRequest {
                profile_name: "books".into(), table_name: "accounts".into(),
            }).await.unwrap();
            assert_eq!(descriptor.fields.iter().any(|column| column.name == "Denomination"), enabled);
            let links_descriptor = crate::table_structure::get_table_import_descriptor(&pool, GetTableImportDescriptorRequest {
                profile_name: "books".into(), table_name: "links".into(),
            }).await.unwrap();
            let entry = links_descriptor.fields.iter().find(|column| column.name == "entry").unwrap();
            assert_eq!(entry.link.as_ref().unwrap().target_row_display_columns.contains(&"Denomination".into()), enabled);
            let current = crate::tables_data::get_table_data(&db, GetTableDataRequest {
                profile_name: "books".into(), table_name: "accounts".into(), id: inserted.inserted_id,
            }).await.unwrap();
            let saved = crate::tables_data::operations::get_table_data::get_table_data_version_for_timezone(&db,
                GetTableDataVersionRequest {
                    profile_name: "books".into(), table_name: "accounts".into(),
                    id: inserted.inserted_id, version: archived.archived_version,
                }, "UTC",
            ).await.unwrap();
            for row in [&current, &saved] {
                assert_eq!(row.data.contains_key("Denomination"), enabled);
                assert_eq!(row.row_display_columns.contains(&"Denomination".into()), enabled);
                assert_eq!(row.row_display_columns.len(), row.row_display_values.len());
                assert_eq!(row.data["original_amount"], "ordinary text");
                if enabled { assert_eq!(row.data["Denomination"], "EUR"); }
            }
            assert_eq!(current.data["note"], "after");
            assert_eq!(saved.data["note"], "before");
            let row = crate::tables_data::get_table_data(&db, GetTableDataRequest {
                profile_name: "books".into(), table_name: "links".into(), id: linked.inserted_id,
            }).await.unwrap();
            let link = &row.resolved_links["entry"];
            assert_eq!(link.saved.as_ref().unwrap().data.contains_key("Denomination"), enabled);
            assert_eq!(link.newer.as_ref().unwrap().data.contains_key("Denomination"), enabled);
        }
        let retained: serde_json::Value = sqlx::query_scalar("SELECT to_jsonb(stored_row) FROM books.accounts stored_row WHERE id = $1")
            .bind(inserted.inserted_id).fetch_one(&pool).await.unwrap();
        assert_eq!(retained, stored);
        let column_ids: Vec<i64> = columns.iter().map(|(id, _)| *id).collect();
        let retained_columns: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, physical_name FROM table_definition_columns WHERE id = ANY($1) ORDER BY id",
        ).bind(&column_ids).fetch_all(&pool).await.unwrap();
        assert_eq!(retained_columns, columns);
    }

}

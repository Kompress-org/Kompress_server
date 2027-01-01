use crate::db::{self, DatabaseConfig, DatabaseMode, MIGRATOR};
use common::proto::kompress::backup::{self as api, DatabaseInfo, DatabaseState, ListDatabasesResponse};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use tonic::Status;

pub fn validate_database_name(name: &str) -> Result<&str, Status> {
    let name = name.trim();
    if !db::is_valid_managed_database_name(name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-985181d6ef40",
        ));
    }
    Ok(name)
}

pub async fn list_databases(
    current_pool: &PgPool,
    config: &DatabaseConfig,
    mode: DatabaseMode,
) -> Result<ListDatabasesResponse, Status> {
    let names = sqlx::query_scalar::<_, String>(
        r#"SELECT datname
           FROM pg_database
           WHERE datallowconn
             AND NOT datistemplate
             AND datname NOT IN ('postgres', 'template0', 'template1')
             AND datdba = (SELECT oid FROM pg_roles WHERE rolname = session_user)
           ORDER BY datname"#,
    )
    .fetch_all(current_pool)
    .await
    .map_err(crate::error::internal)?;
    let names = names
        .into_iter()
        .filter(|name| *name != crate::data_db::name());

    let mut databases = Vec::new();
    for name in names {
        let active = name == config.database_name;
        let candidate_config = config.for_database(name.clone());
        let info = match db::create_pool(&candidate_config).await {
            Ok(pool) => {
                let inspected = inspect_database(&pool, name, active).await;
                pool.close().await;
                inspected.unwrap_or_else(|error| {
                    unavailable_database(candidate_config.database_name, active, error.message())
                })
            }
            Err(error) => unavailable_database(name, active, &error.to_string()),
        };
        databases.push(info);
    }

    Ok(ListDatabasesResponse {
        mode: api::DatabaseMode::from(mode) as i32,
        databases,
    })
}

pub async fn create_database(
    current_pool: &PgPool,
    config: &DatabaseConfig,
    name: &str,
) -> Result<DatabaseInfo, Status> {
    let name = validate_database_name(name)?;
    let exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)",
    )
    .bind(name)
    .fetch_one(current_pool)
    .await
    .map_err(crate::error::internal)?;
    if exists {
        return Err(crate::i18n::status_args(
            tonic::Code::AlreadyExists,
            "server-template-19ad2229f4a4",
            &[("v0", format!("{}", name))],
        ));
    }

    let statement = format!("CREATE DATABASE \"{name}\"");
    // The identifier is restricted by validate_database_name before it reaches
    // this statement; PostgreSQL does not allow CREATE DATABASE bind parameters.
    sqlx::query(sqlx::AssertSqlSafe(statement))
        .execute(current_pool)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to create database '{name}': {error}"))
        })?;

    ensure_owned_by_current_user(current_pool, name).await?;
    inspect_named_database(config, name, false).await
}

pub async fn run_migrations(
    current_pool: &PgPool,
    config: &DatabaseConfig,
    name: &str,
) -> Result<DatabaseInfo, Status> {
    let name = validate_database_name(name)?;
    ensure_owned_by_current_user(current_pool, name).await?;
    if name == config.database_name {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-2e339a969616",
            &[("v0", format!("{}", name))],
        ));
    }
    let candidate_config = config.for_database(name.to_string());
    let pool = db::create_pool(&candidate_config).await.map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-33452c37f15e",
            &[
                ("v0", format!("{}", name)),
                ("detail1", format!("{}", error)),
            ],
        )
    })?;
    let before = inspect_database(&pool, name.to_string(), name == config.database_name).await?;
    if !before.application_database
        && before.applied_migrations == 0
        && database_has_application_objects(&pool).await?
    {
        pool.close().await;
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-883ff2f9add9",
            &[("v0", format!("{}", name))],
        ));
    }
    if before.migration_dirty {
        pool.close().await;
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-73ef7abeccd1",
            &[("v0", format!("{}", name))],
        ));
    }

    MIGRATOR.run(&pool).await.map_err(|error| {
        crate::error::internal(format!("SQLx migrations failed for '{name}': {error}"))
    })?;
    let result = inspect_database(&pool, name.to_string(), name == config.database_name).await;
    pool.close().await;
    result
}

pub async fn validate_restore_target(
    current_pool: &PgPool,
    config: &DatabaseConfig,
    name: &str,
) -> Result<DatabaseConfig, Status> {
    let name = validate_database_name(name)?;
    ensure_owned_by_current_user(current_pool, name).await?;
    if name == config.database_name {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-d8a3b8671519",
            &[("v0", format!("{}", name))],
        ));
    }

    let candidate = config.for_database(name.to_string());
    let pool = db::create_pool(&candidate).await.map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-33452c37f15e",
            &[
                ("v0", format!("{}", name)),
                ("detail1", format!("{}", error)),
            ],
        )
    })?;
    let inspected = inspect_database(&pool, name.to_string(), false).await;
    pool.close().await;
    let info = inspected?;
    if !info.empty {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-fbdeb571794d",
            &[("v0", format!("{}", name))],
        ));
    }
    Ok(candidate)
}

pub(crate) async fn inspect_named_database(
    config: &DatabaseConfig,
    name: &str,
    active: bool,
) -> Result<DatabaseInfo, Status> {
    let pool = db::create_pool(&config.for_database(name.to_string()))
        .await
        .map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-33452c37f15e",
                &[
                    ("v0", format!("{}", name)),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;
    let result = inspect_database(&pool, name.to_string(), active).await;
    pool.close().await;
    result
}

pub(crate) async fn ensure_owned_by_current_user(pool: &PgPool, name: &str) -> Result<(), Status> {
    let owned = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM pg_database
               WHERE datname = $1
                 AND datdba = (SELECT oid FROM pg_roles WHERE rolname = session_user)
           )"#,
    )
    .bind(name)
    .fetch_one(pool)
    .await
    .map_err(crate::error::internal)?;
    if !owned {
        return Err(crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-bef1f2c922d9",
            &[("v0", format!("{}", name))],
        ));
    }
    Ok(())
}

async fn inspect_database(
    pool: &PgPool,
    name: String,
    active: bool,
) -> Result<DatabaseInfo, Status> {
    let size_bytes =
        sqlx::query_scalar::<_, i64>("SELECT pg_database_size(current_database())::BIGINT")
            .fetch_one(pool)
            .await
            .map_err(crate::error::internal)?;
    let migration_table =
        sqlx::query_scalar::<_, bool>("SELECT to_regclass('public._sqlx_migrations') IS NOT NULL")
            .fetch_one(pool)
            .await
            .map_err(crate::error::internal)?;
    let known: HashMap<i64, &[u8]> = MIGRATOR
        .iter()
        .map(|migration| (migration.version, migration.checksum.as_ref()))
        .collect();
    let (applied_migrations, pending_migrations, migration_history_dirty) = if migration_table {
        let rows =
            sqlx::query("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")
                .fetch_all(pool)
                .await
                .map_err(crate::error::internal)?;
        let applied: HashSet<i64> = rows
            .iter()
            .filter(|row| row.get::<bool, _>("success"))
            .map(|row| row.get::<i64, _>("version"))
            .collect();
        let dirty = rows.iter().any(|row| {
            let version = row.get::<i64, _>("version");
            let checksum = row.get::<Vec<u8>, _>("checksum");
            !row.get::<bool, _>("success")
                || known.get(&version).map_or(true, |known_checksum| {
                    *known_checksum != checksum.as_slice()
                })
        });
        (
            i32::try_from(applied.len()).unwrap_or(i32::MAX),
            i32::try_from(
                known
                    .keys()
                    .filter(|version| !applied.contains(version))
                    .count(),
            )
            .unwrap_or(i32::MAX),
            dirty,
        )
    } else {
        (0, i32::try_from(known.len()).unwrap_or(i32::MAX), false)
    };
    let application_database = migration_table
        && sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('public.users') IS NOT NULL AND to_regclass('public.table_definitions') IS NOT NULL",
        )
        .fetch_one(pool)
        .await
        .map_err(crate::error::internal)?;
    let has_objects = database_has_objects(pool).await?;
    let unmanaged_objects = !application_database
        && applied_migrations == 0
        && database_has_application_objects(pool).await?;
    let incomplete_application_schema =
        !application_database && applied_migrations > 0 && pending_migrations == 0;
    let migration_dirty =
        migration_history_dirty || unmanaged_objects || incomplete_application_schema;
    let state = if unmanaged_objects {
        DatabaseState::UnmanagedObjects
    } else if incomplete_application_schema {
        DatabaseState::TablesMissing
    } else if migration_history_dirty {
        DatabaseState::MigrationHistoryInconsistent
    } else if !has_objects {
        DatabaseState::Empty
    } else if pending_migrations > 0 {
        DatabaseState::MigrationsPending
    } else if application_database {
        DatabaseState::Ready
    } else {
        DatabaseState::Empty
    };

    Ok(DatabaseInfo {
        database_name: name,
        active,
        connectable: true,
        size_bytes,
        applied_migrations,
        pending_migrations,
        migration_dirty,
        application_database,
        state: state as i32,
        empty: !has_objects,
        error: String::new(),
    })
}

async fn database_has_objects(pool: &PgPool) -> Result<bool, Status> {
    sqlx::query_scalar(
        r#"SELECT EXISTS (
               SELECT 1
               FROM pg_catalog.pg_class object
               JOIN pg_catalog.pg_namespace namespace ON namespace.oid = object.relnamespace
               WHERE namespace.nspname NOT IN ('pg_catalog', 'information_schema')
                 AND namespace.nspname NOT LIKE 'pg_toast%'
                 AND object.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
           )"#,
    )
    .fetch_one(pool)
    .await
    .map_err(crate::error::internal)
}

async fn database_has_application_objects(pool: &PgPool) -> Result<bool, Status> {
    sqlx::query_scalar(
        r#"SELECT EXISTS (
               SELECT 1
               FROM pg_catalog.pg_class object
               JOIN pg_catalog.pg_namespace namespace ON namespace.oid = object.relnamespace
               WHERE namespace.nspname NOT IN ('pg_catalog', 'information_schema')
                 AND namespace.nspname NOT LIKE 'pg_toast%'
                 AND object.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
                 AND NOT (namespace.nspname = 'public' AND object.relname = '_sqlx_migrations')
           )"#,
    )
    .fetch_one(pool)
    .await
    .map_err(crate::error::internal)
}

fn unavailable_database(name: String, active: bool, error: &str) -> DatabaseInfo {
    DatabaseInfo {
        database_name: name,
        active,
        connectable: false,
        size_bytes: 0,
        applied_migrations: 0,
        pending_migrations: 0,
        migration_dirty: false,
        application_database: false,
        state: DatabaseState::Unavailable as i32,
        empty: false,
        error: error.to_string(),
    }
}

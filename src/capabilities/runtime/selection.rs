use sqlx::{PgConnection, PgExecutor, PgPool};
use tonic::Status;

use super::{CapabilityRegistry, registry};

pub(in crate::capabilities) const SELECTION_LOCK: i64 = 20_260_907_001;

/// Keeps the module selection as it is until the transaction ends. A setup of
/// tables has the lock for all of its work, so only a serializable transaction
/// waits for it, see `tables_data::write_transaction`. That is one that saves rows,
/// and a few that only look at what a save would do, such as the preview of a copy
/// or the review of connected tables. Everything else goes on with the selection
/// committed last.
pub(super) async fn hold_selection(connection: &mut PgConnection) -> Result<(), Status> {
    let settled: bool = sqlx::query_scalar(
        "SELECT CASE WHEN pg_try_advisory_xact_lock_shared($1) THEN TRUE
                     ELSE current_setting('transaction_isolation') <> 'serializable' END",
    )
    .bind(SELECTION_LOCK)
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock module selection: {error}")))?;
    if settled { Ok(()) } else { wait_for_selection(connection).await }
}

/// For a setting that must not stay behind in a module just being switched off,
/// saved in a transaction that is not serializable.
pub(crate) async fn wait_for_selection(connection: &mut PgConnection) -> Result<(), Status> {
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
        .bind(SELECTION_LOCK)
        .execute(connection)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock module selection: {error}")))?;
    Ok(())
}

pub(crate) async fn for_profile_on(
    connection: &mut PgConnection,
    profile_name: &str,
) -> Result<CapabilityRegistry, Status> {
    hold_selection(connection).await?;
    read_profile(connection, profile_name).await
}

async fn read_profile(
    executor: impl PgExecutor<'_>,
    profile_name: &str,
) -> Result<CapabilityRegistry, Status> {
    let ids = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(
            ARRAY_AGG(DISTINCT selection.module_id ORDER BY selection.module_id)
                FILTER (WHERE selection.module_id IS NOT NULL),
            ARRAY[]::TEXT[]
        ) AS "module_ids!"
        FROM profile_modules selection
        WHERE selection.scope_name = $1
        "#,
        profile_name,
    )
    .fetch_one(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load profile modules: {error}")))?;
    registry().selected(&ids)
}

pub(crate) async fn for_profile(
    pool: &PgPool,
    profile_name: &str,
) -> Result<CapabilityRegistry, Status> {
    read_profile(pool, profile_name).await
}

/// [`for_profile`] for many profiles at once, in the order given.
pub(crate) async fn for_profiles(
    pool: &PgPool,
    profile_names: &[&str],
) -> Result<Vec<CapabilityRegistry>, Status> {
    let rows = sqlx::query!(
        r#"
        SELECT selection.scope_name,
               ARRAY_AGG(DISTINCT selection.module_id ORDER BY selection.module_id) AS "module_ids!"
        FROM profile_modules selection
        WHERE selection.scope_name = ANY($1::TEXT[]) AND selection.module_id IS NOT NULL
        GROUP BY selection.scope_name
        "#,
        profile_names as _,
    )
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load profile modules: {error}")))?;
    let ids_by_profile = rows.into_iter().map(|row| (row.scope_name, row.module_ids))
        .collect::<std::collections::HashMap<_, _>>();
    profile_names
        .iter()
        .map(|profile_name| {
            registry().selected(
                ids_by_profile
                    .get(*profile_name)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]),
            )
        })
        .collect()
}

pub(crate) async fn for_schema_on(
    connection: &mut PgConnection,
    schema_id: i64,
) -> Result<CapabilityRegistry, Status> {
    hold_selection(connection).await?;
    read_schema(connection, schema_id).await
}

async fn read_schema(
    executor: impl PgExecutor<'_>,
    schema_id: i64,
) -> Result<CapabilityRegistry, Status> {
    let ids = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(
            ARRAY_AGG(DISTINCT selection.module_id ORDER BY selection.module_id)
                FILTER (WHERE selection.module_id IS NOT NULL),
            ARRAY[]::TEXT[]
        ) AS "module_ids!"
        FROM schemas scope
        LEFT JOIN profile_modules selection
            ON selection.scope_name = scope.name
        WHERE scope.id = $1
        GROUP BY scope.name
        "#,
        schema_id,
    )
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load schema modules: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-999930725d06"))?;
    registry().selected(&ids)
}

pub(crate) async fn for_schema(
    pool: &PgPool,
    schema_id: i64,
) -> Result<CapabilityRegistry, Status> {
    read_schema(pool, schema_id).await
}

pub(crate) async fn for_table_on(
    connection: &mut PgConnection,
    table_definition_id: i64,
) -> Result<CapabilityRegistry, Status> {
    hold_selection(connection).await?;
    read_table(connection, table_definition_id).await
}

async fn read_table(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<CapabilityRegistry, Status> {
    let ids = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(
            ARRAY_AGG(DISTINCT selection.module_id ORDER BY selection.module_id)
                FILTER (WHERE selection.module_id IS NOT NULL),
            ARRAY[]::TEXT[]
        ) AS "module_ids!"
        FROM table_definitions definition
        JOIN schemas scope
            ON scope.id = definition.schema_id
        LEFT JOIN profile_modules selection
            ON selection.scope_name = scope.name
        WHERE definition.id = $1
        GROUP BY scope.name
        "#,
        table_definition_id,
    )
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load table modules: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    registry().selected(&ids)
}

pub(crate) async fn for_table(
    pool: &PgPool,
    table_definition_id: i64,
) -> Result<CapabilityRegistry, Status> {
    read_table(pool, table_definition_id).await
}

pub(crate) async fn require_enabled_on(
    connection: &mut PgConnection,
    profile_name: &str,
    module: &str,
) -> Result<(), Status> {
    if !for_profile_on(connection, profile_name)
        .await?
        .contains(module)
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-6510a59da499",
            &[
                ("v0", format!("{}", module)),
                ("v1", format!("{}", profile_name)),
            ],
        ));
    }
    Ok(())
}

pub(crate) async fn require_enabled(
    pool: &PgPool,
    profile_name: &str,
    module: &str,
) -> Result<(), Status> {
    if !for_profile(pool, profile_name).await?.contains(module) {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-6510a59da499",
            &[
                ("v0", format!("{}", module)),
                ("v1", format!("{}", profile_name)),
            ],
        ));
    }
    Ok(())
}

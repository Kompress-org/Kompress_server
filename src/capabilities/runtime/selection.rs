use sqlx::{PgConnection, PgPool};
use tonic::Status;

use super::{CapabilityRegistry, registry};

pub(in crate::capabilities) const SELECTION_LOCK: i64 = 20_260_907_001;

pub(crate) async fn for_profile_on(
    connection: &mut PgConnection,
    profile_name: &str,
) -> Result<CapabilityRegistry, Status> {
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
        WHERE selection.scope_name = $1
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
) -> Result<CapabilityRegistry, Status> {
    let mut tx = pool.begin().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to start module selection transaction: {error}"
        ))
    })?;
    let selected = for_profile_on(&mut tx, profile_name).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to finish module selection transaction: {error}"
        ))
    })?;
    Ok(selected)
}

/// [`for_profile`] for many profiles in one transaction, in the order given.
pub(crate) async fn for_profiles(
    pool: &PgPool,
    profile_names: &[&str],
) -> Result<Vec<CapabilityRegistry>, Status> {
    let mut tx = pool.begin().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to start module selection transaction: {error}"
        ))
    })?;
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
        .bind(SELECTION_LOCK)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock module selection: {error}"))
        })?;
    let rows = sqlx::query_as::<_, (String, Vec<String>)>(
        r#"
        SELECT selection.scope_name,
               ARRAY_AGG(DISTINCT selection.module_id ORDER BY selection.module_id)
        FROM profile_modules selection
        WHERE selection.scope_name = ANY($1) AND selection.module_id IS NOT NULL
        GROUP BY selection.scope_name
        "#,
    )
    .bind(profile_names)
    .fetch_all(&mut *tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load profile modules: {error}")))?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to finish module selection transaction: {error}"
        ))
    })?;
    let ids_by_profile = rows.into_iter().collect::<std::collections::HashMap<_, _>>();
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
            ON selection.scope_name = scope.name
        WHERE scope.id = $1
        GROUP BY scope.name
        "#,
    )
    .bind(schema_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load schema modules: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-999930725d06"))?;
    registry().selected(&ids)
}

pub(crate) async fn for_schema(
    pool: &PgPool,
    schema_id: i64,
) -> Result<CapabilityRegistry, Status> {
    let mut tx = pool.begin().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to start module selection transaction: {error}"
        ))
    })?;
    let selected = for_schema_on(&mut tx, schema_id).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to finish module selection transaction: {error}"
        ))
    })?;
    Ok(selected)
}

pub(crate) async fn for_table_on(
    connection: &mut PgConnection,
    table_definition_id: i64,
) -> Result<CapabilityRegistry, Status> {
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
            ON selection.scope_name = scope.name
        WHERE definition.id = $1
        GROUP BY scope.name
        "#,
    )
    .bind(table_definition_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load table modules: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    registry().selected(&ids)
}

pub(crate) async fn for_table(
    pool: &PgPool,
    table_definition_id: i64,
) -> Result<CapabilityRegistry, Status> {
    let mut tx = pool.begin().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to start module selection transaction: {error}"
        ))
    })?;
    let selected = for_table_on(&mut tx, table_definition_id).await?;
    tx.commit().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to finish module selection transaction: {error}"
        ))
    })?;
    Ok(selected)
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

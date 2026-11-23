//! The static `profile_modules` table: which modules each scope selected.

use sqlx::PgExecutor;

/// Whether any scope selected the module.
pub async fn any_profile_selects(
    executor: impl PgExecutor<'_>,
    module_id: &str,
) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM profile_modules WHERE module_id = $1) AS "exists!""#,
        module_id,
    )
    .fetch_one(executor)
    .await
}

/// Whether the scope selected at least one of the modules.
pub async fn profile_selects_any(
    executor: impl PgExecutor<'_>,
    scope_name: &str,
    module_ids: &[&str],
) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = $1 AND module_id = ANY($2::text[])) AS "exists!""#,
        scope_name,
        module_ids as &[&str],
    )
    .fetch_one(executor)
    .await
}

/// The scope's selected modules, in id order.
pub async fn module_ids(
    executor: impl PgExecutor<'_>,
    scope_name: &str,
) -> sqlx::Result<Vec<String>> {
    sqlx::query_scalar!(
        "SELECT module_id FROM profile_modules WHERE scope_name = $1 ORDER BY module_id",
        scope_name,
    )
    .fetch_all(executor)
    .await
}

pub async fn clear_scope(executor: impl PgExecutor<'_>, scope_name: &str) -> sqlx::Result<()> {
    sqlx::query!(
        "DELETE FROM profile_modules WHERE scope_name = $1",
        scope_name,
    )
    .execute(executor)
    .await?;
    Ok(())
}

/// Fails when the scope already selected the module.
pub async fn insert(
    executor: impl PgExecutor<'_>,
    scope_name: &str,
    module_id: &str,
) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO profile_modules (scope_name, module_id) VALUES ($1, $2)",
        scope_name,
        module_id,
    )
    .execute(executor)
    .await?;
    Ok(())
}

/// Keeps an existing selection of the module.
pub async fn insert_if_missing(
    executor: impl PgExecutor<'_>,
    scope_name: &str,
    module_id: &str,
) -> sqlx::Result<()> {
    sqlx::query!(
        "INSERT INTO profile_modules (scope_name, module_id) VALUES ($1, $2)
         ON CONFLICT (scope_name, module_id) DO NOTHING",
        scope_name,
        module_id,
    )
    .execute(executor)
    .await?;
    Ok(())
}

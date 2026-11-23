//! The static `schemas` table: one row per profile, plus the global profile.

use sqlx::PgExecutor;

/// The profile that owns global tables.
pub const GLOBAL_SCHEMA_NAME: &str = "global";

#[derive(Clone, Debug, sqlx::FromRow)]
pub struct ProfileRef {
    pub id: i64,
    pub name: String,
}

pub async fn id_by_name(executor: impl PgExecutor<'_>, name: &str) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(name)
        .fetch_optional(executor)
        .await
}

/// Locks the profile row for the rest of the transaction.
pub async fn id_by_name_for_update(
    executor: impl PgExecutor<'_>,
    name: &str,
) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1 FOR UPDATE")
        .bind(name)
        .fetch_optional(executor)
        .await
}

pub async fn name_by_id(executor: impl PgExecutor<'_>, id: i64) -> sqlx::Result<Option<String>> {
    sqlx::query_scalar::<_, String>("SELECT name FROM schemas WHERE id = $1")
        .bind(id)
        .fetch_optional(executor)
        .await
}

pub async fn exists_by_name(executor: impl PgExecutor<'_>, name: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1)")
        .bind(name)
        .fetch_one(executor)
        .await
}

/// `None` when the profile does not exist; `Some(None)` when it exists but
/// has no accounting currency yet.
pub async fn accounting_currency_by_id(
    executor: impl PgExecutor<'_>,
    id: i64,
) -> sqlx::Result<Option<Option<String>>> {
    sqlx::query_scalar::<_, Option<String>>("SELECT accounting_currency FROM schemas WHERE id = $1")
        .bind(id)
        .fetch_optional(executor)
        .await
}

/// `None` when the profile does not exist; `Some(None)` when it exists but
/// has no accounting currency yet.
pub async fn accounting_currency_by_name(
    executor: impl PgExecutor<'_>,
    name: &str,
) -> sqlx::Result<Option<Option<String>>> {
    sqlx::query_scalar::<_, Option<String>>(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
    )
    .bind(name)
    .fetch_optional(executor)
    .await
}

/// Every profile except the global one, by name.
pub async fn data_profiles(executor: impl PgExecutor<'_>) -> sqlx::Result<Vec<ProfileRef>> {
    sqlx::query_as::<_, ProfileRef>("SELECT id, name FROM schemas WHERE name <> $1 ORDER BY name")
        .bind(GLOBAL_SCHEMA_NAME)
        .fetch_all(executor)
        .await
}

/// The names of every profile except the global one, in name order.
pub async fn data_profile_names(executor: impl PgExecutor<'_>) -> sqlx::Result<Vec<String>> {
    sqlx::query_scalar::<_, String>("SELECT name FROM schemas WHERE name <> $1 ORDER BY name")
        .bind(GLOBAL_SCHEMA_NAME)
        .fetch_all(executor)
        .await
}

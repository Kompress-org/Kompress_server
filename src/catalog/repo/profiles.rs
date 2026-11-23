//! The static `schemas` table: one row per profile, plus the global profile.

use sqlx::PgExecutor;

/// The profile that owns global tables.
pub const GLOBAL_SCHEMA_NAME: &str = "global";

#[derive(Clone, Debug)]
pub struct ProfileRef {
    pub id: i64,
    pub name: String,
}

pub async fn id_by_name(executor: impl PgExecutor<'_>, name: &str) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar!("SELECT id FROM schemas WHERE name = $1", name)
        .fetch_optional(executor)
        .await
}

/// Locks the profile row for the rest of the transaction.
pub async fn id_by_name_for_update(
    executor: impl PgExecutor<'_>,
    name: &str,
) -> sqlx::Result<Option<i64>> {
    sqlx::query_scalar!("SELECT id FROM schemas WHERE name = $1 FOR UPDATE", name)
        .fetch_optional(executor)
        .await
}

pub async fn name_by_id(executor: impl PgExecutor<'_>, id: i64) -> sqlx::Result<Option<String>> {
    sqlx::query_scalar!("SELECT name FROM schemas WHERE id = $1", id)
        .fetch_optional(executor)
        .await
}

pub async fn exists_by_name(executor: impl PgExecutor<'_>, name: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM schemas WHERE name = $1) AS "exists!""#,
        name,
    )
    .fetch_one(executor)
    .await
}

/// `None` when the profile does not exist; `Some(None)` when it exists but
/// has no accounting currency yet.
pub async fn accounting_currency_by_id(
    executor: impl PgExecutor<'_>,
    id: i64,
) -> sqlx::Result<Option<Option<String>>> {
    sqlx::query_scalar!("SELECT accounting_currency FROM schemas WHERE id = $1", id)
        .fetch_optional(executor)
        .await
}

/// `None` when the profile does not exist; `Some(None)` when it exists but
/// has no accounting currency yet.
pub async fn accounting_currency_by_name(
    executor: impl PgExecutor<'_>,
    name: &str,
) -> sqlx::Result<Option<Option<String>>> {
    sqlx::query_scalar!(
        "SELECT accounting_currency FROM schemas WHERE name = $1",
        name,
    )
    .fetch_optional(executor)
    .await
}

/// Every profile except the global one, by name.
pub async fn data_profiles(executor: impl PgExecutor<'_>) -> sqlx::Result<Vec<ProfileRef>> {
    sqlx::query_as!(
        ProfileRef,
        "SELECT id, name FROM schemas WHERE name <> $1 ORDER BY name",
        GLOBAL_SCHEMA_NAME,
    )
    .fetch_all(executor)
    .await
}

/// The names of every profile except the global one, in name order.
pub async fn data_profile_names(executor: impl PgExecutor<'_>) -> sqlx::Result<Vec<String>> {
    sqlx::query_scalar!(
        "SELECT name FROM schemas WHERE name <> $1 ORDER BY name",
        GLOBAL_SCHEMA_NAME,
    )
    .fetch_all(executor)
    .await
}

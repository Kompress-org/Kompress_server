//! The static `table_storage_bindings` table: the storage and defaults a
//! module declared for a table it owns.

use sqlx::PgExecutor;

#[derive(Clone, Debug, sqlx::FromRow)]
pub struct StorageRow {
    pub table_definition_id: i64,
    pub storage: serde_json::Value,
}

/// The declared storage of each listed table that has one, undecoded.
pub async fn storage_by_tables(
    executor: impl PgExecutor<'_>,
    table_ids: &[i64],
) -> sqlx::Result<Vec<StorageRow>> {
    sqlx::query_as::<_, StorageRow>(
        "SELECT table_definition_id, storage FROM table_storage_bindings WHERE table_definition_id = ANY($1)",
    )
    .bind(table_ids)
    .fetch_all(executor)
    .await
}

/// The declared defaults, undecoded.
pub async fn defaults_by_table(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> sqlx::Result<Option<serde_json::Value>> {
    sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT defaults FROM table_storage_bindings WHERE table_definition_id = $1",
    )
    .bind(table_definition_id)
    .fetch_optional(executor)
    .await
}

/// Records the module's declaration, replacing an earlier one for the table.
pub async fn upsert(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
    owner_module: &str,
    storage: &serde_json::Value,
    defaults: &serde_json::Value,
) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO table_storage_bindings (table_definition_id, owner_module, storage, defaults) VALUES ($1, $2, $3, $4)
         ON CONFLICT (table_definition_id) DO UPDATE SET owner_module = EXCLUDED.owner_module, storage = EXCLUDED.storage, defaults = EXCLUDED.defaults",
    )
    .bind(table_definition_id)
    .bind(owner_module)
    .bind(storage)
    .bind(defaults)
    .execute(executor)
    .await?;
    Ok(())
}

use std::sync::LazyLock;

use sqlx::migrate::Migrator;
use sqlx::{Postgres, Transaction};
use tonic::Status;

static MIGRATOR: LazyLock<Migrator> = LazyLock::new(|| {
    let mut migrator = sqlx::migrate!("./migrations/modules/exchange_rates");
    migrator.dangerous_set_table_name("public._sqlx_migrations_exchange_rates");
    // The caller holds the table lock until the outer transaction finishes.
    migrator.set_locking(false);
    migrator
});

pub(super) async fn ensure(tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
    sqlx::query("LOCK TABLE table_definitions IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    MIGRATOR.run(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Exchange-rate module migration failed: {error}")))
}

pub(super) async fn installed(tx: &mut Transaction<'_, Postgres>) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT to_regclass('exchange_rate_import_batches') IS NOT NULL")
        .fetch_one(&mut **tx)
        .await
        .map_err(db)
}

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Exchange-rate module provisioning failed: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn applies_pending_migrations_and_keeps_separate_history(pool: sqlx::PgPool) {
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        let core_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE table_definitions IN SHARE ROW EXCLUSIVE MODE")
            .execute(&mut *tx).await.unwrap();
        MIGRATOR.run_to(&mut *tx, 20250301142238).await.unwrap();
        tx.commit().await.unwrap();

        let mut tx = pool.begin().await.unwrap();
        ensure(&mut tx).await.unwrap();
        ensure(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
        let versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version
            FROM public._sqlx_migrations_exchange_rates
            WHERE success
            ORDER BY version",
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(versions, MIGRATOR.iter().map(|migration| migration.version).collect::<Vec<_>>());
        let remaining_core_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(remaining_core_count, core_count);
        let installed: bool = sqlx::query_scalar("SELECT to_regclass('exchange_rate_import_batches') IS NOT NULL")
            .fetch_one(&pool).await.unwrap();
        assert!(installed);
    }

    #[sqlx::test(migrations = false)]
    async fn validates_checksums_even_when_rate_tables_exist(pool: sqlx::PgPool) {
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        ensure(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
        sqlx::query(
            "UPDATE public._sqlx_migrations_exchange_rates
            SET checksum = $1
            WHERE version = $2",
        ).bind(vec![0_u8]).bind(20250301142238_i64).execute(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let error = ensure(&mut tx).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        assert!(error.message().contains("20250301142238"));
        tx.rollback().await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn rollback_removes_module_schema_and_migration_history(pool: sqlx::PgPool) {
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        ensure(&mut tx).await.unwrap();
        tx.rollback().await.unwrap();
        let absent: bool = sqlx::query_scalar(
            "SELECT to_regclass('profile_enabled_rate_sources') IS NULL
                AND to_regclass('exchange_rate_import_batches') IS NULL
                AND to_regclass('public._sqlx_migrations_exchange_rates') IS NULL",
        ).fetch_one(&pool).await.unwrap();
        assert!(absent);
        let mut tx = pool.begin().await.unwrap();
        ensure(&mut tx).await.unwrap();
        tx.commit().await.unwrap();
    }
}

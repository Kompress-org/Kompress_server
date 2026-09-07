use sqlx::PgPool;
use sqlx::migrate::MigrateError;

pub async fn migrate_modules(pool: &PgPool, module_ids: &[String]) -> Result<(), MigrateError> {
    let selected = crate::capabilities::registry()
        .selected(module_ids)
        .map_err(|error| MigrateError::Source(Box::new(error)))?;
    for (module_id, mut migrator) in selected.migrations() {
        migrator.dangerous_set_table_name(format!("public._sqlx_migrations_{module_id}"));
        let mut connection = pool.acquire().await?;
        // Migration errors or cancellation must not leave a session lock in the pool.
        connection.close_on_drop();
        migrator.run_direct(None, &mut *connection, false).await?;
    }
    Ok(())
}

pub(super) async fn migrate_enabled(pool: &PgPool) -> Result<(), MigrateError> {
    let module_ids = sqlx::query_scalar::<_, String>(
        "SELECT DISTINCT module_id
        FROM profile_modules
        ORDER BY module_id",
    )
    .fetch_all(pool)
    .await?;
    migrate_modules(pool, &module_ids).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exchange_rates_migrator() -> sqlx::migrate::Migrator {
        let selected = crate::capabilities::registry()
            .selected(&["exchange_rates".into()])
            .unwrap();
        let (_, mut migrator) = selected.migrations().next().unwrap();
        migrator.dangerous_set_table_name("public._sqlx_migrations_exchange_rates");
        migrator
    }

    #[sqlx::test(migrations = false)]
    async fn startup_migrates_only_enabled_modules_before_bootstrap(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        let absent: bool = sqlx::query_scalar(
            "SELECT to_regclass('exchange_rate_import_batches') IS NULL
                AND to_regclass('public._sqlx_migrations_exchange_rates') IS NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(absent);

        sqlx::query("INSERT INTO schemas (id, name) VALUES (2, 'company')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO profile_modules (scope_name, module_id)
            VALUES ('company', 'exchange_rates')",
        )
        .execute(&pool)
        .await
        .unwrap();
        crate::db::migrate(&pool).await.unwrap();
        let installed: bool = sqlx::query_scalar(
            "SELECT to_regclass('exchange_rate_import_batches') IS NOT NULL
                AND to_regclass('public._sqlx_migrations_exchange_rates') IS NOT NULL
                AND to_regclass('company.currency_conversions') IS NOT NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(installed);

        sqlx::query("DELETE FROM profile_modules WHERE module_id = 'exchange_rates'")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE public._sqlx_migrations_exchange_rates
            SET checksum = $1",
        )
        .bind(vec![0_u8])
        .execute(&pool)
        .await
        .unwrap();
        crate::db::migrate(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO profile_modules (scope_name, module_id)
            VALUES ('global', 'exchange_rates')",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            crate::db::migrate(&pool).await,
            Err(MigrateError::VersionMismatch(_))
        ));
    }

    #[sqlx::test(migrations = false)]
    async fn applies_pending_migrations_and_keeps_separate_history(pool: PgPool) {
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        let core_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        let migrator = exchange_rates_migrator();
        migrator.run_to(&pool, 20250301142238).await.unwrap();
        let modules = ["exchange_rates".into()];
        tokio::try_join!(
            migrate_modules(&pool, &modules),
            migrate_modules(&pool, &modules)
        )
        .unwrap();
        let versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version
            FROM public._sqlx_migrations_exchange_rates
            WHERE success
            ORDER BY version",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            versions,
            migrator
                .iter()
                .map(|migration| migration.version)
                .collect::<Vec<_>>()
        );
        let retained_core_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(retained_core_versions, core_versions);
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('exchange_rate_import_batches') IS NOT NULL")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(installed);
    }

    #[sqlx::test(migrations = false)]
    async fn validates_checksums_without_leaving_a_session_lock(pool: PgPool) {
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        let modules = ["exchange_rates".into()];
        migrate_modules(&pool, &modules).await.unwrap();
        let migrator = exchange_rates_migrator();
        let first = migrator.iter().next().unwrap();
        sqlx::query(
            "UPDATE public._sqlx_migrations_exchange_rates
            SET checksum = $1
            WHERE version = $2",
        )
        .bind(vec![0_u8])
        .bind(first.version)
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            migrate_modules(&pool, &modules).await,
            Err(MigrateError::VersionMismatch(_))
        ));
        sqlx::query(
            "UPDATE public._sqlx_migrations_exchange_rates
            SET checksum = $1
            WHERE version = $2",
        )
        .bind(first.checksum.as_ref())
        .bind(first.version)
        .execute(&pool)
        .await
        .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            migrate_modules(&pool, &modules),
        )
        .await
        .unwrap()
        .unwrap();
    }
}

use sqlx::PgPool;
use sqlx::migrate::MigrateError;

pub async fn migrate_modules(pool: &PgPool, module_ids: &[String]) -> Result<(), MigrateError> {
    let mut requested = std::collections::HashSet::new();
    for module_id in module_ids {
        let selected = crate::capabilities::registry()
            .selected(std::slice::from_ref(module_id))
            .map_err(|error| MigrateError::Source(Box::new(error)))?;
        for (migration_id, _) in selected.migrations() {
            requested.insert(migration_id);
        }
    }
    for (module_id, mut migrator) in crate::capabilities::registry().migrations() {
        if !requested.remove(module_id) {
            continue;
        }
        migrator.dangerous_set_table_name(format!("public._sqlx_migrations_{module_id}"));
        let mut connection = pool.acquire().await?;
        // Migration errors or cancellation must not leave a session lock in the pool.
        connection.close_on_drop();
        migrator.run_direct(None, &mut *connection, false).await?;
    }
    Ok(())
}

pub(super) async fn migrate_available(pool: &PgPool) -> Result<(), MigrateError> {
    let module_ids = crate::capabilities::registry()
        .ids()
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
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
    async fn startup_migrates_available_modules_without_enabling_them(pool: PgPool) {
        crate::db::migrate(&pool).await.unwrap();
        let installed_without_activation: bool = sqlx::query_scalar(
            "SELECT to_regclass('exchange_rate_import_batches') IS NOT NULL
                AND to_regclass('document_runs') IS NOT NULL
                AND to_regclass('public._sqlx_migrations_exchange_rates') IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM profile_modules)
                AND (SELECT count(*) FROM table_storage_bindings) = 6
                AND (SELECT count(*) FROM table_definitions definition
                     JOIN schemas profile ON profile.id = definition.schema_id
                     WHERE profile.name = 'global' AND definition.is_global = TRUE
                       AND definition.table_name IN ('document_templates', 'document_template_versions')
                       AND definition.deleted = FALSE) = 2",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(installed_without_activation);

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
                AND to_regclass('public.currency_conversions') IS NOT NULL
                AND to_regclass('company.currency_conversions') IS NULL
                AND EXISTS (SELECT 1 FROM table_definitions definition JOIN schemas profile
                    ON profile.id = definition.schema_id WHERE profile.name = 'company'
                    AND definition.table_name = 'currency_conversions' AND definition.deleted = FALSE)",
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
        migrator.run_to(20250301142238, &pool).await.unwrap();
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

    #[sqlx::test(migrations = false)]
    async fn accounting_storage_is_installed_only_by_its_module(pool: PgPool) {
        crate::db::MIGRATOR.run(&pool).await.unwrap();
        let absent: bool = sqlx::query_scalar(
            "SELECT to_regclass('accounting_periods') IS NULL
                AND to_regclass('profile_account_definitions') IS NULL
                AND to_regclass('journal_line_corrections') IS NULL
                AND to_regclass('public._sqlx_migrations_accounting') IS NULL
                AND to_regprocedure('enforce_journal_entry_closed_state()') IS NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(absent);
        let db = crate::db::DatabaseContext::uncached(pool.clone());
        crate::table_definition::post_table_definition(
            &db,
            common::proto::komp_ac::table_definition::PostTableDefinitionRequest {
                profile_name: "ordinary".into(),
                table_name: "notes".into(),
                columns: vec![common::proto::komp_ac::table_definition::ColumnDefinition {
                    name: "text".into(),
                    field_type: "TEXT".into(),
                    ..Default::default()
                }],
                row_display_columns: vec!["text".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let (indexer, _receiver) = tokio::sync::mpsc::channel(8);
        crate::tables_data::post_table_data(
            &db,
            common::proto::komp_ac::tables_data::PostTableDataRequest {
                profile_name: "ordinary".into(),
                table_name: "notes".into(),
                data: std::collections::HashMap::from([(
                    "text".into(),
                    common::proto::komp_ac::common::CellValue {
                        kind: Some(common::proto::komp_ac::common::cell_value::Kind::Text(
                            "No accounting required".into(),
                        )),
                    },
                )]),
            },
            &indexer,
        )
        .await
        .unwrap();
        let core_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        let modules = ["accounting".into()];
        migrate_modules(&pool, &modules).await.unwrap();
        migrate_modules(&pool, &modules).await.unwrap();
        let installed: bool = sqlx::query_scalar(
            "SELECT to_regclass('accounting_periods') IS NOT NULL
                AND to_regclass('accounting_revaluation_runs') IS NOT NULL
                AND to_regclass('profile_account_definitions') IS NOT NULL
                AND to_regclass('journal_line_corrections') IS NOT NULL
                AND to_regprocedure('enforce_journal_entry_closed_state()') IS NOT NULL
                AND to_regclass('exchange_rate_import_batches') IS NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(installed);
        let selected = crate::capabilities::registry().selected(&modules).unwrap();
        let (_, migrator) = selected.migrations().next().unwrap();
        let versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM public._sqlx_migrations_accounting WHERE success ORDER BY version",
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
        let retained: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(retained, core_versions);
    }
}

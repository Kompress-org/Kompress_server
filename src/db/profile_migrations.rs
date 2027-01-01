use crate::catalog::shared::schema_qualifier::quote_identifier;
use sqlx::{Acquire, Postgres, Transaction, migrate::Migrator};
use tonic::Status;

use crate::capabilities::contracts::ModuleContext;

pub(crate) async fn migrate_profile_module(
    tx: &mut Transaction<'_, Postgres>,
    migration_id: &str,
    context: ModuleContext<'_>,
    mut migrator: Migrator,
) -> Result<(), Status> {
    let profile_name =
        crate::table_definition::operations::post_table_definition::validate_user_profile(
            context.profile_name,
        )?;
    if context.global {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-42b14629555b",
        ));
    }
    let history_name = format!("_sqlx_migrations_{migration_id}");
    if migration_id.is_empty()
        || !migration_id
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        || history_name.len() > crate::catalog::shared::object_naming::MAX_IDENTIFIER_LENGTH
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-94db0bbc586e",
        ));
    }
    if migrator.no_tx || migrator.iter().any(|migration| migration.no_tx) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-1e75fbaaacc8",
        ));
    }

    let mut migration_tx = tx.begin().await.map_err(crate::error::internal)?;
    let result: Result<(), Status> = async {
        // The row lock serializes migration histories for this profile until the
        // outer lifecycle transaction commits, and coordinates with deletion.
        let profile = sqlx::query_as::<_, (String, String)>(
            "SELECT profile.name, namespace.nspname FROM schemas profile
             JOIN pg_class relation ON relation.oid = profile.tableoid
             JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
             WHERE profile.id = $1 FOR UPDATE OF profile",
        )
        .bind(context.schema_id)
        .fetch_optional(&mut *migration_tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-0e34ba3755ae"))?;
        if profile.0 != profile_name {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-4a33bb2953ea",
            ));
        }

        let previous = sqlx::query_as::<_, (String, Option<String>, Option<String>)>(
            "SELECT current_setting('search_path'),
                    current_setting('kompress.migration_profile_id', true),
                    current_setting('kompress.migration_control_schema', true)",
        )
        .fetch_one(&mut *migration_tx)
        .await
        .map_err(crate::error::internal)?;
        let schema = quote_identifier(&profile_name);
        let search_path = format!("{schema}, pg_temp");
        sqlx::query(
            "SELECT set_config('search_path', $1, true),
                    set_config('kompress.migration_profile_id', $2, true),
                    set_config('kompress.migration_control_schema', $3, true)",
        )
        .bind(search_path)
        .bind(context.schema_id.to_string())
        .bind(&profile.1)
        .execute(&mut *migration_tx)
        .await
        .map_err(crate::error::internal)?;

        migrator.dangerous_set_table_name(format!("{schema}.{}", quote_identifier(&history_name)));
        migrator.create_schema(schema);
        migrator.set_locking(false);
        migrator
            .run_direct(None, &mut *migration_tx, false)
            .await
            .map_err(|error| {
                crate::error::internal_with(
                    format!("Profile migration '{migration_id}' for '{profile_name}' failed"),
                    error,
                )
            })?;

        sqlx::query(
            "SELECT set_config('search_path', $1, true),
                    set_config('kompress.migration_profile_id', $2, true),
                    set_config('kompress.migration_control_schema', $3, true)",
        )
        .bind(previous.0)
        .bind(previous.1.unwrap_or_default())
        .bind(previous.2.unwrap_or_default())
        .execute(&mut *migration_tx)
        .await
        .map_err(crate::error::internal)?;
        Ok(())
    }
    .await;

    match result {
        Ok(()) => migration_tx.commit().await.map_err(crate::error::internal),
        Err(error) => {
            migration_tx
                .rollback()
                .await
                .map_err(crate::error::internal)?;
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::{
        PgPool, SqlSafeStr,
        migrate::{Migration, MigrationType},
    };

    const CREATE_RECORDS: &str = "CREATE TABLE records (
        id BIGSERIAL PRIMARY KEY,
        profile_id BIGINT NOT NULL,
        control_schema TEXT NOT NULL
    );
    INSERT INTO records (profile_id, control_schema)
    VALUES (current_setting('kompress.migration_profile_id')::BIGINT,
            current_setting('kompress.migration_control_schema'));";

    fn migration(version: i64, sql: &'static str) -> Migration {
        Migration::new(
            version,
            "profile fixture".into(),
            MigrationType::Simple,
            sql.into_sql_str(),
            false,
        )
    }

    fn initial() -> Migrator {
        Migrator::with_migrations(vec![migration(1, CREATE_RECORDS)])
    }

    fn upgraded() -> Migrator {
        Migrator::with_migrations(vec![
            migration(1, CREATE_RECORDS),
            migration(
                2,
                "ALTER TABLE records ADD COLUMN upgraded BOOLEAN NOT NULL DEFAULT TRUE",
            ),
        ])
    }

    async fn setup(pool: &PgPool) {
        crate::db::MIGRATOR.run(pool).await.unwrap();
    }

    async fn profile<'a>(pool: &PgPool, name: &'a str) -> ModuleContext<'a> {
        let schema_id = sqlx::query_scalar("INSERT INTO schemas (name) VALUES ($1) RETURNING id")
            .bind(name)
            .fetch_one(pool)
            .await
            .unwrap();
        ModuleContext {
            schema_id,
            profile_name: name,
            global: false,
        }
    }

    async fn apply(
        pool: &PgPool,
        owner: &str,
        context: ModuleContext<'_>,
        migrations: Migrator,
    ) -> Result<(), Status> {
        let mut tx = pool.begin().await.map_err(crate::error::internal)?;
        migrate_profile_module(&mut tx, owner, context, migrations).await?;
        tx.commit().await.map_err(crate::error::internal)
    }

    #[sqlx::test(migrations = false)]
    async fn profiles_apply_pending_versions_once_and_keep_module_histories_separate(pool: PgPool) {
        setup(&pool).await;
        let first = profile(&pool, "first").await;
        let second = profile(&pool, "second").await;
        let _unused = profile(&pool, "unused").await;
        let core_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();

        apply(&pool, "fixture", first, initial()).await.unwrap();
        apply(&pool, "fixture", second, initial()).await.unwrap();
        apply(&pool, "fixture", first, upgraded()).await.unwrap();
        apply(&pool, "fixture", first, upgraded()).await.unwrap();
        apply(
            &pool,
            "other",
            first,
            Migrator::with_migrations(vec![migration(
                1,
                "CREATE TABLE other_records (id BIGSERIAL PRIMARY KEY)",
            )]),
        )
        .await
        .unwrap();

        let first_versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM first._sqlx_migrations_fixture ORDER BY version",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let second_versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM second._sqlx_migrations_fixture ORDER BY version",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let other_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM first._sqlx_migrations_other ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(first_versions, [1, 2]);
        assert_eq!(second_versions, [1]);
        assert_eq!(other_versions, [1]);
        let rows: Vec<(i64, bool)> =
            sqlx::query_as("SELECT profile_id, upgraded FROM first.records")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(rows, [(first.schema_id, true)]);
        let second_owner: i64 = sqlx::query_scalar("SELECT profile_id FROM second.records")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(second_owner, second.schema_id);
        let absent: bool = sqlx::query_scalar(
            "SELECT to_regnamespace('unused') IS NULL AND to_regclass('public.records') IS NULL
                AND to_regclass('second.other_records') IS NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(absent);
        let retained_core_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(retained_core_versions, core_versions);
    }

    #[sqlx::test(migrations = false)]
    async fn failed_migrations_rollback_schema_and_history_without_aborting_the_caller(
        pool: PgPool,
    ) {
        setup(&pool).await;
        let context = profile(&pool, "first").await;
        let mut tx = pool.begin().await.unwrap();
        let previous: String = sqlx::query_scalar("SELECT current_setting('search_path')")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let failure = Migrator::with_migrations(vec![
            migration(1, CREATE_RECORDS),
            migration(2, "CREATE TABLE partial_records (id BIGINT); SELECT 1 / 0"),
        ]);
        let error = migrate_profile_module(&mut tx, "fixture", context, failure)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        let current: String = sqlx::query_scalar("SELECT current_setting('search_path')")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(current, previous);
        let absent: bool = sqlx::query_scalar("SELECT to_regnamespace('first') IS NULL")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert!(absent);
        sqlx::query("UPDATE schemas SET description = 'caller survived' WHERE id = $1")
            .bind(context.schema_id)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            apply(&pool, "fixture", context, initial()),
        )
        .await
        .unwrap()
        .unwrap();
        let description: String =
            sqlx::query_scalar("SELECT description FROM schemas WHERE id = $1")
                .bind(context.schema_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(description, "caller survived");
    }

    #[sqlx::test(migrations = false)]
    async fn caller_rollback_discards_successful_profile_migrations(pool: PgPool) {
        setup(&pool).await;
        let context = profile(&pool, "first").await;
        let mut tx = pool.begin().await.unwrap();
        migrate_profile_module(&mut tx, "fixture", context, initial())
            .await
            .unwrap();
        let installed: bool = sqlx::query_scalar("SELECT to_regclass('first.records') IS NOT NULL")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert!(installed);
        tx.rollback().await.unwrap();
        let absent: bool = sqlx::query_scalar("SELECT to_regnamespace('first') IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(absent);
        apply(&pool, "fixture", context, initial()).await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn changed_and_missing_versions_are_rejected_before_pending_ddl(pool: PgPool) {
        setup(&pool).await;
        let context = profile(&pool, "first").await;
        apply(&pool, "fixture", context, initial()).await.unwrap();
        let changed = Migrator::with_migrations(vec![
            migration(1, "CREATE TABLE changed_records (id BIGINT)"),
            migration(2, "CREATE TABLE pending_records (id BIGINT)"),
        ]);
        assert_eq!(
            apply(&pool, "fixture", context, changed)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Internal
        );
        let missing = Migrator::with_migrations(vec![migration(
            2,
            "CREATE TABLE pending_records (id BIGINT)",
        )]);
        assert_eq!(
            apply(&pool, "fixture", context, missing)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Internal
        );
        let absent: bool = sqlx::query_scalar(
            "SELECT to_regclass('first.changed_records') IS NULL AND to_regclass('first.pending_records') IS NULL",
        ).fetch_one(&pool).await.unwrap();
        assert!(absent);
        apply(&pool, "fixture", context, upgraded()).await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn unqualified_profile_ddl_cannot_fall_back_to_shared_storage(pool: PgPool) {
        setup(&pool).await;
        let context = profile(&pool, "first").await;
        sqlx::query("CREATE TABLE shared_only (id BIGINT PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        let migrations = Migrator::with_migrations(vec![migration(
            1,
            "ALTER TABLE shared_only ADD COLUMN unexpected TEXT",
        )]);
        let error = apply(&pool, "fixture", context, migrations)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        let unchanged: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'shared_only'::regclass AND attname = 'unexpected')",
        ).fetch_one(&pool).await.unwrap();
        assert!(unchanged);
    }

    #[sqlx::test(migrations = false)]
    async fn concurrent_profile_migrations_share_a_transaction_scoped_lock(pool: PgPool) {
        setup(&pool).await;
        let context = profile(&pool, "first").await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::try_join!(
                apply(&pool, "fixture", context, upgraded()),
                apply(&pool, "fixture", context, upgraded()),
            )
        })
        .await
        .unwrap()
        .unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM first.records")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 1);
        let versions: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM first._sqlx_migrations_fixture ORDER BY version",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(versions, [1, 2]);
    }

    #[sqlx::test(migrations = false)]
    async fn profile_migrations_restore_context_and_resolve_the_control_schema(pool: PgPool) {
        let control = "control's \"catalog\"";
        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA {0}; CREATE TABLE {0}.schemas (id BIGINT PRIMARY KEY, name TEXT NOT NULL);
             INSERT INTO {0}.schemas (id, name) VALUES (42, 'first')",
            quote_identifier(control),
        ))).execute(&mut *tx).await.unwrap();
        let previous = quote_identifier(control);
        sqlx::query(
            "SELECT set_config('search_path', $1, true),
                    set_config('kompress.migration_profile_id', 'previous-profile', true),
                    set_config('kompress.migration_control_schema', 'previous-control', true)",
        )
        .bind(&previous)
        .execute(&mut *tx)
        .await
        .unwrap();
        let context = ModuleContext {
            schema_id: 42,
            profile_name: "first",
            global: false,
        };
        let migrations = Migrator::with_migrations(vec![
            migration(1, CREATE_RECORDS),
            migration(
                2,
                "DO $$ BEGIN
                EXECUTE format(
                    'ALTER TABLE records ADD FOREIGN KEY (profile_id) REFERENCES %I.schemas(id)',
                    current_setting('kompress.migration_control_schema')
                );
            END $$",
            ),
        ]);
        migrate_profile_module(&mut tx, "fixture", context, migrations)
            .await
            .unwrap();
        let recorded: (i64, String) =
            sqlx::query_as("SELECT profile_id, control_schema FROM first.records")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(recorded, (42, control.into()));
        let linked_control: String = sqlx::query_scalar(
            "SELECT namespace.nspname FROM pg_constraint constraint_row
             JOIN pg_class relation ON relation.oid = constraint_row.confrelid
             JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
             WHERE constraint_row.conrelid = 'first.records'::regclass AND constraint_row.contype = 'f'",
        ).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(linked_control, control);
        let restored: (String, String, String) = sqlx::query_as(
            "SELECT current_setting('search_path'), current_setting('kompress.migration_profile_id'),
                    current_setting('kompress.migration_control_schema')",
        ).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(
            restored,
            (
                previous,
                "previous-profile".into(),
                "previous-control".into()
            )
        );
        tx.commit().await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn invalid_contexts_and_nontransactional_migrations_create_no_storage(pool: PgPool) {
        setup(&pool).await;
        let context = profile(&pool, "first").await;
        let mut tx = pool.begin().await.unwrap();
        let mut nontransactional = migration(1, "CREATE TABLE forbidden (id BIGINT)");
        nontransactional.no_tx = true;
        let error = migrate_profile_module(
            &mut tx,
            "fixture",
            context,
            Migrator::with_migrations(vec![nontransactional]),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        for invalid in [
            ModuleContext {
                global: true,
                ..context
            },
            ModuleContext {
                profile_name: "second",
                ..context
            },
        ] {
            let error = migrate_profile_module(&mut tx, "fixture", invalid, initial())
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
        }
        let error = migrate_profile_module(&mut tx, "bad.identity", context, initial())
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        let absent: bool = sqlx::query_scalar("SELECT to_regnamespace('first') IS NULL")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert!(absent);
        tx.commit().await.unwrap();
    }
}

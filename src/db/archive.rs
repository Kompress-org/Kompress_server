//! Provision and validate the legal archive paired with an accounting database.

use super::{
    DatabaseConfig, MAX_DATABASE_NAME, RESERVED_DATABASES, create_pool,
    is_valid_database_identifier, migrate,
};
use sqlx::postgres::{PgConnection, PgPool};
use std::collections::HashMap;
use tracing::info;

// At most two full-chain scans run at once. Keep capacity for reads and health probes.
const ARCHIVE_CONNECTIONS: u32 = 4;
const ARCHIVE_SUFFIX: &str = "_archive";
static ARCHIVE_MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations/archive");

/// Each accounting database has its own archive, even on a shared server.
pub fn archive_name(config: &DatabaseConfig) -> anyhow::Result<String> {
    archive_for(&config.database_name, &crate::data_db::name())
}

pub(super) fn archive_for(accounting: &str, data: &str) -> anyhow::Result<String> {
    anyhow::ensure!(
        is_valid_database_identifier(accounting)
            && !RESERVED_DATABASES.contains(&accounting)
            && !accounting.ends_with(ARCHIVE_SUFFIX),
        "RUST_DB_NAME must select a valid accounting database"
    );
    anyhow::ensure!(
        accounting.len() <= MAX_DATABASE_NAME - ARCHIVE_SUFFIX.len(),
        "Accounting database names must leave room for {ARCHIVE_SUFFIX} (at most {} characters)",
        MAX_DATABASE_NAME - ARCHIVE_SUFFIX.len()
    );
    anyhow::ensure!(
        is_valid_database_identifier(data)
            && !RESERVED_DATABASES.contains(&data)
            && data != accounting
            && !data.ends_with(ARCHIVE_SUFFIX),
        "RUST_DATA_DB_NAME must select a separate register database outside the archive namespace"
    );
    Ok(format!("{accounting}{ARCHIVE_SUFFIX}"))
}

/// Accounting databases the admin may list, create, switch to or restore onto.
pub fn is_valid_managed_database_name(name: &str) -> bool {
    archive_for(name, &crate::data_db::name()).is_ok()
}

async fn connect_archive(
    accounting: &PgPool,
    config: &DatabaseConfig,
    has_transferred_records: bool,
) -> anyhow::Result<PgPool> {
    let name = archive_name(config)?;
    let (selected, exists): (String, bool) = sqlx::query_as(
        "SELECT current_database(), EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)",
    )
    .bind(&name)
    .fetch_one(accounting)
    .await?;
    anyhow::ensure!(
        selected == config.database_name,
        "The accounting connection does not match the configured database"
    );
    if !exists {
        anyhow::ensure!(
            !has_transferred_records,
            "Archive missing. Restore the matching archive backup"
        );
        // archive_name restricts the identifier before interpolation.
        match sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
            .execute(accounting)
            .await
        {
            Ok(_) => info!(database = %name, "Created legal archive database"),
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("42P04") => {}
            Err(error) => return Err(error.into()),
        }
    }
    let mut archive = config.for_database(name);
    archive.max_connections = ARCHIVE_CONNECTIONS;
    let pool = create_pool(&archive).await?;
    let owned: bool = sqlx::query_scalar(
        "SELECT datdba = (SELECT oid FROM pg_roles WHERE rolname = session_user)
         FROM pg_database WHERE datname = current_database()",
    )
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(owned, "The archive database belongs to another user");
    Ok(pool)
}

/// Check an existing companion before migrating either database. In particular,
/// an orphaned archive must not cause an empty restore target to be initialized.
pub async fn migrate_with_archive(
    accounting: &PgPool,
    config: &DatabaseConfig,
) -> anyhow::Result<PgPool> {
    let installed: bool =
        sqlx::query_scalar("SELECT to_regclass('public.legal_archive_pair') IS NOT NULL")
            .fetch_one(accounting)
            .await?;
    let (identity, transferred) = if installed {
        let (identity, transferred): (uuid::Uuid, bool) = sqlx::query_as(
            "SELECT identity_id, EXISTS (
                 SELECT 1 FROM legal_archive a
                 WHERE NOT EXISTS (SELECT 1 FROM legal_archive_pending p WHERE p.id = a.id)
             ) FROM legal_archive_pair",
        )
        .fetch_one(accounting)
        .await?;
        (Some(identity), transferred)
    } else {
        (None, false)
    };
    let name = archive_name(config)?;
    let archive = connect_archive(accounting, config, transferred)
        .await
        .map_err(|error| {
            anyhow::anyhow!(
                "Cannot open archive '{name}' for '{}': {error}",
                config.database_name
            )
        })?;
    match archive_identity(&archive).await? {
        Some(paired) => anyhow::ensure!(
            Some(paired) == identity,
            "Archive '{name}' does not belong to '{}'",
            config.database_name
        ),
        None => anyhow::ensure!(
            !transferred,
            "Archive missing. Restore the matching archive backup"
        ),
    }

    migrate(accounting).await?;
    ARCHIVE_MIGRATOR.run(&archive).await?;
    let identity = sqlx::query_scalar("SELECT identity_id FROM legal_archive_pair")
        .fetch_one(accounting)
        .await?;
    pair_archive(&archive, identity).await?;
    validate_archive(accounting, &archive).await?;
    Ok(archive)
}

async fn archive_identity(archive: &PgPool) -> anyhow::Result<Option<uuid::Uuid>> {
    let (installed, stores_content): (bool, bool) = sqlx::query_as(
        "SELECT to_regclass('public.legal_archive_pair') IS NOT NULL,
                to_regclass('public.legal_archive_pending') IS NULL AND EXISTS (
                    SELECT 1 FROM pg_attribute
                    WHERE attrelid = to_regclass('public.legal_archive')
                      AND attname = 'content' AND NOT attisdropped
                )",
    )
    .fetch_one(archive)
    .await?;
    if !installed {
        anyhow::ensure!(
            !crate::database_admin::database_has_application_objects(archive).await?,
            "The selected archive database contains unrelated objects"
        );
        return Ok(None);
    }
    anyhow::ensure!(
        stores_content,
        "The selected database is not a legal archive"
    );
    let paired = sqlx::query_scalar("SELECT identity_id FROM legal_archive_pair")
        .fetch_optional(archive)
        .await?;
    if paired.is_none() {
        let empty: bool = sqlx::query_scalar("SELECT NOT EXISTS (SELECT 1 FROM legal_archive)")
            .fetch_one(archive)
            .await?;
        anyhow::ensure!(
            empty,
            "Cannot pair an archive containing unidentified records"
        );
    }
    Ok(paired)
}

async fn pair_archive(archive: &PgPool, identity: uuid::Uuid) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO legal_archive_pair (identity_id)
         SELECT $1 WHERE NOT EXISTS (SELECT 1 FROM legal_archive)
         ON CONFLICT DO NOTHING",
    )
    .bind(identity)
    .execute(archive)
    .await?;
    let paired: Option<uuid::Uuid> =
        sqlx::query_scalar("SELECT identity_id FROM legal_archive_pair")
            .fetch_optional(archive)
            .await?;
    anyhow::ensure!(
        paired == Some(identity),
        "Archive belongs to a different accounting database"
    );
    Ok(())
}

#[derive(sqlx::FromRow)]
struct IndexedChain {
    schema_id: i64,
    transferred: i64,
    last_id: Option<i64>,
    last_hash: Option<String>,
    pending_id: Option<i64>,
    pending_hash: Option<String>,
}

#[derive(sqlx::FromRow)]
struct ArchiveHead {
    schema_id: i64,
    records: i64,
    id: i64,
    chain_sha256: String,
    prev_entry_sha256: Option<String>,
    previous_id: Option<i64>,
    previous_hash: Option<String>,
}

impl IndexedChain {
    fn matches(&self, head: Option<&ArchiveHead>) -> bool {
        if self
            .pending_id
            .zip(self.last_id)
            .is_some_and(|(pending, last)| pending < last)
        {
            return false;
        }
        let Some(head) = head else {
            return self.transferred == 0;
        };
        if head.records == self.transferred {
            return Some(head.id) == self.last_id
                && Some(&head.chain_sha256) == self.last_hash.as_ref();
        }
        // A crash after the archive commit can leave exactly the first queued
        // entry in both databases. The worker verifies its bytes before removal.
        head.records == self.transferred + 1
            && Some(head.id) == self.pending_id
            && Some(&head.chain_sha256) == self.pending_hash.as_ref()
            && head.prev_entry_sha256 == self.last_hash
            && head.previous_id == self.last_id
            && head.previous_hash == self.last_hash
    }
}

/// Validation and dumps can share a stable archive. Only the worker needs
/// exclusive access, for the duration of a single transfer.
pub(crate) async fn pause_archive_transfers(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> sqlx::Result<()> {
    // Allow time for the worker's two-minute copy deadline and queue cleanup.
    sqlx::query("SET LOCAL lock_timeout = '130s'").execute(&mut **tx).await?;
    sqlx::query("SELECT pg_advisory_xact_lock_shared(hashtextextended('legal_archive_transfer', 0))")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(crate) async fn try_begin_archive_transfer(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> sqlx::Result<bool> {
    sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended('legal_archive_transfer', 0))")
        .fetch_one(&mut **tx)
        .await
}

async fn validate_archive(accounting: &PgPool, archive: &PgPool) -> anyhow::Result<()> {
    let mut tx = accounting.begin().await?;
    pause_archive_transfers(&mut tx).await?;
    validate_archive_on(&mut tx, archive).await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn validate_archive_on(
    accounting: &mut PgConnection,
    archive: &PgPool,
) -> anyhow::Result<()> {
    let identity: uuid::Uuid = sqlx::query_scalar("SELECT identity_id FROM legal_archive_pair")
        .fetch_one(&mut *accounting)
        .await?;
    anyhow::ensure!(
        archive_identity(archive).await? == Some(identity),
        "Archive belongs to a different accounting database"
    );
    let indexed = sqlx::query_as::<_, IndexedChain>(
        "WITH profiles AS (
             SELECT a.schema_id, count(*) FILTER (WHERE p.id IS NULL) AS transferred,
                    max(a.id) FILTER (WHERE p.id IS NULL) AS last_id, min(p.id) AS pending_id
             FROM legal_archive a LEFT JOIN legal_archive_pending p ON p.id = a.id
             GROUP BY a.schema_id
         )
         SELECT profiles.*, saved.chain_sha256 AS last_hash, queued.chain_sha256 AS pending_hash
         FROM profiles
         LEFT JOIN legal_archive saved ON saved.id = profiles.last_id
         LEFT JOIN legal_archive queued ON queued.id = profiles.pending_id",
    )
    .fetch_all(&mut *accounting)
    .await?;
    let mut heads: HashMap<_, _> = sqlx::query_as::<_, ArchiveHead>(
        "SELECT a.schema_id, profiles.records, a.id, a.chain_sha256, a.prev_entry_sha256,
                previous.id AS previous_id, previous.chain_sha256 AS previous_hash
         FROM (SELECT schema_id, count(*) AS records, max(id) AS last_id
               FROM legal_archive GROUP BY schema_id) profiles
         JOIN legal_archive a ON a.id = profiles.last_id
         LEFT JOIN LATERAL (
             SELECT id, chain_sha256 FROM legal_archive
             WHERE schema_id = profiles.schema_id AND id < profiles.last_id ORDER BY id DESC LIMIT 1
         ) previous ON TRUE",
    )
    .fetch_all(archive)
    .await?
    .into_iter()
    .map(|head| (head.schema_id, head))
    .collect();
    for profile in indexed {
        anyhow::ensure!(
            profile.matches(heads.remove(&profile.schema_id).as_ref()),
            "Archive does not match the accounting index for profile {}. Restore matching backups",
            profile.schema_id
        );
    }
    anyhow::ensure!(
        heads.is_empty(),
        "Archive contains an unknown profile. Restore matching backups"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{DatabaseContext, check_connection};
    use sqlx::postgres::PgPoolOptions;

    #[test]
    fn archive_names_are_derived_and_reserved() {
        assert_eq!(archive_for("first", "register").unwrap(), "first_archive");
        assert_eq!(archive_for("second", "register").unwrap(), "second_archive");
        assert!(archive_for("company", "company").is_err());
        assert!(archive_for("company", "company_archive").is_err());
        assert!(archive_for("company", "another_archive").is_err());
        assert!(!is_valid_managed_database_name("company_archive"));
        for invalid in [
            "",
            "postgres",
            "template1",
            "company_archive",
            "bad-name",
            "Upper",
            "9name",
        ] {
            assert!(archive_for(invalid, "register").is_err(), "{invalid}");
        }
    }

    #[test]
    fn managed_names_leave_room_for_the_entire_archive_suffix() {
        let longest = "a".repeat(55);
        let archive = archive_for(&longest, "register").unwrap();
        assert_eq!(archive.len(), 63);
        assert!(is_valid_database_identifier(&archive));
        assert!(archive_for(&"a".repeat(56), "register").is_err());
        assert!(!is_valid_managed_database_name(&"a".repeat(56)));
        assert!(!is_valid_database_identifier(&"a".repeat(64)));
    }

    #[sqlx::test(migrations = false)]
    async fn archive_pair_is_permanent_even_before_the_first_document(pool: PgPool) {
        assert_eq!(archive_identity(&pool).await.unwrap(), None);
        ARCHIVE_MIGRATOR.run(&pool).await.unwrap();
        assert_eq!(archive_identity(&pool).await.unwrap(), None);
        let identity = uuid::Uuid::new_v4();
        pair_archive(&pool, identity).await.unwrap();
        assert_eq!(archive_identity(&pool).await.unwrap(), Some(identity));
        pair_archive(&pool, identity).await.unwrap();
        assert!(pair_archive(&pool, uuid::Uuid::new_v4()).await.is_err());
        assert!(
            sqlx::query("DELETE FROM legal_archive_pair")
                .execute(&pool)
                .await
                .is_err()
        );
        assert!(
            sqlx::query("TRUNCATE legal_archive_pair")
                .execute(&pool)
                .await
                .is_err()
        );
        pair_archive(&pool, identity).await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn archive_refuses_unrelated_objects_and_an_accounting_schema(pool: PgPool) {
        sqlx::raw_sql(
            "CREATE SCHEMA other;
             CREATE VIEW other.unrelated AS SELECT 1 AS id;",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(archive_identity(&pool).await.is_err());
        sqlx::raw_sql(
            "CREATE TABLE legal_archive_pair (identity_id UUID);
             CREATE TABLE legal_archive (id BIGINT);
             CREATE TABLE legal_archive_pending (id BIGINT, content BYTEA);",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(archive_identity(&pool).await.is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn archive_validation_allows_only_the_first_pending_copy_per_profile(archive: PgPool) {
        ARCHIVE_MIGRATOR.run(&archive).await.unwrap();
        let identity = uuid::Uuid::new_v4();
        pair_archive(&archive, identity).await.unwrap();
        // Simulate independent accounting snapshots in the isolated SQLx database.
        sqlx::raw_sql(
            "CREATE SCHEMA accounting;
             CREATE TABLE accounting.legal_archive_pair (identity_id UUID);
             INSERT INTO accounting.legal_archive_pair VALUES (gen_random_uuid());
             CREATE TABLE accounting.legal_archive (schema_id BIGINT, id BIGINT PRIMARY KEY, chain_sha256 TEXT);
             CREATE TABLE accounting.legal_archive_pending (id BIGINT PRIMARY KEY);",
        )
        .execute(&archive).await.unwrap();
        let accounting = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(
                (*archive.connect_options())
                    .clone()
                    .options([("search_path", "accounting")]),
            )
            .await
            .unwrap();
        assert!(validate_archive(&accounting, &archive).await.is_err());
        sqlx::query("UPDATE legal_archive_pair SET identity_id = $1")
            .bind(identity)
            .execute(&accounting)
            .await
            .unwrap();
        validate_archive(&accounting, &archive).await.unwrap();
        sqlx::raw_sql(
            "INSERT INTO legal_archive VALUES
                 (1, 1, repeat('a', 64)), (2, 2, repeat('b', 64)), (1, 3, repeat('c', 64));
             INSERT INTO legal_archive_pending VALUES (1), (2), (3);",
        )
        .execute(&accounting)
        .await
        .unwrap();
        validate_archive(&accounting, &archive).await.unwrap();
        sqlx::query(
            "INSERT INTO legal_archive (schema_id, id, kind, title, media_type, content, byte_size,
                                         content_sha256, chain_sha256, prev_entry_sha256)
             SELECT schema_id, id, 'file', 'Record', 'text/plain', 'x'::bytea, 1,
                    repeat('0', 64), chain_sha256, CASE WHEN id = 3 THEN repeat('a', 64) END
             FROM accounting.legal_archive",
        )
        .execute(&archive)
        .await
        .unwrap();
        // Two queued entries of the same profile already in the archive.
        assert!(validate_archive(&accounting, &archive).await.is_err());
        sqlx::query("DELETE FROM legal_archive_pending WHERE id = 1")
            .execute(&accounting)
            .await
            .unwrap();
        validate_archive(&accounting, &archive).await.unwrap();
        sqlx::query("DELETE FROM legal_archive_pending")
            .execute(&accounting)
            .await
            .unwrap();
        validate_archive(&accounting, &archive).await.unwrap();
        // A missing interior record, an altered tip and an unknown profile each fail.
        for change in [
            "DELETE FROM legal_archive WHERE id = 1",
            "UPDATE legal_archive SET chain_sha256 = repeat('d', 64) WHERE id = 3",
            "DELETE FROM legal_archive WHERE schema_id = 2",
            "INSERT INTO legal_archive VALUES (3, 4, repeat('e', 64))",
        ] {
            let mut tx = accounting.begin().await.unwrap();
            sqlx::query(change).execute(&mut *tx).await.unwrap();
            assert!(
                validate_archive_on(&mut tx, &archive).await.is_err(),
                "{change}"
            );
            tx.rollback().await.unwrap();
        }
        accounting.close().await;
    }

    #[sqlx::test(migrations = false)]
    async fn archive_replication_has_its_own_connections(pool: PgPool) {
        let reader = PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        let db = DatabaseContext::new(pool.clone()).with_archive(reader.clone());
        let worker = db.for_archive_replication();
        let work = worker.pool().acquire().await.unwrap();
        let archive = worker.archive_pool().unwrap().acquire().await.unwrap();
        assert!(worker.pool().try_acquire().is_none());
        assert!(worker.archive_pool().unwrap().try_acquire().is_none());
        check_connection(db.pool()).await.unwrap();
        check_connection(db.archive_pool().unwrap()).await.unwrap();
        drop((work, archive));
        worker.pool().close().await;
        worker.archive_pool().unwrap().close().await;
        reader.close().await;
    }
}

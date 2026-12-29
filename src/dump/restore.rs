use super::{ARCHIVE, WORKING, config::DumpConfig, process, runner};
use crate::db::{self, DatabaseConfig};
use anyhow::{Context, ensure};
use sqlx::{PgConnection, PgPool};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct DumpArchive {
    pub file_name: String,
    pub size_bytes: u64,
    pub modified_at: Option<jiff::Timestamp>,
    pub readable: bool,
    pub permissions: String,
    pub owner: String,
}

pub async fn list_archives(config: &DumpConfig) -> Result<Vec<DumpArchive>, String> {
    let mut entries = match tokio::fs::read_dir(&config.dump_dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(crate::i18n::text_args(
                "server-template-048579f47836",
                &[
                    ("v0", format!("{}", config.dump_dir.display())),
                    ("detail1", format!("{}", error)),
                ],
            ));
        }
    };
    let mut archives = Vec::new();
    while let Some(entry) = entries.next_entry().await.map_err(|error| {
        crate::i18n::text_args(
            "server-detail-ce9a809f3bc6",
            &[("detail0", format!("{}", error))],
        )
    })? {
        let file_type = entry.file_type().await.map_err(|error| {
            crate::i18n::text_args(
                "server-detail-e47c5a342c9c",
                &[("detail0", format!("{}", error))],
            )
        })?;
        if !file_type.is_file() {
            continue;
        }
        let Some(file_name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if !file_name.ends_with(".dump") {
            continue;
        }
        let metadata = entry.metadata().await.map_err(|error| {
            crate::i18n::text_args(
                "server-detail-20d9036103cc",
                &[
                    ("v0", format!("{}", file_name)),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;
        let modified_at = metadata
            .modified()
            .ok()
            .and_then(|modified| jiff::Timestamp::try_from(modified).ok());
        archives.push(DumpArchive {
            file_name,
            size_bytes: metadata.len(),
            modified_at,
            readable: tokio::fs::File::open(entry.path()).await.is_ok(),
            permissions: format!("{:04o}", metadata.permissions().mode() & 0o7777),
            owner: format!("uid {} / gid {}", metadata.uid(), metadata.gid()),
        });
    }
    archives.sort_by(|left, right| {
        right
            .modified_at
            .cmp(&left.modified_at)
            .then_with(|| left.file_name.cmp(&right.file_name))
    });
    Ok(archives)
}

pub async fn resolve_archive(config: &DumpConfig, file_name: &str) -> Result<PathBuf, String> {
    let path = Path::new(file_name);
    if !file_name.ends_with(".dump")
        || path.components().count() != 1
        || !matches!(path.components().next(), Some(Component::Normal(_)))
    {
        return Err("dump_file_name must name a .dump file in PG_DUMP_DIR".to_string());
    }
    let dump_dir = tokio::fs::canonicalize(&config.dump_dir)
        .await
        .map_err(|error| {
            crate::i18n::text_args(
                "server-detail-3915383f99ac",
                &[
                    ("v0", format!("{}", config.dump_dir.display())),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;
    let candidate = config.dump_dir.join(file_name);
    let file_type = tokio::fs::symlink_metadata(&candidate)
        .await
        .map_err(|error| {
            crate::i18n::text_args(
                "server-detail-269310857ec6",
                &[
                    ("v0", format!("{}", file_name)),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;
    if !file_type.file_type().is_file() {
        return Err(crate::i18n::text_args(
            "server-template-2403e163013b",
            &[("v0", format!("{}", file_name))],
        ));
    }
    let archive = tokio::fs::canonicalize(&candidate).await.map_err(|error| {
        crate::i18n::text_args(
            "server-detail-72127d879c11",
            &[
                ("v0", format!("{}", file_name)),
                ("detail1", format!("{}", error)),
            ],
        )
    })?;
    if archive.parent() != Some(dump_dir.as_path()) {
        return Err(crate::i18n::text_args(
            "server-template-1a52efe87e77",
            &[("v0", format!("{}", file_name))],
        ));
    }
    Ok(archive)
}

/// The CLI supplies an offline target. The RPC also excludes the serving pair
/// before opening the target pool. Both paths check the actual connections.
pub async fn restore(
    config: &DumpConfig,
    database: &DatabaseConfig,
    pool: &PgPool,
    archive: &Path,
) -> Result<(), String> {
    let metadata = tokio::fs::metadata(archive).await.map_err(|error| {
        crate::i18n::text_args(
            "server-detail-d01a2db89b1a",
            &[
                ("v0", format!("{}", archive.display())),
                ("detail1", format!("{}", error)),
            ],
        )
    })?;
    if !metadata.is_file() {
        return Err(crate::i18n::text_args(
            "server-template-a635c60fa8e5",
            &[("v0", format!("{}", archive.display()))],
        ));
    }
    let archive_name = db::archive_name(database).map_err(|error| error.to_string())?;
    let archive_db = database.for_database(archive_name);
    let path = archive.to_owned();
    let dir = tokio::task::spawn_blocking(move || {
        let dir = tempfile::tempdir()?;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))?;
        super::read_bundle(&path, Some(dir.path()))?;
        Ok::<_, anyhow::Error>(dir)
    })
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())?;
    for name in [WORKING, ARCHIVE] {
        runner::verify_member(config, &dir.path().join(name))
            .await
            .map_err(|error| format!("{name}: {error}"))?;
    }

    restore_pair(config, database, &archive_db, pool, dir.path())
        .await
        .map_err(|error| format!("{error:#}"))
}

async fn restore_pair(
    config: &DumpConfig,
    database: &DatabaseConfig,
    archive_db: &DatabaseConfig,
    pool: &PgPool,
    dir: &Path,
) -> anyhow::Result<()> {
    // Pin both targets during pg_restore. A second restore sees the open
    // connection, and PostgreSQL won't rename or drop a connected database.
    let mut work = pool.acquire().await?;
    let accounting = &database.database_name;
    let archive = &archive_db.database_name;
    preflight(&mut work, accounting).await?;

    // Unlike startup we must distinguish our own CREATE from a concurrent one.
    // Only archive_name's validated identifier can reach these DDL statements.
    let existing = archive_oid(&mut work, archive).await?;
    let oid = match existing {
        Some(oid) => oid,
        None => {
            sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{archive}\" TEMPLATE template0")))
                .execute(&mut *work)
                .await
                .with_context(|| format!("Cannot confirm creation of '{archive}'. Inspect it before retrying"))?;
            archive_oid(&mut work, archive)
                .await
                .and_then(|oid| oid.context("Missing archive database"))
                .with_context(|| format!("Created '{archive}' but could not identify it. Inspect it before retrying"))?
        }
    };

    let result = async {
        let archive_pool = db::create_pool(archive_db).await?;
        let restored = async {
            let mut connection = archive_pool.acquire().await?;
            ensure!(preflight(&mut connection, archive).await? == oid, "Archive target changed");
            restore_member(config, archive_db, &dir.join(ARCHIVE)).await?;
            // A large archive may take hours. Check the working target again.
            preflight(&mut work, accounting).await?;
            restore_member(config, database, &dir.join(WORKING)).await?;
            drop(connection);
            db::validate_archive_on(&mut work, &archive_pool).await
        }
        .await;
        archive_pool.close().await;
        restored
    }
    .await;

    if let Err(error) = result {
        let retained = format!(
            "Inspect '{accounting}' and '{archive}' before use. Retry with a fresh pair"
        );
        if existing.is_some() {
            return Err(error.context(format!("Pre-existing archive retained. {retained}")));
        }
        // A failed client can have lost the acknowledgement of a successful
        // COMMIT. Never separate a populated working database from its archive.
        let cleanup = async {
            wait_for_clients(&mut work, oid, archive, CLIENT_EXIT_GRACE).await?;
            preflight(&mut work, accounting).await?;
            ensure!(archive_oid(&mut work, archive).await? == Some(oid), "Archive target changed");
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE \"{archive}\"")))
                .execute(&mut *work)
                .await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(reason) = cleanup {
            return Err(error.context(format!("Cannot remove '{archive}' safely ({reason}). {retained}")));
        }
        return Err(error.context(format!("Restore failed. Removed newly created archive '{archive}'")));
    }
    Ok(())
}

async fn archive_oid(work: &mut PgConnection, name: &str) -> anyhow::Result<Option<i64>> {
    let row: Option<(i64, bool)> = sqlx::query_as(
        "SELECT oid::bigint, datdba = (SELECT oid FROM pg_roles WHERE rolname = session_user)
         FROM pg_database WHERE datname = $1 AND NOT datistemplate",
    )
    .bind(name)
    .fetch_optional(work)
    .await?;
    match row {
        Some((_, false)) => anyhow::bail!("Archive '{name}' belongs to another user"),
        Some((oid, true)) => Ok(Some(oid)),
        None => Ok(None),
    }
}

const CLIENT_EXIT_GRACE: Duration = Duration::from_secs(15);

/// pg_restore can exit before PostgreSQL finishes rolling back the transaction.
/// Poll outside a transaction so each pass sees fresh activity statistics.
async fn wait_for_clients(
    connection: &mut PgConnection,
    oid: i64,
    name: &str,
    grace: Duration,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + grace;
    loop {
        let busy: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                 WHERE datid = $1::bigint::oid AND pid <> pg_backend_pid()
                   AND (backend_type = 'client backend' OR backend_type IS NULL)
             )",
        )
        .bind(oid)
        .fetch_one(&mut *connection).await?;
        if !busy {
            return Ok(());
        }
        ensure!(tokio::time::Instant::now() < deadline, "Restore target '{name}' is in use");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn preflight(connection: &mut PgConnection, name: &str) -> anyhow::Result<i64> {
    let (oid, owned): (i64, bool) = sqlx::query_as(
        "SELECT d.oid::bigint, d.datdba = (SELECT oid FROM pg_roles WHERE rolname = session_user)
         FROM pg_database d
         WHERE d.datname = current_database() AND d.datname = $1 AND NOT d.datistemplate",
    )
    .bind(name)
    .fetch_one(&mut *connection)
    .await
    .with_context(|| format!("Cannot confirm restore target '{name}'"))?;
    ensure!(owned, "Restore target '{name}' belongs to another user");
    wait_for_clients(connection, oid, name, CLIENT_EXIT_GRACE).await?;
    let has_objects: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_catalog.pg_namespace n
             WHERE n.nspname <> 'information_schema' AND NOT starts_with(n.nspname, 'pg_')
               AND (n.nspname <> 'public'
                    OR EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE relnamespace = n.oid)
                    OR EXISTS (SELECT 1 FROM pg_catalog.pg_proc WHERE pronamespace = n.oid)
                    OR EXISTS (SELECT 1 FROM pg_catalog.pg_type WHERE typnamespace = n.oid))
         ) OR EXISTS (SELECT 1 FROM pg_catalog.pg_largeobject_metadata)",
    )
    .fetch_one(connection)
    .await?;
    ensure!(
        !has_objects,
        "{}",
        crate::i18n::text_args("server-template-cd11b6e910fc", &[("v0", name.to_string())])
    );
    Ok(oid)
}

async fn restore_member(
    config: &DumpConfig,
    database: &DatabaseConfig,
    path: &Path,
) -> anyhow::Result<()> {
    let archive = path.to_str().context("Invalid dump member path")?;
    let restored = process::run(
        &config.restore_binary,
        restore_args(database, archive),
        &[("PGPASSWORD", database.password.as_str())],
    )
    .await
    .map_err(anyhow::Error::msg)?;
    ensure!(
        restored.success,
        "{}",
        describe_failure(
            &config.restore_binary,
            &format!("Restore into '{}' failed", database.database_name),
            &restored.combined_output,
        )
    );

    Ok(())
}

fn restore_args(database: &DatabaseConfig, archive: &str) -> Vec<String> {
    vec![
        format!("--host={}", database.host),
        format!("--port={}", database.port),
        format!("--username={}", database.username),
        format!("--dbname={}", database.database_name),
        "--no-password".to_string(),
        "--format=custom".to_string(),
        "--exit-on-error".to_string(),
        "--single-transaction".to_string(),
        "--no-owner".to_string(),
        "--no-privileges".to_string(),
        "--no-tablespaces".to_string(),
        archive.to_string(),
    ]
}

fn describe_failure(binary: &str, context: &str, output: &str) -> String {
    if output.trim().is_empty() {
        crate::i18n::text_args(
            "server-detail-2f1cacea47c0",
            &[
                ("v0", format!("{}", context)),
                ("v1", format!("{}", binary)),
            ],
        )
    } else {
        format!("{context}: {binary} failed:\n{output}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_is_portable_and_atomic() {
        let database = DatabaseConfig {
            username: "restore_user".to_string(),
            password: "secret".to_string(),
            host: "db.example".to_string(),
            port: 5432,
            database_name: "restored".to_string(),
            max_connections: 1,
        };

        let args = restore_args(&database, "/tmp/source.dump");

        assert!(args.contains(&"--dbname=restored".to_string()));
        assert!(args.contains(&"--format=custom".to_string()));
        assert!(args.contains(&"--exit-on-error".to_string()));
        assert!(args.contains(&"--single-transaction".to_string()));
        assert!(args.contains(&"--no-owner".to_string()));
        assert!(args.contains(&"--no-privileges".to_string()));
        assert!(args.contains(&"--no-tablespaces".to_string()));
        assert_eq!(args.last().map(String::as_str), Some("/tmp/source.dump"));
        assert!(!args.iter().any(|argument| argument.contains("secret")));
    }

    #[test]
    fn restore_rejects_unpaired_or_unexpected_members() {
        use std::{fs::File, io::Write};
        use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.dump");
        std::fs::write(&path, b"PGDMP").unwrap();
        assert!(crate::dump::read_bundle(&path, None).is_err());
        for names in [vec![WORKING], vec![WORKING, "../archive.dump"], vec![WORKING, ARCHIVE, "extra"]] {
            let mut bundle = ZipWriter::new(File::create(&path).unwrap());
            for name in names {
                let options = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
                bundle.start_file(name, options).unwrap();
                bundle.write_all(b"payload").unwrap();
            }
            bundle.finish().unwrap();
            assert!(crate::dump::read_bundle(&path, None).is_err());
        }
    }

    #[sqlx::test(migrations = false)]
    async fn restore_preflight_requires_the_expected_idle_empty_database(pool: PgPool) {
        let mut connection = pool.acquire().await.unwrap();
        let name: String = sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&mut *connection).await.unwrap();
        preflight(&mut connection, &name).await.unwrap();
        assert!(preflight(&mut connection, "wrong_target").await.is_err());
        sqlx::query("CREATE TABLE unrelated (id integer)").execute(&mut *connection).await.unwrap();
        assert!(preflight(&mut connection, &name).await.is_err());
        sqlx::query("DROP TABLE unrelated").execute(&mut *connection).await.unwrap();
        let oid = preflight(&mut connection, &name).await.unwrap();
        let other = pool.acquire().await.unwrap();
        assert!(wait_for_clients(&mut connection, oid, &name, Duration::ZERO).await.is_err());
        let release = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            other.close().await.unwrap();
        };
        let (target, ()) = tokio::join!(preflight(&mut connection, &name), release);
        assert_eq!(target.unwrap(), oid);
    }

    #[sqlx::test(migrations = false)]
    async fn second_restore_failure_only_removes_a_new_archive(pool: PgPool) {
        let url = url::Url::parse(&std::env::var("DATABASE_URL").unwrap()).unwrap();
        let work = DatabaseConfig {
            username: url.username().into(),
            password: url.password().unwrap_or_default().into(),
            host: url.host_str().unwrap().into(),
            port: url.port().unwrap_or(5432),
            database_name: sqlx::query_scalar("SELECT current_database()").fetch_one(&pool).await.unwrap(),
            max_connections: 1,
        };
        let name = format!("restore_{}_archive", uuid::Uuid::new_v4().simple());
        let archive = work.for_database(name.clone());
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("pg_restore");
        std::fs::write(&binary, r#"#!/bin/sh
set -eu
for arg do
    case "$arg" in
        --dbname=*) echo "$arg" >> "$0.targets" ;;
        */accounting.dump) exit 1 ;;
    esac
done
"#).unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config = DumpConfig {
            dump_binary: "unused".into(),
            restore_binary: binary.display().to_string(),
            dump_dir: dir.path().to_owned(),
        };
        let order = format!("--dbname={name}\n--dbname={}\n", work.database_name);
        let targets = dir.path().join("pg_restore.targets");
        let first = restore_pair(&config, &work, &archive, &pool, dir.path()).await.unwrap_err();
        assert!(first.to_string().contains("Removed newly created archive"), "{first:#}");
        assert_eq!(std::fs::read_to_string(&targets).unwrap(), order);

        // A second CREATE succeeds only if the failed attempt cleaned up.
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\" TEMPLATE template0")))
            .execute(&pool).await.unwrap();
        let second = restore_pair(&config, &work, &archive, &pool, dir.path()).await.unwrap_err();
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE \"{name}\"")))
            .execute(&pool).await.unwrap();
        assert!(second.to_string().contains("Pre-existing archive retained"), "{second:#}");
        assert_eq!(std::fs::read_to_string(targets).unwrap(), order.repeat(2));
    }
}

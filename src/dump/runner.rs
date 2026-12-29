// src/dump/runner.rs

use super::{ARCHIVE, WORKING, config::DumpConfig};
use crate::db::{self, DatabaseConfig};
use crate::dump::process;
use sha2::{Digest, Sha256};
use std::{
    fmt,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};
use tokio::{fs, io::AsyncReadExt};
use uuid::Uuid;

/// A dump that exists on disk and has been read back.
#[derive(Debug)]
pub struct DumpReport {
    pub path: PathBuf,
    pub sha256: String,
}

impl fmt::Display for DumpReport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}\nsha256 {}", self.path.display(), self.sha256)
    }
}

/// Writes one dump and returns only once it is known to be complete.
///
/// The dump is written under a `.partial` name, read back, and renamed only
/// after it verifies. An error returned by the procedure removes its temporary
/// artifacts, so a file under its final name is always a verified dump.
pub async fn run(config: &DumpConfig, database: &DatabaseConfig) -> Result<DumpReport, String> {
    fs::create_dir_all(&config.dump_dir)
        .await
        .map_err(|error| {
            crate::i18n::text_args(
                "server-detail-dfb138407770",
                &[
                    ("v0", format!("{}", config.dump_dir.display())),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;
    set_mode(&config.dump_dir, 0o700).await?;

    // Report an absolute path. `PG_DUMP_DIR` may be relative, and a relative
    // path in a report tells whoever reads it nothing about where the dump is:
    // it is resolved against the server's working directory, not theirs.
    let dump_dir = fs::canonicalize(&config.dump_dir).await.map_err(|error| {
        crate::i18n::text_args(
            "server-detail-3915383f99ac",
            &[
                ("v0", format!("{}", config.dump_dir.display())),
                ("detail1", format!("{}", error)),
            ],
        )
    })?;
    let config = DumpConfig {
        dump_dir,
        ..config.clone()
    };

    let file_name = format!("dump-{}-{}.dump", jiff::Timestamp::now(), Uuid::new_v4());
    let archive_name = db::archive_name(database).map_err(|error| error.to_string())?;
    let archive = database.for_database(archive_name);
    let work_pool = db::create_pool(database).await.map_err(|error| error.to_string())?;
    let archive_pool = db::create_pool(&archive).await.map_err(|error| error.to_string())?;
    let mut pause = pause_transfers(&work_pool).await.map_err(|error| error.to_string())?;
    db::validate_archive_on(&mut *pause, &archive_pool)
        .await
        .map_err(|error| error.to_string())?;
    let dir = capture_pair(&config, database, &archive).await?;
    // A dropped connection would have released the lock during capture.
    pause.commit().await.map_err(|error| error.to_string())?;
    publish(&config, dir, &file_name).await
}

async fn pause_transfers(
    pool: &sqlx::PgPool,
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, sqlx::Error> {
    let mut pause = pool.begin().await?;
    // Serialize dumps separately so startup can validate during a long backup.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('legal_archive_dump', 0))")
        .execute(&mut *pause)
        .await?;
    db::pause_archive_transfers(&mut pause).await?;
    Ok(pause)
}

async fn capture_pair(
    config: &DumpConfig,
    database: &DatabaseConfig,
    archive: &DatabaseConfig,
) -> Result<tempfile::TempDir, String> {
    let dir = tempfile::tempdir_in(&config.dump_dir).map_err(|error| error.to_string())?;
    for (name, source) in [(WORKING, database), (ARCHIVE, archive)] {
        dump_member(config, source, &dir.path().join(name))
            .await
            .map_err(|error| format!("{name}: {error}"))?;
    }
    Ok(dir)
}

async fn dump_member(
    config: &DumpConfig,
    database: &DatabaseConfig,
    partial_path: &Path,
) -> Result<(), String> {
    create_private_file(partial_path).await?;
    // The password travels in the environment, never in the argument list:
    // every user on this host can read another process's arguments.
    let dump = process::run(
        &config.dump_binary,
        vec![
            format!("--host={}", database.host),
            format!("--port={}", database.port),
            format!("--username={}", database.username),
            format!("--dbname={}", database.database_name),
            "--format=custom".to_string(),
            "--no-password".to_string(),
            format!("--file={}", partial_path.display()),
        ],
        &[("PGPASSWORD", database.password.as_str())],
    )
    .await?;
    if !dump.success {
        return Err(describe_failure(&config.dump_binary, &dump.combined_output));
    }
    Ok(())
}

pub(super) async fn verify_member(config: &DumpConfig, path: &Path) -> Result<(), String> {
    let path = path.to_str().ok_or_else(|| {
        crate::i18n::text_args(
            "server-detail-abaaa6598ed2",
            &[("v0", format!("{}", path.display()))],
        )
    })?;
    // Read every archived object back into a discarded SQL script. Unlike
    // `--list`, this traverses the data payload as well as the catalogue without
    // connecting to a database or executing anything from the archive.
    let verify = process::run(
        &config.restore_binary,
        vec![
            "--file=/dev/null".to_string(),
            "--format=custom".to_string(),
            path.to_string(),
        ],
        &[],
    )
    .await?;
    if !verify.success {
        return Err(crate::i18n::text_args(
            "server-template-49cffd1148dd",
            &[(
                "v0",
                format!(
                    "{}",
                    describe_failure(&config.restore_binary, &verify.combined_output)
                ),
            )],
        ));
    }

    Ok(())
}

fn pack(dir: &Path, destination: &Path) -> anyhow::Result<()> {
    use std::{fs::File, io};
    use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

    let mut bundle = ZipWriter::new(File::options().write(true).open(destination)?);
    let options = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Stored)
        .unix_permissions(0o600)
        .large_file(true);
    for name in [WORKING, ARCHIVE] {
        bundle.start_file(name, options)?;
        io::copy(&mut File::open(dir.join(name))?, &mut bundle)?;
    }
    bundle.finish()?.sync_all()?;
    super::read_bundle(destination, None)
}

async fn publish(
    config: &DumpConfig,
    dir: tempfile::TempDir,
    file_name: &str,
) -> Result<DumpReport, String> {
    for name in [WORKING, ARCHIVE] {
        verify_member(config, &dir.path().join(name))
            .await
            .map_err(|error| format!("{name}: {error}"))?;
    }

    let final_path = config.dump_dir.join(file_name);
    let checksum_path = final_path.with_extension("dump.sha256");
    let partial_path = dir.path().join("package.partial");
    let partial_checksum_path = dir.path().join("checksum.partial");
    create_private_file(&partial_path).await?;
    let destination = partial_path.clone();
    let _dir = tokio::task::spawn_blocking(move || {
        pack(dir.path(), &destination)?;
        Ok::<_, anyhow::Error>(dir)
    })
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())?;
    let sha256 = sha256_file(&partial_path).await?;

    // Publish the checksum first. The dump rename below is the commit point, so
    // a file under its final dump name always has its final checksum beside it.
    create_private_file(&partial_checksum_path).await?;
    fs::write(&partial_checksum_path, format!("{sha256}  {file_name}\n"))
        .await
        .map_err(|error| {
            crate::i18n::text_args(
                "server-detail-c5d8a6e4d62d",
                &[
                    ("v0", format!("{}", partial_checksum_path.display())),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;
    fs::rename(&partial_checksum_path, &checksum_path)
        .await
        .map_err(|error| {
            crate::i18n::text_args(
                "server-detail-21bd58a718fa",
                &[
                    ("v0", format!("{}", checksum_path.display())),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;

    if let Err(error) = fs::rename(&partial_path, &final_path).await {
        let _ = fs::remove_file(&checksum_path).await;
        return Err(crate::i18n::text_args(
            "server-detail-bebef5b71661",
            &[
                ("v0", format!("{}", final_path.display())),
                ("detail1", format!("{}", error)),
            ],
        ));
    }

    Ok(DumpReport {
        path: final_path,
        sha256,
    })
}

/// A tool that fails without printing anything still has to produce a report an
/// operator can act on, so the failure always names the tool that failed.
fn describe_failure(binary: &str, output: &str) -> String {
    if output.trim().is_empty() {
        crate::i18n::text_args(
            "server-detail-d5d5fb09f5df",
            &[("v0", format!("{}", binary))],
        )
    } else {
        format!("{binary} failed:\n{output}")
    }
}

async fn create_private_file(path: &Path) -> Result<(), String> {
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .await
        .map_err(|error| {
            crate::i18n::text_args(
                "server-detail-67de14f24744",
                &[
                    ("v0", format!("{}", path.display())),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;
    Ok(())
}

async fn set_mode(path: &Path, mode: u32) -> Result<(), String> {
    fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        .await
        .map_err(|error| {
            crate::i18n::text_args(
                "server-detail-7a472ca9f06c",
                &[
                    ("v0", format!("{}", path.display())),
                    ("detail1", format!("{}", error)),
                ],
            )
        })
}

async fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file = fs::File::open(path).await.map_err(|error| {
        crate::i18n::text_args(
            "server-detail-f330554a2b46",
            &[
                ("v0", format!("{}", path.display())),
                ("detail1", format!("{}", error)),
            ],
        )
    })?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).await.map_err(|error| {
            crate::i18n::text_args(
                "server-detail-f330554a2b46",
                &[
                    ("v0", format!("{}", path.display())),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_database() -> DatabaseConfig {
        DatabaseConfig {
            username: "unused".to_string(),
            password: "unused".to_string(),
            host: "unused".to_string(),
            port: 5432,
            database_name: "unused".to_string(),
            max_connections: 1,
        }
    }

    async fn dump_dir() -> (PathBuf, DumpConfig) {
        let dir = std::env::temp_dir().join(format!("dump-test-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).await.expect("create dump dir");
        let config = DumpConfig {
            dump_binary: "false".to_string(),
            restore_binary: "pg_restore".to_string(),
            dump_dir: dir.clone(),
        };
        (dir, config)
    }

    async fn entries(dir: &Path) -> Vec<String> {
        let mut names = Vec::new();
        let mut read_dir = fs::read_dir(dir).await.expect("read dump dir");
        while let Some(entry) = read_dir.next_entry().await.expect("read entry") {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
        names.sort();
        names
    }

    /// A dump that never starts must not leave a file that a restore could pick
    /// up, not even an empty one.
    #[tokio::test]
    async fn failed_dump_leaves_no_file_behind() {
        let (dir, config) = dump_dir().await;

        let error = capture_pair(&config, &test_database(), &test_database())
            .await
            .expect_err("dump fails");

        assert!(error.contains("failed without output"), "{error}");
        assert!(entries(&dir).await.is_empty(), "{:?}", entries(&dir).await);
    }

    /// pg_dump exiting zero is not enough: the archive it left behind has to be
    /// readable before the dump is accepted.
    #[tokio::test]
    async fn unreadable_archive_is_rejected_and_removed() {
        let (dir, mut config) = dump_dir().await;
        // Succeeds without writing a valid archive, leaving the empty file that
        // dump_member pre-created.
        config.dump_binary = "true".to_string();

        let members = capture_pair(&config, &test_database(), &test_database()).await.unwrap();
        let error = publish(&config, members, "dump-empty.dump")
            .await
            .expect_err("dump fails");

        assert!(error.contains("could not be read back"), "{error}");
        assert!(entries(&dir).await.is_empty(), "{:?}", entries(&dir).await);
    }

    #[tokio::test]
    async fn paired_dump_round_trips_both_members_and_one_checksum() {
        let (dir, mut config) = dump_dir().await;
        config.restore_binary = "true".into();
        let members = tempfile::tempdir_in(&dir).unwrap();
        fs::write(members.path().join(WORKING), b"accounting payload").await.unwrap();
        fs::write(members.path().join(ARCHIVE), b"archive payload").await.unwrap();
        let report = publish(&config, members, "pair.dump").await.unwrap();
        assert_eq!(entries(&dir).await, ["pair.dump", "pair.dump.sha256"]);
        assert_eq!(sha256_file(&report.path).await.unwrap(), report.sha256);
        assert_eq!(
            fs::read_to_string(dir.join("pair.dump.sha256")).await.unwrap(),
            format!("{}  pair.dump\n", report.sha256)
        );
        let target = tempfile::tempdir().unwrap();
        crate::dump::read_bundle(&report.path, Some(target.path())).unwrap();
        for (name, value) in [(WORKING, "accounting payload"), (ARCHIVE, "archive payload")] {
            let file = target.path().join(name);
            assert_eq!(fs::read_to_string(&file).await.unwrap(), value);
            assert_eq!(fs::metadata(file).await.unwrap().permissions().mode() & 0o777, 0o600);
        }

        let mut bytes = fs::read(&report.path).await.unwrap();
        let payload = b"archive payload";
        let position = bytes.windows(payload.len()).position(|window| window == payload).unwrap();
        bytes[position] ^= 1;
        fs::write(&report.path, bytes).await.unwrap();
        assert!(crate::dump::read_bundle(&report.path, None).is_err());
        fs::remove_dir_all(dir).await.unwrap();
    }

    #[tokio::test]
    async fn empty_archive_member_prevents_publication() {
        let (dir, mut config) = dump_dir().await;
        config.restore_binary = "true".into();
        let members = tempfile::tempdir_in(&dir).unwrap();
        fs::write(members.path().join(WORKING), b"accounting").await.unwrap();
        fs::write(members.path().join(ARCHIVE), b"").await.unwrap();
        assert!(publish(&config, members, "incomplete.dump").await.is_err());
        assert!(entries(&dir).await.is_empty());
        fs::remove_dir(dir).await.unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn dump_lock_pauses_transfers_until_commit(pool: sqlx::PgPool) {
        let dump = pause_transfers(&pool).await.unwrap();
        let mut validation = pool.begin().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), db::pause_archive_transfers(&mut validation))
            .await.unwrap().unwrap();
        let competing_dump: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_xact_lock(hashtextextended('legal_archive_dump', 0))",
        )
        .fetch_one(&mut *validation).await.unwrap();
        assert!(!competing_dump);
        let mut worker = pool.begin().await.unwrap();
        assert!(!db::try_begin_archive_transfer(&mut worker).await.unwrap());
        dump.commit().await.unwrap();
        assert!(!db::try_begin_archive_transfer(&mut worker).await.unwrap());
        validation.commit().await.unwrap();
        assert!(db::try_begin_archive_transfer(&mut worker).await.unwrap());
    }
}

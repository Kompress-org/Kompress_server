// src/dump/runner.rs

use super::config::DumpConfig;
use crate::db::DatabaseConfig;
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
    dump_into(&config, database, &file_name).await
}

async fn dump_into(
    config: &DumpConfig,
    database: &DatabaseConfig,
    file_name: &str,
) -> Result<DumpReport, String> {
    let final_path = config.dump_dir.join(file_name);
    let partial_path = config.dump_dir.join(format!("{file_name}.partial"));
    let checksum_path = final_path.with_extension("dump.sha256");
    let partial_checksum_path = final_path.with_extension("dump.sha256.partial");

    // Create the file before pg_dump opens it, so its contents are never
    // readable by other users even for the duration of the dump. A dump holds
    // every row in the database, password hashes included.
    create_private_file(&partial_path).await?;

    let result = dump_and_verify(
        config,
        database,
        &partial_path,
        &final_path,
        &partial_checksum_path,
        &checksum_path,
        file_name,
    )
    .await;
    if result.is_err() {
        let _ = fs::remove_file(&partial_path).await;
        let _ = fs::remove_file(&partial_checksum_path).await;
        let _ = fs::remove_file(&checksum_path).await;
    }
    result
}

async fn dump_and_verify(
    config: &DumpConfig,
    database: &DatabaseConfig,
    partial_path: &Path,
    final_path: &Path,
    partial_checksum_path: &Path,
    checksum_path: &Path,
    file_name: &str,
) -> Result<DumpReport, String> {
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

    // Read every archived object back into a discarded SQL script. Unlike
    // `--list`, this traverses the data payload as well as the catalogue without
    // connecting to a database or executing anything from the archive.
    let verify = process::run(
        &config.restore_binary,
        vec![
            "--file=/dev/null".to_string(),
            partial_path.display().to_string(),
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

    let sha256 = sha256_file(partial_path).await?;

    // Publish the checksum first. The dump rename below is the commit point, so
    // a file under its final dump name always has its final checksum beside it.
    create_private_file(partial_checksum_path).await?;
    fs::write(partial_checksum_path, format!("{sha256}  {file_name}\n"))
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
    fs::rename(partial_checksum_path, checksum_path)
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

    fs::rename(partial_path, final_path)
        .await
        .map_err(|error| {
            crate::i18n::text_args(
                "server-detail-bebef5b71661",
                &[
                    ("v0", format!("{}", final_path.display())),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;

    Ok(DumpReport {
        path: final_path.to_path_buf(),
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
        .create(true)
        .truncate(true)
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
    Ok(data_encoding::HEXLOWER.encode(&hasher.finalize()))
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

    /// Backup records store this hash, so reading in pieces may not change it.
    #[tokio::test]
    async fn the_file_hash_is_the_hash_of_its_content() {
        let (dir, _) = dump_dir().await;
        let path = dir.join("large.dump");
        let content = vec![7_u8; 3 * 64 * 1024 + 5];
        fs::write(&path, &content).await.expect("write file");
        assert_eq!(
            sha256_file(&path).await.expect("hash file"),
            crate::digest::sha256_hex(&content)
        );
    }

    /// A dump that never starts must not leave a file that a restore could pick
    /// up, not even an empty one.
    #[tokio::test]
    async fn failed_dump_leaves_no_file_behind() {
        let (dir, config) = dump_dir().await;

        let error = dump_into(&config, &test_database(), "dump-failing.dump")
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
        // dump_into pre-created.
        config.dump_binary = "true".to_string();

        let error = dump_into(&config, &test_database(), "dump-empty.dump")
            .await
            .expect_err("dump fails");

        assert!(error.contains("could not be read back"), "{error}");
        assert!(entries(&dir).await.is_empty(), "{:?}", entries(&dir).await);
    }
}

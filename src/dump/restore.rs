use super::{config::DumpConfig, process};
use crate::db::DatabaseConfig;
use sqlx::PgPool;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

#[derive(Clone, Debug)]
pub struct DumpArchive {
    pub file_name: String,
    pub size_bytes: u64,
    pub modified_at_unix_seconds: i64,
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
        let modified_at_unix_seconds = metadata
            .modified()
            .ok()
            .and_then(|modified| jiff::Timestamp::try_from(modified).ok())
            .map_or(0, |timestamp| timestamp.as_second());
        archives.push(DumpArchive {
            file_name,
            size_bytes: metadata.len(),
            modified_at_unix_seconds,
            readable: tokio::fs::File::open(entry.path()).await.is_ok(),
            permissions: format!("{:04o}", metadata.permissions().mode() & 0o7777),
            owner: format!("uid {} / gid {}", metadata.uid(), metadata.gid()),
        });
    }
    archives.sort_by(|left, right| {
        right
            .modified_at_unix_seconds
            .cmp(&left.modified_at_unix_seconds)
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

/// Restores one custom-format archive into an empty application database.
///
/// Keeping this offline avoids replacing objects while gRPC handlers are using
/// the pool. The archive is read once without connecting before the target is
/// inspected or changed, and the actual restore is one transaction.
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
    let archive = archive.to_str().ok_or_else(|| {
        crate::i18n::text_args(
            "server-detail-abaaa6598ed2",
            &[("v0", format!("{}", archive.display()))],
        )
    })?;

    let verify = process::run(
        &config.restore_binary,
        vec!["--file=/dev/null".to_string(), archive.to_string()],
        &[],
    )
    .await?;
    if !verify.success {
        return Err(describe_failure(
            &config.restore_binary,
            "dump could not be read",
            &verify.combined_output,
        ));
    }

    let has_objects: bool = sqlx::query_scalar(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM pg_catalog.pg_class AS class
            JOIN pg_catalog.pg_namespace AS namespace
              ON namespace.oid = class.relnamespace
            WHERE namespace.nspname NOT IN ('pg_catalog', 'information_schema')
              AND namespace.nspname NOT LIKE 'pg_toast%'
              AND class.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
        )
        "#,
    )
    .fetch_one(pool)
    .await
    .map_err(|error| {
        crate::i18n::text_args(
            "server-detail-1965df83817b",
            &[("detail0", format!("{}", error))],
        )
    })?;
    if has_objects {
        return Err(crate::i18n::text_args(
            "server-template-cd11b6e910fc",
            &[("v0", format!("{}", database.database_name))],
        ));
    }

    let restored = process::run(
        &config.restore_binary,
        restore_args(database, archive),
        &[("PGPASSWORD", database.password.as_str())],
    )
    .await?;
    if !restored.success {
        return Err(describe_failure(
            &config.restore_binary,
            "restore failed",
            &restored.combined_output,
        ));
    }

    Ok(())
}

fn restore_args(database: &DatabaseConfig, archive: &str) -> Vec<String> {
    vec![
        format!("--host={}", database.host),
        format!("--port={}", database.port),
        format!("--username={}", database.username),
        format!("--dbname={}", database.database_name),
        "--no-password".to_string(),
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
        assert!(args.contains(&"--single-transaction".to_string()));
        assert!(args.contains(&"--no-owner".to_string()));
        assert!(args.contains(&"--no-privileges".to_string()));
        assert!(args.contains(&"--no-tablespaces".to_string()));
        assert_eq!(args.last().map(String::as_str), Some("/tmp/source.dump"));
        assert!(!args.iter().any(|argument| argument.contains("secret")));
    }
}

use super::{config::DumpConfig, process};
use crate::db::DatabaseConfig;
use sqlx::PgPool;
use std::path::Path;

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
    let metadata = tokio::fs::metadata(archive)
        .await
        .map_err(|error| format!("failed to read dump {}: {error}", archive.display()))?;
    if !metadata.is_file() {
        return Err(format!("dump path is not a file: {}", archive.display()));
    }
    let archive = archive
        .to_str()
        .ok_or_else(|| format!("dump path is not valid UTF-8: {}", archive.display()))?;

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
    .map_err(|error| format!("failed to inspect target database: {error}"))?;
    if has_objects {
        return Err(format!(
            "refusing to restore into non-empty database {}",
            database.database_name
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
        format!("{context}: {binary} failed without output")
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

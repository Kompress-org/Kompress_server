// src/main.rs
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::todo, clippy::panic)]

use dotenvy::dotenv;
use std::{env, ffi::OsString};
use tracing::info;
use tracing_subscriber::EnvFilter;

use server::db::{self, DatabaseMode, DatabaseRuntime};
use server::ecb::{EcbImporter, ecb_history_start, latest_verifiable_date};
use server::run_server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .compact()
        .init();

    let mut args = env::args_os();
    let executable = args.next().unwrap_or_else(|| OsString::from("server"));
    let command = args.next();
    let mode = DatabaseMode::from_env()?;

    match command.as_deref().and_then(|value| value.to_str()) {
        Some("server") => {
            let database = DatabaseRuntime::start(mode).await?;
            db::migrate(&database.pool).await?;
            run_server(
                database.pool.clone(),
                &database.config,
                database.postgres_binary_dir.as_deref(),
            )
            .await?;
        }
        Some("migrate") => {
            let database = DatabaseRuntime::start(mode).await?;
            db::migrate(&database.pool).await?;
            info!("database migrations completed");
        }
        Some("psql") => {
            let database = DatabaseRuntime::start(mode).await?;
            run_psql(&database, args.collect()).await?;
        }
        Some("sync-ecb") => {
            let database = DatabaseRuntime::start(mode).await?;
            db::migrate(&database.pool).await?;
            let outcome = EcbImporter::new(database.pool)?.sync_catch_up().await?;
            info!(?outcome, "ECB reference-rate synchronization completed");
        }
        Some("backfill-ecb") => {
            let database = DatabaseRuntime::start(mode).await?;
            db::migrate(&database.pool).await?;
            let through = latest_verifiable_date()?;
            let outcome = EcbImporter::new(database.pool)?
                .import_range(ecb_history_start(), through)
                .await?;
            info!(?outcome, "ECB reference-rate historical backfill completed");
        }
        _ => info!(
            "Usage: {} [server|migrate|psql|sync-ecb|backfill-ecb]",
            executable.to_string_lossy()
        ),
    }

    Ok(())
}

async fn run_psql(
    database: &DatabaseRuntime,
    args: Vec<OsString>,
) -> Result<(), Box<dyn std::error::Error>> {
    let binary = database
        .postgres_binary_dir
        .as_ref()
        .map_or_else(|| std::path::PathBuf::from("psql"), |dir| dir.join("psql"));
    let status = tokio::process::Command::new(&binary)
        .args(args)
        .env("PGHOST", &database.config.host)
        .env("PGPORT", database.config.port.to_string())
        .env("PGUSER", &database.config.username)
        .env("PGPASSWORD", &database.config.password)
        .env("PGDATABASE", &database.config.database_name)
        .status()
        .await
        .map_err(|error| format!("failed to execute {}: {error}", binary.display()))?;
    if !status.success() {
        return Err(format!("{} exited with {status}", binary.display()).into());
    }
    Ok(())
}

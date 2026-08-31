// src/main.rs
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::todo, clippy::panic)]

use dotenvy::dotenv;
use std::ffi::OsString;
use tracing::info;
use tracing_subscriber::EnvFilter;

use server::db::{self, DatabaseMode, DatabaseRuntime};
use server::dump::{self, DumpConfig};
use server::exchange_rates::ecb::{EcbImporter, ecb_history_start, latest_verifiable_date};
use server::{ServerExit, run_server};

mod cli;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .compact()
        .init();

    let command = cli::parse();
    let mode = DatabaseMode::from_env()?;

    match command {
        cli::Command::Server => {
            let mut database = DatabaseRuntime::start_server(mode).await?;
            db::migrate(&database.pool).await?;
            loop {
                match run_server(
                    database.pool.clone(),
                    &database.config,
                    database.postgres_binary_dir.as_deref(),
                    &database.active_database_file,
                    mode,
                )
                .await?
                {
                    ServerExit::Shutdown => break,
                    ServerExit::SwitchDatabase(database_name) => {
                        match database.switch_database(database_name.clone()).await {
                            Ok(()) => info!(database = database_name, "switched active database"),
                            Err(error) => {
                                if let Err(save_error) = db::persist_active_database(
                                    &database.active_database_file,
                                    &database.config.database_name,
                                ) {
                                    tracing::error!(%save_error, "failed to restore saved database selection");
                                }
                                tracing::error!(database = database_name, %error, "database switch failed; restarting with the previous database");
                            }
                        }
                    }
                }
            }
        }
        cli::Command::Migrate => {
            let database = DatabaseRuntime::start(mode).await?;
            db::migrate(&database.pool).await?;
            info!("database migrations completed");
        }
        cli::Command::Psql(arguments) => {
            let database = DatabaseRuntime::start(mode).await?;
            run_psql(&database, arguments).await?;
        }
        cli::Command::Dump => {
            let database = DatabaseRuntime::start(mode).await?;
            let config = DumpConfig::from_env(database.postgres_binary_dir.as_deref());
            let report = dump::run(&config, &database.config).await?;
            println!("{report}");
        }
        cli::Command::Restore(archive) => {
            let database = DatabaseRuntime::start(mode).await?;
            let config = DumpConfig::from_env(database.postgres_binary_dir.as_deref());
            dump::restore(&config, &database.config, &database.pool, &archive).await?;
            println!(
                "Restored {} into database {}",
                archive.display(),
                database.config.database_name
            );
        }
        cli::Command::SyncEcb => {
            let database = DatabaseRuntime::start(mode).await?;
            db::migrate(&database.pool).await?;
            let outcome = EcbImporter::new(database.pool)?.sync_catch_up().await?;
            info!(?outcome, "ECB reference-rate synchronization completed");
        }
        cli::Command::BackfillEcb => {
            let database = DatabaseRuntime::start(mode).await?;
            db::migrate(&database.pool).await?;
            let through = latest_verifiable_date()?;
            let outcome = EcbImporter::new(database.pool)?
                .import_range(ecb_history_start(), through)
                .await?;
            info!(?outcome, "ECB reference-rate historical backfill completed");
        }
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

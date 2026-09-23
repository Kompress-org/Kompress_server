// src/main.rs
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::todo, clippy::panic)]

use dotenvy::dotenv;
use std::ffi::OsString;
use tracing::info;
use tracing_subscriber::EnvFilter;

use server::db::{self, DatabaseMode, DatabaseRuntime};
use server::dump::{self, DumpConfig};
use server::modules::exchange_rates::ecb::{EcbImporter, ecb_history_start, latest_verifiable_date};
use server::run_server;

mod cli;

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .with_writer(std::io::stderr)
        .compact()
        .init();

    let command = cli::parse();
    #[cfg(feature = "remote-access-netbird")]
    if let cli::Command::Netbird(action) = &command {
        server::remote_access_netbird::run_cli(action).await?;
        return Ok(());
    }
    #[cfg(feature = "remote-access-netbird")]
    if matches!(&command, cli::Command::Server) && server::remote_access_netbird::config::enabled()? {
        let listen = server::remote_access_netbird::config::listener_from_env()?;
        server::remote_access_netbird::inspect_startup(listen).await?;
    }
    let mode = DatabaseMode::from_env()?;

    match command {
        #[cfg(feature = "remote-access-netbird")]
        cli::Command::Netbird(action) => server::remote_access_netbird::run_cli(&action).await?,
        cli::Command::Server => {
            let database = DatabaseRuntime::start(mode).await?;
            db::migrate(&database.pool).await?;
            run_server(
                database.pool.clone(),
                &database.config,
                database.postgres_binary_dir.as_deref(),
                mode,
            )
            .await?;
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
        cli::Command::ResetServerIdentity(expected) => {
            let database = DatabaseRuntime::start(mode).await?;
            db::migrate(&database.pool).await?;
            let id = server::connection_management::maintenance::reset_identity(&database.pool, expected).await?;
            println!("New server identity: {id}. Copied sessions have been revoked.");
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

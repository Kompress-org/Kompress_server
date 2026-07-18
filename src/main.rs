// src/main.rs
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::todo, clippy::panic)]

use dotenvy::dotenv;
use std::env;
use tracing::info;
use tracing_subscriber::EnvFilter;

use server::db;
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

    #[allow(clippy::expect_used)]
    let db_config = db::DatabaseConfig::from_env()
        .expect("Failed to load database configuration from environment");
    let db_pool = db::create_pool(&db_config).await?;

    match env::args().nth(1).as_deref() {
        Some("server") => run_server(db_pool, &db_config).await?,
        Some("sync-ecb") => {
            let outcome = EcbImporter::new(db_pool)?.sync_catch_up().await?;
            info!(?outcome, "ECB reference-rate synchronization completed");
        }
        Some("backfill-ecb") => {
            let through = latest_verifiable_date()?;
            let outcome = EcbImporter::new(db_pool)?
                .import_range(ecb_history_start(), through)
                .await?;
            info!(?outcome, "ECB reference-rate historical backfill completed");
        }
        _ => info!("Usage: cargo run -- [server|sync-ecb|backfill-ecb]"),
    }

    Ok(())
}

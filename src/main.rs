// src/main.rs
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::todo, clippy::panic)]

use std::env;
use dotenvy::dotenv;
use tracing_subscriber::EnvFilter;
use tracing::info;

use server::run_server;
use server::db;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .compact()
        .init();

    let db_config = db::DatabaseConfig::from_env();
    let db_pool = db::create_pool(&db_config).await?;

    match env::args().nth(1).as_deref() {
        Some("server") => run_server(db_pool).await?,
        _ => info!("Usage: cargo run -- [server|client]"),
    }

    Ok(())
}


// src/main.rs
use std::env;
use dotenvy::dotenv;
use multieko2::db;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenv().ok();

    // Initialize database
    let db_config = db::DatabaseConfig::from_env();
    let db_pool = db::create_pool(&db_config).await?;

    match env::args().nth(1).as_deref() {
        Some("server") => server::run_server(db_pool).await?,
        _ => println!("Usage: cargo run -- [server|client]"),
    }

    Ok(())
}

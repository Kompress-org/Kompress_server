// src/db.rs

pub use sqlx::postgres::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;
use tracing::info;

#[derive(Clone)]
pub struct DatabaseConfig {
    pub username: String,
    pub password: String,
    pub host: String,
    pub port: u16,
    pub database_name: String,
    pub max_connections: u32,
}

/// Written by hand so the password cannot reach a log through a derived
/// `Debug`, which is otherwise one stray `{:?}` away.
impl std::fmt::Debug for DatabaseConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DatabaseConfig")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database_name", &self.database_name)
            .field("max_connections", &self.max_connections)
            .finish()
    }
}

impl DatabaseConfig {
    pub fn from_env() -> Result<Self, String> {
        let username =
            std::env::var("RUST_DB_USER").map_err(|_| "RUST_DB_USER must be set".to_string())?;
        let password = std::env::var("RUST_DB_PASSWORD")
            .map_err(|_| "RUST_DB_PASSWORD must be set".to_string())?;
        let host =
            std::env::var("RUST_DB_HOST").map_err(|_| "RUST_DB_HOST must be set".to_string())?;
        let port = std::env::var("RUST_DB_PORT")
            .map_err(|_| "RUST_DB_PORT must be set".to_string())?
            .parse()
            .map_err(|_| "RUST_DB_PORT must be a valid port number".to_string())?;
        let database_name =
            std::env::var("RUST_DB_NAME").map_err(|_| "RUST_DB_NAME must be set".to_string())?;

        Ok(Self {
            username,
            password,
            host,
            port,
            database_name,
            max_connections: 5,
        })
    }

    pub fn connection_string(&self) -> String {
        format!(
            "postgres://{}:{}@{}:{}/{}",
            self.username, self.password, self.host, self.port, self.database_name
        )
    }
}

pub async fn create_pool(config: &DatabaseConfig) -> Result<PgPool, sqlx::Error> {
    let conn_str = config.connection_string();
    info!(
        "Connecting to database {} at {}:{} as {}",
        config.database_name, config.host, config.port, config.username
    );
    PgPoolOptions::new()
        .max_connections(config.max_connections)
        .acquire_timeout(Duration::from_secs(3))
        .connect(&conn_str)
        .await
}

pub async fn check_connection(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT 1").execute(pool).await?;
    Ok(())
}

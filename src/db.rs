pub use sqlx::postgres::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tracing::{info, warn};

#[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
use postgresql_embedded::{PostgreSQL, SettingsBuilder, Status};

pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!();

const RESERVED_DATABASES: [&str; 3] = ["postgres", "template0", "template1"];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DatabaseMode {
    Embedded,
    External,
}

impl DatabaseMode {
    pub fn from_env() -> Result<Self, String> {
        match std::env::var("RUST_DB_MODE").ok().as_deref() {
            Some("embedded") => {
                #[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
                {
                    Ok(Self::Embedded)
                }
                #[cfg(not(any(feature = "embedded-postgres", feature = "portable-postgres")))]
                {
                    Err("RUST_DB_MODE=embedded requires the embedded-postgres feature".to_string())
                }
            }
            Some("external") => Ok(Self::External),
            Some(value) => Err(format!(
                "RUST_DB_MODE must be embedded or external, got {value}"
            )),
            None => {
                #[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
                {
                    Ok(Self::Embedded)
                }
                #[cfg(not(any(feature = "embedded-postgres", feature = "portable-postgres")))]
                {
                    Ok(Self::External)
                }
            }
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Embedded => "embedded",
            Self::External => "external",
        }
    }
}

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
        let port = parse_env("RUST_DB_PORT", None)?;
        let database_name =
            std::env::var("RUST_DB_NAME").map_err(|_| "RUST_DB_NAME must be set".to_string())?;

        Ok(Self {
            username,
            password,
            host,
            port,
            database_name,
            max_connections: max_connections()?,
        })
    }

    pub fn connection_string(&self) -> String {
        format!(
            "postgres://{}:{}@{}:{}/{}",
            self.username, self.password, self.host, self.port, self.database_name
        )
    }

    pub fn for_database(&self, database_name: String) -> Self {
        let mut config = self.clone();
        config.database_name = database_name;
        config
    }
}

pub fn is_valid_managed_database_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 63 || RESERVED_DATABASES.contains(&name) {
        return false;
    }
    let mut characters = name.chars();
    characters
        .next()
        .is_some_and(|character| character.is_ascii_lowercase())
        && characters.all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '_'
        })
}

pub fn persist_active_database(path: &Path, database_name: &str) -> Result<(), std::io::Error> {
    if !is_valid_managed_database_name(database_name) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid managed database name",
        ));
    }
    let parent = path.parent().filter(|parent| !parent.as_os_str().is_empty());
    if let Some(parent) = parent {
        std::fs::create_dir_all(parent)?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(database_name.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_all()
}

fn active_database_file(mode: DatabaseMode) -> Result<PathBuf, String> {
    if let Some(path) = std::env::var_os("KOMP_AC_ACTIVE_DATABASE_FILE") {
        return Ok(path.into());
    }
    if mode == DatabaseMode::Embedded {
        #[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
        {
            return Ok(embedded_root()?.join("active_database"));
        }
        #[cfg(not(any(feature = "embedded-postgres", feature = "portable-postgres")))]
        {
            return Err("this binary was built without embedded PostgreSQL".to_string());
        }
    }
    if let Some(path) = std::env::var_os("KOMP_AC_SERVER_STATE_DIR") {
        return Ok(PathBuf::from(path).join("active_database"));
    }
    if let Some(path) = std::env::var_os("XDG_STATE_HOME") {
        return Ok(PathBuf::from(path).join("komp_ac/server/active_database"));
    }
    if let Some(path) = std::env::var_os("HOME") {
        return Ok(PathBuf::from(path).join(".local/state/komp_ac/server/active_database"));
    }
    std::env::current_dir()
        .map(|path| path.join(".komp_ac/server/active_database"))
        .map_err(|error| format!("failed to locate server state directory: {error}"))
}

fn read_active_database(path: &Path) -> Result<Option<String>, String> {
    let contents = match std::fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(format!(
                "failed to read {}: {error}",
                path.display()
            ));
        }
    };
    let database_name = contents.trim();
    if !is_valid_managed_database_name(database_name) {
        return Err(format!(
            "{} contains an invalid database name",
            path.display()
        ));
    }
    Ok(Some(database_name.to_string()))
}

async fn connect_selected_or_configured(
    configured: DatabaseConfig,
    active_database_file: &Path,
) -> Result<(DatabaseConfig, PgPool), Box<dyn std::error::Error>> {
    let mut repair_selection = false;
    match read_active_database(active_database_file) {
        Ok(Some(selected)) if selected != configured.database_name => {
            let candidate = configured.for_database(selected.clone());
            match create_pool(&candidate).await {
                Ok(pool) => return Ok((candidate, pool)),
                Err(error) => {
                    repair_selection = true;
                    warn!(
                        database = selected,
                        %error,
                        "saved database is unavailable; using configured database"
                    );
                }
            }
        }
        Ok(_) => {}
        Err(error) => {
            repair_selection = true;
            warn!(%error, "saved database selection is invalid; using configured database");
        }
    }
    let pool = create_pool(&configured).await?;
    if repair_selection && is_valid_managed_database_name(&configured.database_name) {
        if let Err(error) = persist_active_database(active_database_file, &configured.database_name)
        {
            warn!(%error, "failed to repair saved database selection");
        }
    }
    Ok((configured, pool))
}

pub struct DatabaseRuntime {
    pub pool: PgPool,
    pub config: DatabaseConfig,
    pub postgres_binary_dir: Option<PathBuf>,
    pub active_database_file: PathBuf,
    #[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
    _embedded: Option<PostgreSQL>,
}

impl DatabaseRuntime {
    pub async fn start(mode: DatabaseMode) -> Result<Self, Box<dyn std::error::Error>> {
        Self::start_with_selection(mode, false).await
    }

    pub async fn start_server(mode: DatabaseMode) -> Result<Self, Box<dyn std::error::Error>> {
        Self::start_with_selection(mode, true).await
    }

    async fn start_with_selection(
        mode: DatabaseMode,
        use_saved_selection: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        match mode {
            DatabaseMode::External => {
                let configured = DatabaseConfig::from_env()?;
                let active_database_file = active_database_file(DatabaseMode::External)?;
                let (config, pool) = if use_saved_selection {
                    connect_selected_or_configured(configured, &active_database_file).await?
                } else {
                    let pool = create_pool(&configured).await?;
                    (configured, pool)
                };
                Ok(Self {
                    pool,
                    config,
                    postgres_binary_dir: None,
                    active_database_file,
                    #[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
                    _embedded: None,
                })
            }
            DatabaseMode::Embedded => {
                #[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
                {
                    Self::start_embedded(use_saved_selection).await
                }
                #[cfg(not(any(feature = "embedded-postgres", feature = "portable-postgres")))]
                {
                    Err("this binary was built without embedded PostgreSQL".into())
                }
            }
        }
    }

    pub async fn switch_database(&mut self, database_name: String) -> Result<(), sqlx::Error> {
        let config = self.config.for_database(database_name);
        let pool = create_pool(&config).await?;
        check_connection(&pool).await?;
        self.pool.close().await;
        self.pool = pool;
        self.config = config;
        Ok(())
    }

    #[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
    async fn start_embedded(
        use_saved_selection: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (settings, database_name, max_connections) = embedded_settings()?;
        let active_database_file = active_database_file(DatabaseMode::Embedded)?;
        let mut postgresql = PostgreSQL::new(settings);
        #[cfg(feature = "portable-postgres")]
        install_portable_postgres(&postgresql.settings().installation_dir)?;

        // A separately invoked `server psql` may attach to the database owned
        // by the running server. Do not let this PostgreSQL handle stop a
        // process it did not start when it is dropped.
        let already_running = postgresql.status() == Status::Started;
        if already_running {
            let settings = postgresql.settings().clone();
            std::mem::forget(postgresql);
            let configured = config_from_embedded(&settings, database_name, max_connections);
            let (config, pool) = if use_saved_selection {
                connect_selected_or_configured(configured, &active_database_file).await?
            } else {
                let pool = create_pool(&configured).await?;
                (configured, pool)
            };
            return Ok(Self {
                pool,
                config,
                postgres_binary_dir: Some(settings.binary_dir()),
                active_database_file,
                _embedded: None,
            });
        }

        postgresql.setup().await?;
        postgresql.start().await?;
        if !postgresql.database_exists(&database_name).await? {
            postgresql.create_database(&database_name).await?;
        }

        let settings = postgresql.settings().clone();
        let configured = config_from_embedded(&settings, database_name, max_connections);
        let (config, pool) = if use_saved_selection {
            connect_selected_or_configured(configured, &active_database_file).await?
        } else {
            let pool = create_pool(&configured).await?;
            (configured, pool)
        };
        Ok(Self {
            pool,
            config,
            postgres_binary_dir: Some(settings.binary_dir()),
            active_database_file,
            _embedded: Some(postgresql),
        })
    }
}

pub async fn migrate(pool: &PgPool) -> Result<(), sqlx::migrate::MigrateError> {
    MIGRATOR.run(pool).await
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

fn max_connections() -> Result<u32, String> {
    parse_env("RUST_DB_MAX_CONNECTIONS", Some(5))
}

fn parse_env<T>(name: &str, default: Option<T>) -> Result<T, String>
where
    T: std::str::FromStr,
{
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| format!("{name} must contain a valid value")),
        Err(std::env::VarError::NotPresent) => {
            default.ok_or_else(|| format!("{name} must be set"))
        }
        Err(error) => Err(format!("failed to read {name}: {error}")),
    }
}

#[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
fn embedded_settings(
) -> Result<(postgresql_embedded::Settings, String, u32), Box<dyn std::error::Error>> {
    let root = embedded_root()?;
    std::fs::create_dir_all(&root)?;

    let password_file = root.join("postgres.password");
    let password = embedded_password(&password_file)?;
    let username = std::env::var("RUST_DB_USER").unwrap_or_else(|_| "postgres".to_string());
    if username != "postgres" {
        return Err("embedded PostgreSQL currently requires RUST_DB_USER=postgres".into());
    }

    let host = std::env::var("RUST_DB_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = parse_env("RUST_DB_PORT", Some(5433))?;
    let database_name =
        std::env::var("RUST_DB_NAME").unwrap_or_else(|_| "komp_ac".to_string());
    let settings = SettingsBuilder::new();
    #[cfg(feature = "portable-postgres")]
    let settings = settings
        .installation_dir(
            root.join("installation")
                .join(env!("KOMP_AC_POSTGRESQL_VERSION")),
        )
        .trust_installation_dir(true);
    #[cfg(not(feature = "portable-postgres"))]
    let settings = settings.installation_dir(root.join("installation"));
    let settings = settings
        .data_dir(root.join("data"))
        .password_file(password_file)
        .host(host)
        .port(port)
        .username(username)
        .password(password)
        .temporary(false)
        .timeout(Some(Duration::from_secs(30)))
        .build();

    Ok((settings, database_name, max_connections()?))
}

#[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
fn embedded_root() -> Result<PathBuf, String> {
    if let Some(path) = std::env::var_os("KOMP_AC_POSTGRES_DIR") {
        return Ok(path.into());
    }
    if let Some(path) = std::env::var_os("XDG_DATA_HOME") {
        return Ok(PathBuf::from(path).join("komp_ac/postgresql"));
    }
    if let Some(path) = std::env::var_os("HOME") {
        return Ok(PathBuf::from(path).join(".local/share/komp_ac/postgresql"));
    }
    Err("KOMP_AC_POSTGRES_DIR must be set when no user data directory is available".to_string())
}

#[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
fn embedded_password(path: &Path) -> Result<String, Box<dyn std::error::Error>> {
    if path.exists() {
        let password = std::fs::read_to_string(path)?;
        let password = password.trim().to_string();
        if password.is_empty() {
            return Err(format!("embedded PostgreSQL password file {} is empty", path.display()).into());
        }
        return Ok(password);
    }

    let password = std::env::var("RUST_DB_PASSWORD")
        .unwrap_or_else(|_| format!("{}{}", uuid::Uuid::new_v4(), uuid::Uuid::new_v4()));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)?.write_all(password.as_bytes())?;
    Ok(password)
}

#[cfg(any(feature = "embedded-postgres", feature = "portable-postgres"))]
fn config_from_embedded(
    settings: &postgresql_embedded::Settings,
    database_name: String,
    max_connections: u32,
) -> DatabaseConfig {
    DatabaseConfig {
        username: settings.username.clone(),
        password: settings.password.clone(),
        host: settings.host.clone(),
        port: settings.port,
        database_name,
        max_connections,
    }
}

#[cfg(feature = "portable-postgres")]
fn install_portable_postgres(installation_dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    if installation_dir.exists() {
        return Ok(());
    }

    let parent = installation_dir
        .parent()
        .ok_or("portable PostgreSQL installation directory has no parent")?;
    std::fs::create_dir_all(parent)?;

    let staging = tempfile::tempdir_in(parent)?;
    let decoder = flate2::read::GzDecoder::new(std::io::Cursor::new(include_bytes!(env!(
        "KOMP_AC_POSTGRESQL_ARCHIVE"
    ))));
    let mut archive = tar::Archive::new(decoder);
    archive.unpack(staging.path())?;

    let extracted = staging.path().join("postgresql");
    if !extracted.join("bin/postgres").is_file() {
        return Err("portable PostgreSQL archive does not contain bin/postgres".into());
    }

    match std::fs::rename(extracted, installation_dir) {
        Ok(()) => Ok(()),
        Err(_error) if installation_dir.exists() => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_binary_contains_migrations() {
        assert!(MIGRATOR.iter().next().is_some());
    }

    #[test]
    fn database_debug_output_redacts_password() {
        let config = DatabaseConfig {
            username: "postgres".to_string(),
            password: "do-not-print-this".to_string(),
            host: "localhost".to_string(),
            port: 5432,
            database_name: "komp_ac".to_string(),
            max_connections: 5,
        };

        let output = format!("{config:?}");
        assert!(!output.contains("do-not-print-this"));
        assert!(output.contains("<redacted>"));
    }
}

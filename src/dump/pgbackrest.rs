use super::process::ProcessOutput;
use crate::db::DatabaseConfig;
use common::proto::kompress::backup::PgBackRestSettings;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};
use tonic::Status;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct Settings {
    pub enabled: bool,
    pub repository_path: String,
    pub stanza: String,
    pub retention_full: u32,
}

impl Settings {
    pub fn from_request(request: PgBackRestSettings) -> Result<Self, Status> {
        let settings = Self {
            enabled: request.enabled,
            repository_path: request.repository_path,
            stanza: request.stanza,
            retention_full: request.retention_full,
        };
        settings.validate().map_err(Status::invalid_argument)?;
        Ok(settings)
    }

    pub fn response(&self) -> PgBackRestSettings {
        PgBackRestSettings {
            enabled: self.enabled,
            repository_path: self.repository_path.clone(),
            stanza: self.stanza.clone(),
            retention_full: self.retention_full,
        }
    }

    fn validate(&self) -> Result<(), String> {
        ini_value(&self.repository_path)?;
        let path = Path::new(&self.repository_path);
        if !path.is_absolute()
            || path.parent().is_none()
            || path
                .components()
                .any(|part| matches!(part, Component::ParentDir))
        {
            return Err("The backup folder must be an absolute server path other than /, without .. components".into());
        }
        if self.stanza.is_empty()
            || self.stanza.len() > 64
            || !self
                .stanza
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            return Err(
                "The stanza must contain 1–64 letters, digits, underscores or hyphens".into(),
            );
        }
        if !(1..=999).contains(&self.retention_full) {
            return Err("Keep between 1 and 999 full backups".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(super) struct PgBackRestConfig {
    pub settings: Settings,
    pub binary: String,
    config_path: PathBuf,
    directory: PathBuf,
    postgres_binary_dir: Option<PathBuf>,
}

impl PgBackRestConfig {
    pub fn from_env(
        postgres_binary_dir: Option<&Path>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let directory = std::env::var_os("PGBACKREST_SETTINGS_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data/pgbackrest"));
        let directory = std::path::absolute(directory)?;
        ini_value(&directory.to_string_lossy())?;
        let settings = match std::fs::read(directory.join("settings.json")) {
            Ok(bytes) => serde_json::from_slice::<Settings>(&bytes)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Settings {
                enabled: false,
                repository_path: directory.join("repository").display().to_string(),
                stanza: "kompress".into(),
                retention_full: 2,
            },
            Err(error) => return Err(error.into()),
        };
        settings.validate()?;
        let config_path = directory.join("pgbackrest.conf");
        Ok(Self {
            settings,
            binary: std::env::var("PGBACKREST_BIN").unwrap_or_else(|_| "pgbackrest".into()),
            config_path,
            directory,
            postgres_binary_dir: postgres_binary_dir.map(Path::to_path_buf),
        })
    }

    pub fn require_enabled(&self) -> Result<(), Status> {
        if !self.settings.enabled {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-566eac29fcb4",
            ));
        }
        Ok(())
    }

    pub fn base_args(&self) -> Vec<String> {
        vec![
            format!("--config={}", self.config_path.display()),
            format!("--stanza={}", self.settings.stanza),
        ]
    }

    pub async fn save(&mut self, settings: Settings) -> Result<(), Status> {
        settings.validate().map_err(Status::invalid_argument)?;
        tokio::fs::create_dir_all(&self.directory)
            .await
            .map_err(crate::error::internal)?;
        let bytes = serde_json::to_vec_pretty(&settings).map_err(crate::error::internal)?;
        atomic_write(self.directory.join("settings.json"), bytes)
            .await
            .map_err(crate::error::internal)?;
        self.settings = settings;
        self.config_path = self.directory.join("pgbackrest.conf");
        Ok(())
    }

    pub async fn setup(
        &mut self,
        pool: &PgPool,
        database: &DatabaseConfig,
    ) -> Result<String, String> {
        if !database.host.starts_with('/')
            && !database.host.eq_ignore_ascii_case("localhost")
            && !database
                .host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|address| address.is_loopback())
        {
            return Err(
                "Automatic pgBackRest setup requires PostgreSQL on the same host as the server"
                    .into(),
            );
        }
        let binary = executable(&self.binary)?;
        let (connected_database, superuser) = sqlx::query_as::<_, (String, bool)>(
            "SELECT current_database(), current_setting('is_superuser')::boolean",
        )
        .fetch_one(pool)
        .await
        .map_err(|error| error.to_string())?;
        if connected_database != database.database_name {
            return Err("The active database does not match the server configuration".into());
        }
        if !superuser {
            return Err("Automatic setup requires a PostgreSQL superuser connection to configure WAL archiving".into());
        }
        let (database_data_directory, socket_directories, archive_mode, wal_level, archive_library) =
            sqlx::query_as::<_, (String, String, String, String, String)>(
                "SELECT current_setting('data_directory'), current_setting('unix_socket_directories'),
                        current_setting('archive_mode'), current_setting('wal_level'),
                        coalesce(current_setting('archive_library', true), '')",
            ).fetch_one(pool).await.map_err(|error| error.to_string())?;
        if !archive_library.is_empty() {
            return Err("PostgreSQL already uses an archive library. Remove that configuration before setting up pgBackRest".into());
        }
        ini_value(&database_data_directory)?;
        let data_directory = tokio::fs::canonicalize(&database_data_directory)
            .await
            .map_err(|error| {
                format!("The server cannot access the PostgreSQL data directory: {error}")
            })?;
        ini_value(&data_directory.to_string_lossy())?;
        ini_value(&database.username)?;
        ini_value(&database.database_name)?;
        let socket = socket_directories
            .split(',')
            .map(str::trim)
            .find(|socket| !socket.is_empty() && Path::new(socket).is_dir())
            .ok_or("No local PostgreSQL socket directory is accessible to the server")?;
        ini_value(socket)?;
        let repository = prospective_directory(Path::new(&self.settings.repository_path)).await?;
        if repository.starts_with(&data_directory) || data_directory.starts_with(&repository) {
            return Err(
                "The backup folder must be separate from the PostgreSQL data directory".into(),
            );
        }
        tokio::fs::create_dir_all(&repository)
            .await
            .map_err(|error| format!("Cannot create backup folder: {error}"))?;
        let repository = tokio::fs::canonicalize(repository)
            .await
            .map_err(|error| error.to_string())?;
        if repository.starts_with(&data_directory) || data_directory.starts_with(&repository) {
            return Err(
                "The backup folder must be separate from the PostgreSQL data directory".into(),
            );
        }
        ini_value(&repository.to_string_lossy())?;
        for directory in [self.directory.join("log"), self.directory.join("lock")] {
            tokio::fs::create_dir_all(directory)
                .await
                .map_err(|error| error.to_string())?;
        }
        let config = format!(
            "[global]\nrepo1-path={}\nrepo1-retention-full={}\nlog-path={}\nlock-path={}\nlog-level-console=info\n\n[{}]\npg1-path={}\npg1-port={}\npg1-user={}\npg1-database={}\npg1-socket-path={}\n",
            repository.display(),
            self.settings.retention_full,
            self.directory.join("log").display(),
            self.directory.join("lock").display(),
            self.settings.stanza,
            database_data_directory,
            database.port,
            database.username,
            database.database_name,
            socket,
        );
        let setup_path = self.directory.join("pgbackrest.setup.conf");
        atomic_write(setup_path.clone(), config.into_bytes())
            .await
            .map_err(|error| error.to_string())?;
        let prepared = async {
            let args = vec![
                format!("--config={}", setup_path.display()),
                format!("--stanza={}", self.settings.stanza),
                "stanza-create".into(),
            ];
            let stanza = run(&binary, args, &database.password).await?;
            if !stanza.success {
                return Err(crate::i18n::text_args(
                    "server-template-9768c3efce6f",
                    &[("v0", format!("{}", stanza.combined_output))],
                ));
            }
            tokio::fs::rename(&setup_path, &self.config_path)
                .await
                .map_err(|error| error.to_string())?;
            Ok(stanza)
        }
        .await;
        if prepared.is_err() {
            let _ = tokio::fs::remove_file(&setup_path).await;
        }
        let stanza = prepared?;
        let command = format!(
            "{} --config={} --stanza={} archive-push %p",
            archive_argument(&binary),
            archive_argument(&self.config_path.to_string_lossy()),
            archive_argument(&self.settings.stanza)
        );
        let command = sql_literal(&command);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER SYSTEM SET archive_command = {command}"
        )))
        .execute(pool)
        .await
        .map_err(|error| format!("Cannot configure WAL archiving: {error}"))?;
        if archive_mode != "on" {
            sqlx::query("ALTER SYSTEM SET archive_mode = 'on'")
                .execute(pool)
                .await
                .map_err(|error| format!("Cannot enable WAL archiving: {error}"))?;
        }
        if wal_level == "minimal" {
            sqlx::query("ALTER SYSTEM SET wal_level = 'replica'")
                .execute(pool)
                .await
                .map_err(|error| format!("Cannot configure WAL level: {error}"))?;
        }
        sqlx::query("SELECT pg_reload_conf()")
            .execute(pool)
            .await
            .map_err(|error| error.to_string())?;
        if archive_mode != "on" || wal_level == "minimal" {
            let Some(binary_directory) = &self.postgres_binary_dir else {
                return Err("Configuration and stanza are saved. This externally managed PostgreSQL must restart to activate WAL archiving. After restarting PostgreSQL, click Set up and enable again. Backups remain disabled until the check passes.".into());
            };
            let restarted = run(
                &binary_directory.join("pg_ctl").to_string_lossy(),
                vec![
                    "restart".into(),
                    "-D".into(),
                    data_directory.display().to_string(),
                    "-m".into(),
                    "fast".into(),
                    "-w".into(),
                    "-t".into(),
                    "60".into(),
                    "-l".into(),
                    self.directory
                        .join("log/postgresql-restart.log")
                        .display()
                        .to_string(),
                ],
                &database.password,
            )
            .await?;
            if !restarted.success {
                return Err(crate::i18n::text_args(
                    "server-template-a5c249ae3083",
                    &[("v0", format!("{}", restarted.combined_output))],
                ));
            }
        }
        let mut args = self.base_args();
        args.push("check".into());
        let check = run(&binary, args, &database.password).await?;
        if !check.success {
            return Err(crate::i18n::text_args(
                "server-template-5578759cef23",
                &[("v0", format!("{}", check.combined_output))],
            ));
        }
        let mut settings = self.settings.clone();
        settings.enabled = true;
        self.save(settings)
            .await
            .map_err(|error| error.message().to_string())?;
        Ok(crate::i18n::text_args(
            "server-detail-23345a96ecbe",
            &[
                ("v0", format!("{}", stanza.combined_output)),
                ("v1", format!("{}", check.combined_output)),
            ],
        ))
    }
}

async fn prospective_directory(path: &Path) -> Result<PathBuf, String> {
    let mut ancestor = path;
    let mut missing = Vec::new();
    loop {
        match tokio::fs::canonicalize(ancestor).await {
            Ok(mut resolved) => {
                for component in missing.into_iter().rev() {
                    resolved.push(component);
                }
                return Ok(resolved);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                missing.push(ancestor.file_name().ok_or("Invalid backup folder")?);
                ancestor = ancestor.parent().ok_or("Invalid backup folder")?;
            }
            Err(error) => {
                return Err(crate::i18n::text_args(
                    "server-template-8baeccab4cc7",
                    &[("detail0", format!("{}", error))],
                ));
            }
        }
    }
}

async fn run(binary: &str, args: Vec<String>, password: &str) -> Result<ProcessOutput, String> {
    let mut command = tokio::process::Command::new(binary);
    command
        .args(args)
        .env("PGPASSWORD", password)
        .env("PGCONNECT_TIMEOUT", "10")
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(std::time::Duration::from_secs(120), command.output())
        .await
        .map_err(|_| "Setup command timed out after 120 seconds".to_string())?
        .map_err(|error| format!("Cannot run setup command: {error}"))?;
    Ok(ProcessOutput {
        success: output.status.success(),
        combined_output: format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    })
}

fn ini_value(value: &str) -> Result<(), String> {
    if value.is_empty()
        || value.trim() != value
        || value
            .chars()
            .any(|c| c.is_control() || matches!(c, '#' | ';'))
    {
        return Err("Configuration values cannot be empty or contain control characters, #, ; or surrounding whitespace".into());
    }
    Ok(())
}

fn archive_argument(value: &str) -> String {
    format!("'{}'", value.replace('%', "%%").replace('\'', "'\"'\"'"))
}

fn sql_literal(value: &str) -> String {
    format!("E'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

fn executable(binary: &str) -> Result<String, String> {
    let paths = if Path::new(binary).components().count() > 1 {
        vec![PathBuf::from(binary)]
    } else {
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
            .map(|directory| directory.join(binary))
            .collect()
    };
    for path in paths {
        if let Ok(metadata) = path.metadata() {
            if metadata.is_file() && metadata.permissions().mode() & 0o111 != 0 {
                return std::fs::canonicalize(path)
                    .map(|path| path.display().to_string())
                    .map_err(|error| error.to_string());
            }
        }
    }
    Err("pgBackRest is not installed or executable on the server. Install it on the server host, then retry setup.".into())
}

async fn atomic_write(path: PathBuf, bytes: Vec<u8>) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || common::atomic_file::write_private(&path, &bytes)).await?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> Settings {
        Settings {
            enabled: false,
            repository_path: "/backups/kompress".into(),
            stanza: "kompress".into(),
            retention_full: 2,
        }
    }

    #[test]
    fn rejects_config_injection_and_invalid_retention() {
        let mut candidate = settings();
        assert!(candidate.validate().is_ok());
        candidate.repository_path = "/backups\nrepo1-host=other".into();
        assert!(candidate.validate().is_err());
        candidate = settings();
        candidate.stanza = "x]\n[global".into();
        assert!(candidate.validate().is_err());
        candidate = settings();
        candidate.retention_full = 0;
        assert!(candidate.validate().is_err());
        candidate = settings();
        candidate.repository_path = "/backups/../postgres".into();
        assert!(candidate.validate().is_err());
    }

    #[test]
    fn archive_arguments_quote_shell_metacharacters_and_escape_postgres_placeholders() {
        assert_eq!(
            archive_argument("/path/a'b %p $(id)"),
            "'/path/a'\"'\"'b %%p $(id)'"
        );
        assert_eq!(sql_literal("a'b\\c"), "E'a''b\\\\c'");
    }

    #[test]
    fn persisted_settings_round_trip_and_validate() {
        let original = settings();
        let saved = serde_json::to_vec(&original).unwrap();
        let loaded: Settings = serde_json::from_slice(&saved).unwrap();
        assert_eq!(original, loaded);
        assert!(loaded.validate().is_ok());
        assert_eq!(Settings::from_request(loaded.response()).unwrap(), original);
    }

    #[tokio::test]
    async fn saved_settings_replace_the_previous_file_and_stay_private() {
        let directory = tempfile::tempdir().unwrap();
        let mut config = PgBackRestConfig {
            settings: settings(),
            binary: "pgbackrest".into(),
            config_path: directory.path().join("pgbackrest.conf"),
            directory: directory.path().to_path_buf(),
            postgres_binary_dir: None,
        };
        config.save(settings()).await.unwrap();
        let mut changed = settings();
        changed.retention_full = 7;
        config.save(changed.clone()).await.unwrap();

        let path = directory.path().join("settings.json");
        let saved: Settings = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved, changed);
        let mode = std::fs::metadata(path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn saving_replaces_a_link_and_leaves_the_settings_behind_it() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("elsewhere.json");
        std::fs::write(&target, "not ours").unwrap();
        let path = directory.path().join("settings.json");
        std::os::unix::fs::symlink(&target, &path).unwrap();
        let mut config = PgBackRestConfig {
            settings: settings(),
            binary: "pgbackrest".into(),
            config_path: directory.path().join("pgbackrest.conf"),
            directory: directory.path().to_path_buf(),
            postgres_binary_dir: None,
        };
        config.save(settings()).await.unwrap();
        assert!(!path.is_symlink());
        assert_eq!(std::fs::read_to_string(target).unwrap(), "not ours");
        let saved: Settings = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(saved, settings());
    }
}

use crate::auth::rbac;
use crate::db::{DatabaseConfig, DatabaseMode};
use crate::dump::pgbackrest::{PgBackRestConfig, Settings};
use crate::dump::process::{self, ProcessOutput};
use crate::dump::{self, DumpConfig};
use common::proto::kompress::{
    backup::{
        BackupInfoResponse, BackupOperationResponse, BackupType, CreateDatabaseRequest,
        DatabaseDumpInfo, DatabaseInfo, DatabaseRequest, GetOperationStatusRequest,
        ListDatabaseDumpsResponse, ListDatabasesResponse, OperationKind, OperationStatus,
        PgBackRestSettings, RestoreDatabaseRequest, StartBackupRequest,
        backup_service_server::BackupService,
    },
    common::Empty,
};
use sqlx::PgPool;
use std::{
    collections::HashMap,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct BackupServiceImpl {
    state: Arc<BackupState>,
    db_pool: PgPool,
    /// Read only for the company sync status; never dumped or restored.
    data_pool: PgPool,
    archive_pool: PgPool,
    database_mode: DatabaseMode,
}

#[derive(Debug)]
struct BackupState {
    operations: Mutex<HashMap<String, BackupOperationResponse>>,
    running_operation: Mutex<Option<String>>,
    database_admin_operation: Arc<Mutex<()>>,
    config: Mutex<PgBackRestConfig>,
    dump_config: DumpConfig,
    /// The credentials this server's pool was built from. A dump has to target
    /// the database the server is actually running on, so it reuses this rather
    /// than reading the environment a second time.
    database: DatabaseConfig,
}

/// What a running operation executes. Backups and checks shell out to a single
/// pgBackRest process; a dump is a sequence of steps this server performs.
#[derive(Debug)]
enum OperationJob {
    PgBackRest { binary: String, args: Vec<String> },
    PgDump { database: DatabaseConfig },
    PgBackRestSetup { pool: PgPool },
}

#[derive(Debug)]
struct DumpDirectoryDiagnostics {
    path: String,
    exists: bool,
    readable: bool,
    writable: bool,
    permissions: String,
    owner: String,
}

#[derive(Debug)]
struct DatabaseStorageDiagnostics {
    data_directory: String,
    user: String,
    owner: String,
    user_owns_database: bool,
    user_can_connect: bool,
    user_can_create_database: bool,
    default_tablespace: String,
}

impl BackupServiceImpl {
    pub fn new(
        db_pool: PgPool,
        data_pool: PgPool,
        archive_pool: PgPool,
        database: &DatabaseConfig,
        postgres_binary_dir: Option<&Path>,
        database_mode: DatabaseMode,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            db_pool,
            data_pool,
            archive_pool,
            database_mode,
            state: Arc::new(BackupState {
                operations: Mutex::new(HashMap::new()),
                running_operation: Mutex::new(None),
                database_admin_operation: Arc::new(Mutex::new(())),
                config: Mutex::new(PgBackRestConfig::from_env(postgres_binary_dir)?),
                dump_config: DumpConfig::from_env(postgres_binary_dir),
                database: database.clone(),
            }),
        })
    }
}

async fn inspect_dump_directory(configured_path: &Path) -> DumpDirectoryDiagnostics {
    let absolute_path = if configured_path.is_absolute() {
        configured_path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|directory| directory.join(configured_path))
            .unwrap_or_else(|_| PathBuf::from(configured_path))
    };
    let path = tokio::fs::canonicalize(&absolute_path)
        .await
        .unwrap_or(absolute_path);
    let metadata = match tokio::fs::metadata(&path).await {
        Ok(metadata) if metadata.is_dir() => metadata,
        _ => {
            return DumpDirectoryDiagnostics {
                path: path.display().to_string(),
                exists: false,
                readable: false,
                writable: false,
                permissions: String::new(),
                owner: String::new(),
            };
        }
    };
    let readable = tokio::fs::read_dir(&path).await.is_ok();
    let probe_path = path.join(format!(".kompress-write-check-{}", Uuid::new_v4()));
    let writable = match tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&probe_path)
        .await
    {
        Ok(file) => {
            drop(file);
            tokio::fs::remove_file(&probe_path).await.is_ok()
        }
        Err(_) => false,
    };

    DumpDirectoryDiagnostics {
        path: path.display().to_string(),
        exists: true,
        readable,
        writable,
        permissions: format!("{:04o}", metadata.permissions().mode() & 0o7777),
        owner: format!("uid {} / gid {}", metadata.uid(), metadata.gid()),
    }
}

async fn inspect_database_storage(
    pool: &PgPool,
    config: &DatabaseConfig,
) -> DatabaseStorageDiagnostics {
    let data_directory =
        sqlx::query_scalar::<_, String>("SELECT current_setting('data_directory')")
            .fetch_one(pool)
            .await
            .unwrap_or_else(|error| format!("Unavailable: {error}"));
    let access = sqlx::query_as::<_, (String, String, bool, bool, bool, String)>(
        r#"SELECT session_user::text,
                  pg_get_userbyid(database.datdba)::text,
                  database.datdba = role.oid,
                  has_database_privilege(session_user, database.datname, 'CONNECT'),
                  role.rolcreatedb OR role.rolsuper,
                  tablespace.spcname::text
           FROM pg_database database
           JOIN pg_roles role ON role.rolname = session_user
           JOIN pg_tablespace tablespace ON tablespace.oid = database.dattablespace
           WHERE database.datname = current_database()"#,
    )
    .fetch_optional(pool)
    .await;
    let (
        user,
        owner,
        user_owns_database,
        user_can_connect,
        user_can_create_database,
        default_tablespace,
    ) = match access {
        Ok(Some(access)) => access,
        _ => (
            config.username.clone(),
            String::new(),
            false,
            false,
            false,
            String::new(),
        ),
    };

    DatabaseStorageDiagnostics {
        data_directory,
        user,
        owner,
        user_owns_database,
        user_can_connect,
        user_can_create_database,
        default_tablespace,
    }
}

/// Backups belong to superadmin alone: a dump is every row in the database,
/// which is strictly more than any read grant, and admin does not read data.
async fn authorize_backup<T>(pool: &PgPool, request: &Request<T>) -> Result<(), Status> {
    rbac::authorize_area(pool, request, rbac::area::BACKUP).await
}

#[tonic::async_trait]
impl BackupService for BackupServiceImpl {
    async fn start_backup(
        &self,
        request: Request<StartBackupRequest>,
    ) -> Result<Response<BackupOperationResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let backup_type = BackupType::try_from(request.into_inner().backup_type)
            .unwrap_or(BackupType::Unspecified);
        let pgbackrest_type = match backup_type {
            BackupType::Full => "full",
            BackupType::Diff => "diff",
            BackupType::Incr => "incr",
            BackupType::Unspecified => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-6d744029d9f2",
                ));
            }
        };

        let config = self.state.config.lock().await;
        config.require_enabled()?;
        let mut args = config.base_args();
        args.push(format!("--type={}", pgbackrest_type));
        args.push("backup".to_string());

        let operation = self
            .start_operation(
                OperationKind::Backup,
                Self::pgbackrest_job(&config, args),
                &crate::i18n::text("server-backup-start"),
            )
            .await?;
        Ok(Response::new(operation))
    }

    async fn start_check(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<BackupOperationResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let config = self.state.config.lock().await;
        config.require_enabled()?;
        let mut args = config.base_args();
        args.push("check".to_string());

        let operation = self
            .start_operation(
                OperationKind::Check,
                Self::pgbackrest_job(&config, args),
                &crate::i18n::text("server-backup-check-start"),
            )
            .await?;
        Ok(Response::new(operation))
    }

    /// Writes one verified logical dump of the accounting and archive pair. pgBackRest
    /// copies the cluster at disk level; a dump is the same data in a form that
    /// can be moved to another machine or loaded into a newer PostgreSQL.
    async fn start_dump(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<BackupOperationResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;

        // A dump names the database it connects to. Refuse to run unless that
        // name is the database this server is serving, so a stale or mistaken
        // configuration cannot quietly dump something else.
        let connected: String = sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&self.db_pool)
            .await
            .map_err(|error| {
                crate::error::internal(format!("failed to identify database: {error}"))
            })?;
        if connected != self.state.database.database_name {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7e751cc3ab43",
                &[
                    ("v0", format!("{}", self.state.database.database_name)),
                    ("v1", format!("{}", connected)),
                ],
            ));
        }

        let operation = self
            .start_operation(
                OperationKind::Dump,
                OperationJob::PgDump {
                    database: self.state.database.clone(),
                },
                &crate::i18n::text("server-dump-start"),
            )
            .await?;
        Ok(Response::new(operation))
    }

    async fn get_backup_info(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<BackupInfoResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let can_manage_backup = role == rbac::SUPERADMIN;
        let config = self.state.config.lock().await.clone();
        let (success, output) = if config.settings.enabled {
            let mut args = config.base_args();
            args.push("info".to_string());
            match run_pgbackrest(&config.binary, args, &self.state.database.password).await {
                Ok(output) => (output.success, output.combined_output),
                Err(error) => (false, error.message().to_string()),
            }
        } else {
            (false, String::new())
        };
        let database_healthy = sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&self.db_pool)
            .await
            .is_ok();
        let ecb = crate::modules::exchange_rates::ecb::ecb_pipeline_status(&self.db_pool, 1).await;
        let (ecb_healthy, ecb_status) = match ecb {
            Ok(status) => (
                status.healthy,
                crate::i18n::text_args(
                    "server-detail-cd72f7c26a35",
                    &[
                        (
                            "label0",
                            format!(
                                "{}",
                                status
                                    .verified_through_date
                                    .map_or_else(|| "never".to_string(), |date| date.to_string())
                            ),
                        ),
                        ("v1", format!("{}", status.days_behind)),
                    ],
                ),
            ),
            Err(error) => (false, error.to_string()),
        };
        let dump_directory = inspect_dump_directory(&self.state.dump_config.dump_dir).await;
        let database_storage = inspect_database_storage(&self.db_pool, &self.state.database).await;
        let sk_companies = match crate::modules::companies_sk::status(&self.db_pool, &self.data_pool, can_manage_backup).await {
            Ok(status) => status,
            Err(error) => {
                tracing::error!(%error, "Failed to read Slovak company sync status");
                None
            }
        };
        let cz_companies = match crate::modules::companies_cz::status(&self.db_pool, &self.data_pool, can_manage_backup).await {
            Ok(status) => status,
            Err(error) => {
                tracing::error!(%error, "Failed to read Czech company sync status");
                None
            }
        };
        let archive_transfers = if can_manage_backup {
            let name = crate::db::archive_name(&self.state.database).map_err(crate::error::internal)?;
            match crate::modules::legal_archive::transfer_status(&self.db_pool, &self.archive_pool, name).await {
                Ok(status) => Some(status),
                Err(error) => {
                    tracing::error!(%error, "Failed to read the legal archive queue");
                    None
                }
            }
        } else {
            None
        };
        Ok(Response::new(BackupInfoResponse {
            archive_transfers,
            pgbackrest_enabled: config.settings.enabled,
            pgbackrest_settings: can_manage_backup.then(|| config.settings.response()),
            success,
            output: if can_manage_backup {
                output
            } else {
                String::new()
            },
            server_version: env!("CARGO_PKG_VERSION").to_string(),
            database_name: self.state.database.database_name.clone(),
            database_healthy,
            ecb_healthy,
            ecb_status,
            sk_companies,
            cz_companies,
            dump_directory: if can_manage_backup {
                dump_directory.path
            } else {
                String::new()
            },
            dump_directory_exists: can_manage_backup && dump_directory.exists,
            dump_directory_readable: can_manage_backup && dump_directory.readable,
            dump_directory_writable: can_manage_backup && dump_directory.writable,
            dump_directory_permissions: if can_manage_backup {
                dump_directory.permissions
            } else {
                String::new()
            },
            dump_directory_owner: if can_manage_backup {
                dump_directory.owner
            } else {
                String::new()
            },
            postgres_data_directory: if can_manage_backup {
                database_storage.data_directory
            } else {
                String::new()
            },
            database_user: if can_manage_backup {
                database_storage.user
            } else {
                String::new()
            },
            database_owner: if can_manage_backup {
                database_storage.owner
            } else {
                String::new()
            },
            database_user_owns_database: can_manage_backup && database_storage.user_owns_database,
            database_user_can_connect: can_manage_backup && database_storage.user_can_connect,
            database_user_can_create_database: can_manage_backup
                && database_storage.user_can_create_database,
            database_default_tablespace: if can_manage_backup {
                database_storage.default_tablespace
            } else {
                String::new()
            },
        }))
    }

    async fn disable_pg_back_rest(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<PgBackRestSettings>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let mut config = self.state.config.lock().await;
        let running = self.state.running_operation.lock().await;
        if running.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-7652708a3c54",
            ));
        }
        let mut settings = config.settings.clone();
        settings.enabled = false;
        config.save(settings).await?;
        Ok(Response::new(config.settings.response()))
    }

    async fn start_pg_back_rest_setup(
        &self,
        request: Request<PgBackRestSettings>,
    ) -> Result<Response<BackupOperationResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let mut settings = Settings::from_request(request.into_inner())?;
        settings.enabled = false;
        let mut config = self.state.config.lock().await;
        if config.settings.enabled {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-2e2ef201f509",
            ));
        }
        {
            let running = self.state.running_operation.lock().await;
            if running.is_some() {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-7652708a3c54",
                ));
            }
            config.save(settings).await?;
        }
        let operation = self
            .start_operation(
                OperationKind::Setup,
                OperationJob::PgBackRestSetup {
                    pool: self.db_pool.clone(),
                },
                &crate::i18n::text("server-backup-setup-start"),
            )
            .await?;
        Ok(Response::new(operation))
    }

    async fn get_operation_status(
        &self,
        request: Request<GetOperationStatusRequest>,
    ) -> Result<Response<BackupOperationResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let operation_id = request.into_inner().operation_id;
        if operation_id.is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-23a5bc8a0f0d",
            ));
        }

        let operations = self.state.operations.lock().await;
        let operation = operations
            .get(&operation_id)
            .cloned()
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-014142815aca"))?;
        Ok(Response::new(operation))
    }

    async fn list_databases(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ListDatabasesResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        // Listing opens each candidate database, including a restore target.
        let _database_admin_operation = self.state.database_admin_operation.lock().await;
        Ok(Response::new(
            crate::database_admin::list_databases(
                &self.db_pool,
                &self.state.database,
                self.database_mode,
            )
            .await?,
        ))
    }

    async fn create_database(
        &self,
        request: Request<CreateDatabaseRequest>,
    ) -> Result<Response<DatabaseInfo>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let _database_admin_operation = self.state.database_admin_operation.lock().await;
        let name = request.into_inner().database_name;
        Ok(Response::new(
            crate::database_admin::create_database(&self.db_pool, &self.state.database, &name)
                .await?,
        ))
    }

    async fn run_database_migrations(
        &self,
        request: Request<DatabaseRequest>,
    ) -> Result<Response<DatabaseInfo>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let _database_admin_operation = self.state.database_admin_operation.lock().await;
        let name = request.into_inner().database_name;
        Ok(Response::new(
            crate::database_admin::run_migrations(&self.db_pool, &self.state.database, &name)
                .await?,
        ))
    }

    async fn list_database_dumps(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<ListDatabaseDumpsResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let dumps = dump::list_archives(&self.state.dump_config)
            .await
            .map_err(crate::error::internal)?
            .into_iter()
            .map(|archive| DatabaseDumpInfo {
                file_name: archive.file_name,
                size_bytes: i64::try_from(archive.size_bytes).unwrap_or(i64::MAX),
                modified_at: archive.modified_at.map(|time| time.to_string()),
                readable: archive.readable,
                permissions: archive.permissions,
                owner: archive.owner,
            })
            .collect();
        Ok(Response::new(ListDatabaseDumpsResponse { dumps }))
    }

    async fn restore_database(
        &self,
        request: Request<RestoreDatabaseRequest>,
    ) -> Result<Response<DatabaseInfo>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let admin = self.state.database_admin_operation.clone().lock_owned().await;
        let payload = request.into_inner();
        let database_name =
            crate::database_admin::validate_database_name(&payload.database_name)?.to_string();

        let reservation = format!("restore-{}", Uuid::new_v4());
        {
            let mut running = self.state.running_operation.lock().await;
            if running.is_some() {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-79589fd9b80b",
                ));
            }
            *running = Some(reservation.clone());
        }

        // A disconnected client must not abandon the second restore, cleanup
        // or the operation reservation while pg_restore is still running.
        let service = self.clone();
        tokio::spawn(async move {
            let _admin = admin;
            let result = service
                .restore_from_server_dump(&database_name, &payload.dump_file_name)
                .await;
            if let Err(error) = &result {
                tracing::error!(%database_name, %error, "Paired restore failed");
            }
            let mut running = service.state.running_operation.lock().await;
            if running.as_deref() == Some(reservation.as_str()) {
                *running = None;
            }
            result.map(Response::new)
        })
        .await
        .map_err(crate::error::internal)?
    }
}

impl BackupServiceImpl {
    async fn restore_from_server_dump(
        &self,
        database_name: &str,
        dump_file_name: &str,
    ) -> Result<DatabaseInfo, Status> {
        let archive = dump::resolve_archive(&self.state.dump_config, dump_file_name)
            .await
            .map_err(Status::failed_precondition)?;
        let target = crate::database_admin::validate_restore_target(
            &self.db_pool,
            &self.state.database,
            database_name,
        )
        .await?;
        let active = &self.state.database;
        let active_archive = crate::db::archive_name(active).map_err(crate::error::internal)?;
        let target_archive = crate::db::archive_name(&target)
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
        let live = [&active.database_name, &active_archive];
        if live.contains(&&target.database_name) || live.contains(&&target_archive) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-d8a3b8671519",
                &[("v0", database_name.to_string())],
            ));
        }
        let pool = crate::db::create_pool(&target).await.map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-33452c37f15e",
                &[
                    ("v0", format!("{}", database_name)),
                    ("detail1", format!("{}", error)),
                ],
            )
        })?;
        let restored = dump::restore(&self.state.dump_config, &target, &pool, &archive).await;
        pool.close().await;
        restored.map_err(Status::failed_precondition)?;

        crate::database_admin::ensure_owned_by_current_user(&self.db_pool, database_name).await?;
        crate::database_admin::inspect_named_database(&self.state.database, database_name, false)
            .await
    }

    fn pgbackrest_job(config: &PgBackRestConfig, args: Vec<String>) -> OperationJob {
        OperationJob::PgBackRest {
            binary: config.binary.clone(),
            args,
        }
    }

    async fn start_operation(
        &self,
        kind: OperationKind,
        job: OperationJob,
        message: &str,
    ) -> Result<BackupOperationResponse, Status> {
        let mut running = self.state.running_operation.lock().await;
        if running.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-7652708a3c54",
            ));
        }

        let operation_id = Uuid::new_v4().to_string();
        *running = Some(operation_id.clone());
        drop(running);

        let operation = BackupOperationResponse {
            operation_id: operation_id.clone(),
            kind: kind as i32,
            status: OperationStatus::Running as i32,
            message: message.to_string(),
            output: String::new(),
            started_at: jiff::Timestamp::now().to_string(),
            finished_at: None,
            artifact_path: String::new(),
            artifact_sha256: String::new(),
        };

        self.state
            .operations
            .lock()
            .await
            .insert(operation_id.clone(), operation.clone());

        let state = self.state.clone();
        let noun = operation_noun(kind);
        tokio::spawn(async move {
            let outcome = match job {
                OperationJob::PgBackRest { binary, args } => {
                    run_pgbackrest(&binary, args, &state.database.password)
                        .await
                        .map(OperationOutcome::from_process)
                }
                OperationJob::PgBackRestSetup { pool } => {
                    let _database_admin = state.database_admin_operation.lock().await;
                    let mut config = state.config.lock().await.clone();
                    Ok(match config.setup(&pool, &state.database).await {
                        Ok(output) => {
                            *state.config.lock().await = config;
                            OperationOutcome {
                                success: true,
                                output,
                                artifact: None,
                            }
                        }
                        Err(output) => OperationOutcome {
                            success: false,
                            output,
                            artifact: None,
                        },
                    })
                }
                // A dump reports its own failures as text, which the operation
                // record carries the same way it carries a failed tool's output.
                OperationJob::PgDump { database } => {
                    Ok(match dump::run(&state.dump_config, &database).await {
                        Ok(report) => OperationOutcome {
                            success: true,
                            output: report.to_string(),
                            artifact: Some(report),
                        },
                        Err(error) => OperationOutcome {
                            success: false,
                            output: error,
                            artifact: None,
                        },
                    })
                }
            };
            let mut operations = state.operations.lock().await;
            if let Some(operation) = operations.get_mut(&operation_id) {
                operation.finished_at = Some(jiff::Timestamp::now().to_string());
                match outcome {
                    Ok(outcome) if outcome.success => {
                        operation.status = OperationStatus::Succeeded as i32;
                        operation.message = crate::i18n::text_args(
                            "server-operation-succeeded",
                            &[("label", noun.to_string())],
                        );
                        operation.output = outcome.output;
                        // Where the operator can find what the operation wrote.
                        if let Some(artifact) = outcome.artifact {
                            operation.artifact_path = artifact.path.display().to_string();
                            operation.artifact_sha256 = artifact.sha256;
                        }
                    }
                    Ok(outcome) => {
                        operation.status = OperationStatus::Failed as i32;
                        operation.message = crate::i18n::text_args(
                            "server-operation-failed",
                            &[("label", noun.to_string())],
                        );
                        operation.output = outcome.output;
                    }
                    Err(error) => {
                        operation.status = OperationStatus::Failed as i32;
                        operation.message = crate::i18n::text_args(
                            "server-operation-start-failed",
                            &[("label", noun.to_string())],
                        );
                        operation.output = error.to_string();
                    }
                }
            }
            drop(operations);

            let mut running = state.running_operation.lock().await;
            *running = None;
        });

        Ok(operation)
    }
}

fn operation_noun(kind: OperationKind) -> &'static str {
    match kind {
        OperationKind::Dump => "pg_dump",
        OperationKind::Setup => "pgBackRest setup",
        _ => "pgBackRest operation",
    }
}

/// What a finished operation leaves in its record. `artifact` is set only when
/// the operation produced a file the caller needs to be able to find.
struct OperationOutcome {
    success: bool,
    output: String,
    artifact: Option<dump::DumpReport>,
}

impl OperationOutcome {
    fn from_process(output: ProcessOutput) -> Self {
        Self {
            success: output.success,
            output: output.combined_output,
            artifact: None,
        }
    }
}

async fn run_pgbackrest(
    binary: &str,
    args: Vec<String>,
    password: &str,
) -> Result<ProcessOutput, Status> {
    process::run(binary, args, &[("PGPASSWORD", password)])
        .await
        .map_err(crate::error::internal)
}

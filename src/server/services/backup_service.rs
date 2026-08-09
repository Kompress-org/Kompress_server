use crate::auth::logic::rbac;
use common::proto::komp_ac::{
    backup::{
        BackupInfoResponse, BackupOperationResponse, BackupType, GetOperationStatusRequest,
        OperationKind, OperationStatus, RestoreLatestRequest, RestoreTargetRequest,
        StartBackupRequest, backup_service_server::BackupService,
    },
    common::Empty,
};
use std::{
    collections::HashMap,
    process::Stdio,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{process::Command, sync::Mutex};
use tonic::{Request, Response, Status};
use uuid::Uuid;
use sqlx::PgPool;

#[derive(Clone, Debug)]
pub struct BackupServiceImpl {
    state: Arc<BackupState>,
    db_pool: PgPool,
}

#[derive(Debug)]
struct BackupState {
    operations: Mutex<HashMap<String, BackupOperationResponse>>,
    running_operation: Mutex<Option<String>>,
    config: PgBackRestConfig,
}

#[derive(Clone, Debug)]
struct PgBackRestConfig {
    binary: String,
    config_path: String,
    stanza: String,
}

impl BackupServiceImpl {
    pub fn new(db_pool: PgPool) -> Self {
        Self {
            db_pool,
            state: Arc::new(BackupState {
                operations: Mutex::new(HashMap::new()),
                running_operation: Mutex::new(None),
                config: PgBackRestConfig::from_env(),
            }),
        }
    }
}

impl PgBackRestConfig {
    fn from_env() -> Self {
        Self {
            binary: std::env::var("PGBACKREST_BIN").unwrap_or_else(|_| "pgbackrest".to_string()),
            config_path: std::env::var("PGBACKREST_CONFIG")
                .unwrap_or_else(|_| "/etc/pgbackrest/pgbackrest.conf".to_string()),
            stanza: std::env::var("PGBACKREST_STANZA").unwrap_or_else(|_| "komp_ac".to_string()),
        }
    }

    fn base_args(&self) -> Vec<String> {
        vec![
            format!("--config={}", self.config_path),
            format!("--stanza={}", self.stanza),
        ]
    }

    fn restore_confirmation(&self) -> String {
        format!("RESTORE {}", self.stanza)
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
                return Err(Status::invalid_argument(
                    "backup_type must be full, diff, or incr",
                ));
            }
        };

        let mut args = self.state.config.base_args();
        args.push(format!("--type={}", pgbackrest_type));
        args.push("backup".to_string());

        let operation = self
            .start_operation(OperationKind::Backup, args, "pgBackRest backup started")
            .await?;
        Ok(Response::new(operation))
    }

    async fn start_check(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<BackupOperationResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let mut args = self.state.config.base_args();
        args.push("check".to_string());

        let operation = self
            .start_operation(OperationKind::Check, args, "pgBackRest check started")
            .await?;
        Ok(Response::new(operation))
    }

    async fn get_backup_info(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<BackupInfoResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let mut args = self.state.config.base_args();
        args.push("info".to_string());

        let output = run_pgbackrest(&self.state.config.binary, args).await?;
        Ok(Response::new(BackupInfoResponse {
            success: output.status_success,
            output: output.combined_output,
        }))
    }

    async fn get_operation_status(
        &self,
        request: Request<GetOperationStatusRequest>,
    ) -> Result<Response<BackupOperationResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let operation_id = request.into_inner().operation_id;
        if operation_id.is_empty() {
            return Err(Status::invalid_argument("operation_id is required"));
        }

        let operations = self.state.operations.lock().await;
        let operation = operations
            .get(&operation_id)
            .cloned()
            .ok_or_else(|| Status::not_found("backup operation not found"))?;
        Ok(Response::new(operation))
    }

    async fn restore_latest(
        &self,
        request: Request<RestoreLatestRequest>,
    ) -> Result<Response<BackupOperationResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        self.validate_restore_confirmation(&request.into_inner().confirmation)?;

        let mut args = self.state.config.base_args();
        args.push("restore".to_string());

        let operation = self
            .start_operation(OperationKind::Restore, args, "pgBackRest restore started")
            .await?;
        Ok(Response::new(operation))
    }

    async fn restore_target(
        &self,
        request: Request<RestoreTargetRequest>,
    ) -> Result<Response<BackupOperationResponse>, Status> {
        authorize_backup(&self.db_pool, &request).await?;
        let request = request.into_inner();
        self.validate_restore_confirmation(&request.confirmation)?;
        if request.target_type.trim().is_empty() {
            return Err(Status::invalid_argument("target_type is required"));
        }
        if request.target.trim().is_empty() {
            return Err(Status::invalid_argument("target is required"));
        }
        validate_restore_target_type(&request.target_type)?;

        let mut args = self.state.config.base_args();
        args.push(format!("--type={}", request.target_type));
        args.push(format!("--target={}", request.target));
        args.push("restore".to_string());

        let operation = self
            .start_operation(
                OperationKind::Restore,
                args,
                "pgBackRest targeted restore started",
            )
            .await?;
        Ok(Response::new(operation))
    }
}

impl BackupServiceImpl {
    async fn start_operation(
        &self,
        kind: OperationKind,
        args: Vec<String>,
        message: &str,
    ) -> Result<BackupOperationResponse, Status> {
        let mut running = self.state.running_operation.lock().await;
        if running.is_some() {
            return Err(Status::failed_precondition(
                "another pgBackRest operation is already running",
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
            started_at_unix_seconds: unix_seconds(),
            finished_at_unix_seconds: 0,
        };

        self.state
            .operations
            .lock()
            .await
            .insert(operation_id.clone(), operation.clone());

        let state = self.state.clone();
        tokio::spawn(async move {
            let output = run_pgbackrest(&state.config.binary, args).await;
            let mut operations = state.operations.lock().await;
            if let Some(operation) = operations.get_mut(&operation_id) {
                operation.finished_at_unix_seconds = unix_seconds();
                match output {
                    Ok(output) if output.status_success => {
                        operation.status = OperationStatus::Succeeded as i32;
                        operation.message = "pgBackRest operation succeeded".to_string();
                        operation.output = output.combined_output;
                    }
                    Ok(output) => {
                        operation.status = OperationStatus::Failed as i32;
                        operation.message = "pgBackRest operation failed".to_string();
                        operation.output = output.combined_output;
                    }
                    Err(error) => {
                        operation.status = OperationStatus::Failed as i32;
                        operation.message = "failed to run pgBackRest".to_string();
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

    fn validate_restore_confirmation(&self, confirmation: &str) -> Result<(), Status> {
        let expected = self.state.config.restore_confirmation();
        if confirmation != expected {
            return Err(Status::failed_precondition(format!(
                "restore requires confirmation '{}'",
                expected
            )));
        }
        Ok(())
    }
}

fn validate_restore_target_type(target_type: &str) -> Result<(), Status> {
    match target_type {
        "time" | "lsn" | "name" | "xid" => Ok(()),
        _ => Err(Status::invalid_argument(
            "target_type must be one of: time, lsn, name, xid",
        )),
    }
}

struct PgBackRestOutput {
    status_success: bool,
    combined_output: String,
}

async fn run_pgbackrest(binary: &str, args: Vec<String>) -> Result<PgBackRestOutput, Status> {
    let output = Command::new(binary)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|e| Status::internal(format!("failed to execute pgBackRest: {}", e)))?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let combined_output = if stderr.is_empty() {
        stdout.to_string()
    } else if stdout.is_empty() {
        stderr.to_string()
    } else {
        format!("{}\n{}", stdout, stderr)
    };

    Ok(PgBackRestOutput {
        status_success: output.status.success(),
        combined_output,
    })
}

fn unix_seconds() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_secs() as i64,
        Err(_) => 0,
    }
}

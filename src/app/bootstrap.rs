use tonic::transport::Server;
use tonic_reflection::server::Builder as ReflectionBuilder;

use crate::accounting::grpc::AccountingServiceImpl;
use crate::analytics::{
    AnalyticsEngine, AnalyticsRuntime, AnalyticsServiceImpl, AnalyticsServiceServer,
};
use crate::auth::grpc::AuthServiceImpl;
use crate::auth::middleware::AuthLayer;
use crate::db::{DatabaseConfig, DatabaseMode};
use crate::document_data::grpc::DocumentDataServiceImpl;
use crate::dump::grpc::BackupServiceImpl;
use crate::exchange_rates::ecb::grpc::EcbServiceImpl;
use crate::exchange_rates::ecb::spawn_ecb_importer;
use crate::exchange_rates::grpc::ExchangeRateServiceImpl;
use crate::search::structured::Search2Service;
use crate::search::{
    AuthorizedSearchService, IndexCommand, SearcherServer, indexer_task, initialize_search_indexes,
    synchronize_search_index,
};
use crate::table_definition::grpc::TableDefinitionService;
use crate::table_script::grpc::TableScriptService;
use crate::table_structure::grpc::TableStructureHandler;
use crate::table_validation::grpc::TableValidationSvc;
use crate::tables_data::grpc::TablesDataService;
use crate::tables_data::idempotency_cleanup::spawn_post_idempotency_cleanup;
use common::proto::komp_ac::FILE_DESCRIPTOR_SET;
use common::proto::komp_ac::{
    accounting::accounting_server::AccountingServer, auth::auth_service_server::AuthServiceServer,
    backup::backup_service_server::BackupServiceServer,
    document_data::document_data_service_server::DocumentDataServiceServer,
    ecb::ecb_service_server::EcbServiceServer,
    exchange_rates::exchange_rate_service_server::ExchangeRateServiceServer,
    search2::search2_server::Search2Server,
    table_definition::table_definition_server::TableDefinitionServer,
    table_script::table_script_server::TableScriptServer,
    table_structure::table_structure_service_server::TableStructureServiceServer,
    table_validation::table_validation_service_server::TableValidationServiceServer,
    tables_data::tables_data_server::TablesDataServer,
};
use std::{path::Path, sync::{Arc, atomic::{AtomicBool, Ordering}}};
use tokio::sync::{Mutex, mpsc};
use tokio::time::{Duration, sleep};

const TABLES_DATA_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024;
const SEARCH_INITIALIZATION_RETRY_DELAY: Duration = Duration::from_secs(5);
static WEB_STARTED: AtomicBool = AtomicBool::new(false);

pub enum ServerExit {
    Shutdown,
    SwitchDatabase(String),
}

pub async fn run_server(
    db_pool: sqlx::PgPool,
    db_config: &DatabaseConfig,
    postgres_binary_dir: Option<&Path>,
    active_database_file: &Path,
    database_mode: DatabaseMode,
) -> Result<ServerExit, Box<dyn std::error::Error>> {
    super::install_exchange_rate_sources()?;

    // Initialize JWT for authentication
    crate::auth::jwt::init_jwt()?;

    // Build the authorization policy from the Rust base plus the stored data
    // grants (see auth::rbac for the two-plane model).
    crate::auth::rbac::init_or_reload(&db_pool).await?;

    let listen_address =
        std::env::var("GRPC_LISTEN_ADDRESS").unwrap_or_else(|_| "[::1]:50051".to_string());
    let addr = listen_address.parse()?;
    tracing::info!("Unified Server listening on {}", addr);

    let (indexer_tx, indexer_rx) = mpsc::channel::<IndexCommand>(100); // Buffer of 100 messages

    let search_ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let search_ready_for_init = search_ready.clone();
    let initialization_pool = db_pool.clone();
    let indexer_pool = db_pool.clone();
    let search_task = tokio::spawn(async move {
        loop {
            if let Err(error) = initialize_search_indexes(&initialization_pool).await {
                tracing::error!(
                    %error,
                    retry_delay_seconds = SEARCH_INITIALIZATION_RETRY_DELAY.as_secs(),
                    "Failed to initialize search indexes; retrying"
                );
                sleep(SEARCH_INITIALIZATION_RETRY_DELAY).await;
                continue;
            }

            if let Err(error) = synchronize_search_index(&initialization_pool).await {
                tracing::error!(
                    %error,
                    retry_delay_seconds = SEARCH_INITIALIZATION_RETRY_DELAY.as_secs(),
                    "Failed to catch up the search index; retrying"
                );
                sleep(SEARCH_INITIALIZATION_RETRY_DELAY).await;
                continue;
            }

            search_ready_for_init.store(true, std::sync::atomic::Ordering::Release);
            indexer_task(indexer_pool, indexer_rx).await;
            break;
        }
    });
    let post_idempotency_cleanup = spawn_post_idempotency_cleanup(db_pool.clone());
    let (switch_database, mut switch_requests) = mpsc::unbounded_channel();
    let requested_database = Arc::new(Mutex::new(None));

    let reflection_service = ReflectionBuilder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1()?;

    let table_definition_service = TableDefinitionService {
        db_pool: db_pool.clone(),
    };
    let table_validation_service = TableValidationSvc {
        db: db_pool.clone(),
    };
    let tables_data_service = TablesDataService {
        db_pool: db_pool.clone(),
        indexer_tx: indexer_tx.clone(),
    };
    let accounting_service = AccountingServiceImpl {
        db_pool: db_pool.clone(),
        indexer_tx: indexer_tx.clone(),
    };
    let auth_service = AuthServiceImpl {
        db_pool: db_pool.clone(),
    };
    let backup_service = BackupServiceImpl::new(
        db_pool.clone(),
        db_config,
        postgres_binary_dir,
        active_database_file,
        search_ready.clone(),
        database_mode,
        switch_database,
    );
    let document_data_service = DocumentDataServiceImpl {
        db_pool: db_pool.clone(),
    };
    let ecb_service = EcbServiceImpl {
        db_pool: db_pool.clone(),
    };
    let exchange_rate_service = ExchangeRateServiceImpl {
        db_pool: db_pool.clone(),
    };
    let search_service = AuthorizedSearchService::with_readiness(db_pool.clone(), search_ready);
    let search2_service = Search2Service {
        db_pool: db_pool.clone(),
    };
    // The analytics gRPC service owns the DataFusion memory pool, PostgreSQL
    // table factory, and concurrency limit.
    let analytics_runtime =
        AnalyticsRuntime::new(db_pool.clone(), AnalyticsEngine::new(db_config).await?);
    let table_script_service = TableScriptService {
        db_pool: db_pool.clone(),
    };
    let analytics_service = AnalyticsServiceImpl::new(analytics_runtime);
    // Every service below AuthService is wrapped in this. It verifies the bearer
    // token and rejects one whose session has been revoked, so authentication is
    // a property of being routed to rather than something each handler repeats.
    let auth_layer = AuthLayer::new(db_pool.clone());
    if WEB_STARTED.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok() {
        let _web = web::spawn();
    }
    let ecb_importer = if std::env::var_os("DISABLE_ECB_IMPORTER").is_some() {
        None
    } else {
        Some(spawn_ecb_importer(db_pool.clone())?)
    };

    let requested_database_for_shutdown = requested_database.clone();
    Server::builder()
        .add_service(
            auth_layer.wrap(TableStructureServiceServer::new(TableStructureHandler {
                db_pool: db_pool.clone(),
            })),
        )
        .add_service(auth_layer.wrap(TableDefinitionServer::new(table_definition_service)))
        .add_service(auth_layer.wrap(TableValidationServiceServer::new(table_validation_service)))
        .add_service(
            auth_layer.wrap(
                TablesDataServer::new(tables_data_service)
                    .max_decoding_message_size(TABLES_DATA_MAX_DECODING_MESSAGE_SIZE),
            ),
        )
        .add_service(auth_layer.wrap(AccountingServer::new(accounting_service)))
        .add_service(auth_layer.wrap(TableScriptServer::new(table_script_service)))
        // The one service without the layer: Register and Login must be
        // reachable without a token, so its authenticated calls authenticate
        // themselves. See auth::grpc.
        .add_service(AuthServiceServer::new(auth_service))
        .add_service(auth_layer.wrap(BackupServiceServer::new(backup_service)))
        .add_service(auth_layer.wrap(DocumentDataServiceServer::new(document_data_service)))
        .add_service(auth_layer.wrap(EcbServiceServer::new(ecb_service)))
        .add_service(auth_layer.wrap(ExchangeRateServiceServer::new(exchange_rate_service)))
        .add_service(auth_layer.wrap(SearcherServer::new(search_service)))
        .add_service(auth_layer.wrap(Search2Server::new(search2_service)))
        .add_service(auth_layer.wrap(AnalyticsServiceServer::new(analytics_service)))
        .add_service(reflection_service)
        .serve_with_shutdown(addr, async move {
            tokio::select! {
                _ = shutdown_signal() => {}
                request = switch_requests.recv() => {
                    *requested_database_for_shutdown.lock().await = request;
                }
            }
        })
        .await?;

    search_task.abort();
    post_idempotency_cleanup.abort();
    if let Some(task) = ecb_importer {
        task.abort();
    }

    Ok(match requested_database.lock().await.take() {
        Some(database) => ServerExit::SwitchDatabase(database),
        None => ServerExit::Shutdown,
    })
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let terminate = signal(SignalKind::terminate());
        match terminate {
            Ok(mut terminate) => {
                tokio::select! {
                    result = tokio::signal::ctrl_c() => {
                        if let Err(error) = result {
                            tracing::error!(%error, "failed to receive interrupt signal");
                        }
                    }
                    _ = terminate.recv() => {}
                }
            }
            Err(error) => {
                tracing::error!(%error, "failed to install termination signal handler");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }

    #[cfg(not(unix))]
    if let Err(error) = tokio::signal::ctrl_c().await {
        tracing::error!(%error, "failed to install shutdown signal handler");
    }
}

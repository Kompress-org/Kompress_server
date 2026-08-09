use tonic::service::interceptor::InterceptedService;
use tonic::transport::Server;
use tonic_reflection::server::Builder as ReflectionBuilder;

use crate::analytics::{AnalyticsEngine, AnalyticsRuntime, AnalyticsServiceImpl};
use crate::auth::logic::middleware::AuthInterceptor;
use crate::db::DatabaseConfig;
use crate::ecb::spawn_ecb_importer;
use crate::indexer::{IndexCommand, indexer_task};
use tokio::sync::mpsc;

#[rustfmt::skip]
use crate::server::services::{
    TableStructureHandler,
    TableDefinitionService,
    TablesDataService,
    TableScriptService,
    AuthServiceImpl,
    BackupServiceImpl,
    DocumentDataServiceImpl,
    EcbServiceImpl,
    Search2Service,
    AccountingServiceImpl,
    AuthorizedSearchService,
};
use crate::table_validation::get::service::TableValidationSvc;
use crate::tables_data::idempotency_cleanup::spawn_post_idempotency_cleanup;
use common::proto::komp_ac::FILE_DESCRIPTOR_SET;
use common::proto::komp_ac::{
    accounting::accounting_server::AccountingServer,
    analytics::analytics_service_server::AnalyticsServiceServer,
    auth::auth_service_server::AuthServiceServer,
    backup::backup_service_server::BackupServiceServer,
    document_data::document_data_service_server::DocumentDataServiceServer,
    ecb::ecb_service_server::EcbServiceServer, search2::search2_server::Search2Server,
    table_definition::table_definition_server::TableDefinitionServer,
    table_script::table_script_server::TableScriptServer,
    table_structure::table_structure_service_server::TableStructureServiceServer,
    table_validation::table_validation_service_server::TableValidationServiceServer,
    tables_data::tables_data_server::TablesDataServer,
};
use search::SearcherServer;

const TABLES_DATA_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024;

pub async fn run_server(
    db_pool: sqlx::PgPool,
    db_config: &DatabaseConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    // Initialize JWT for authentication
    crate::auth::logic::jwt::init_jwt()?;

    // Build the authorization policy from the Rust base plus the stored data
    // grants (see auth::logic::rbac for the two-plane model).
    crate::auth::logic::rbac::init_rbac(&db_pool).await?;

    let listen_address =
        std::env::var("GRPC_LISTEN_ADDRESS").unwrap_or_else(|_| "[::1]:50051".to_string());
    let addr = listen_address.parse()?;
    tracing::info!("Unified Server listening on {}", addr);

    let (indexer_tx, indexer_rx) = mpsc::channel::<IndexCommand>(100); // Buffer of 100 messages

    let indexer_pool = db_pool.clone();
    tokio::spawn(indexer_task(indexer_pool, indexer_rx));
    let _post_idempotency_cleanup = spawn_post_idempotency_cleanup(db_pool.clone());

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
    let backup_service = BackupServiceImpl::new(db_pool.clone());
    let document_data_service = DocumentDataServiceImpl {
        db_pool: db_pool.clone(),
    };
    let ecb_service = EcbServiceImpl {
        db_pool: db_pool.clone(),
    };
    let search_service = AuthorizedSearchService::new(db_pool.clone());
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
    let _web = web::spawn();
    let _ecb_importer = if std::env::var_os("DISABLE_ECB_IMPORTER").is_some() {
        None
    } else {
        Some(spawn_ecb_importer(db_pool.clone())?)
    };

    Server::builder()
        .add_service(InterceptedService::new(
            TableStructureServiceServer::new(TableStructureHandler {
                db_pool: db_pool.clone(),
            }),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            TableDefinitionServer::new(table_definition_service),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            TableValidationServiceServer::new(table_validation_service),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            TablesDataServer::new(tables_data_service)
                .max_decoding_message_size(TABLES_DATA_MAX_DECODING_MESSAGE_SIZE),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            AccountingServer::new(accounting_service),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            TableScriptServer::new(table_script_service),
            AuthInterceptor,
        ))
        .add_service(AuthServiceServer::new(auth_service))
        .add_service(InterceptedService::new(
            BackupServiceServer::new(backup_service),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            DocumentDataServiceServer::new(document_data_service),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            EcbServiceServer::new(ecb_service),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            SearcherServer::new(search_service),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            Search2Server::new(search2_service),
            AuthInterceptor,
        ))
        .add_service(InterceptedService::new(
            AnalyticsServiceServer::new(analytics_service),
            AuthInterceptor,
        ))
        .add_service(reflection_service)
        .serve(addr)
        .await?;

    Ok(())
}

use tonic::transport::Server;
use tonic_reflection::server::Builder as ReflectionBuilder;

use crate::analytics::{
    AnalyticsEngine, AnalyticsRuntime, AnalyticsServiceImpl, AnalyticsServiceServer,
};
use crate::auth::grpc::AuthServiceImpl;
use crate::auth::middleware::AuthLayer;
use crate::db::{DatabaseConfig, DatabaseMode};
use crate::documents::grpc::DocumentDataServiceImpl;
use crate::dump::grpc::BackupServiceImpl;
use crate::modules::accounting::grpc::AccountingServiceImpl;
use crate::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;
use crate::modules::exchange_rates::ecb::grpc::EcbServiceImpl;
use crate::modules::exchange_rates::ecb::spawn_ecb_importer;
use crate::modules::financial_reports_basic::grpc::FinancialReportsService;
use crate::reporting::{ReportingServiceImpl, ReportingServiceServer};
use crate::search::structured::Search2Service;
#[cfg(feature = "tantivy")]
use crate::search::{
    AuthorizedSearchService, SearcherServer, indexer_task, initialize_search_indexes,
    synchronize_search_index,
};
use crate::search::{
    IndexCommand, SearchAdminService, SearchAdminServiceServer, SearchHealthService,
    SearchHealthServiceServer,
};
use crate::table_definition::grpc::TableDefinitionService;
use crate::table_interaction::grpc::TableInteractionService;
use crate::table_script::grpc::TableScriptService;
use crate::table_structure::grpc::TableStructureHandler;
use crate::table_validation::grpc::TableValidationSvc;
use crate::tables_data::grpc::TablesDataService;
use crate::tables_data::idempotency_cleanup::spawn_post_idempotency_cleanup;
use common::proto::kompress::FILE_DESCRIPTOR_SET;
use common::proto::kompress::{
    accounting::accounting_server::AccountingServer,
    accounting::financial_reports_server::FinancialReportsServer,
    auth::auth_service_server::AuthServiceServer,
    backup::backup_service_server::BackupServiceServer,
    document_data::document_data_service_server::DocumentDataServiceServer,
    ecb::ecb_service_server::EcbServiceServer,
    exchange_rates::exchange_rate_service_server::ExchangeRateServiceServer,
    search2::search2_server::Search2Server,
    table_definition::table_definition_server::TableDefinitionServer,
    table_interaction::table_interaction_server::TableInteractionServer,
    table_script::table_script_server::TableScriptServer,
    table_structure::table_structure_service_server::TableStructureServiceServer,
    table_validation::table_validation_service_server::TableValidationServiceServer,
    tables_data::tables_data_server::TablesDataServer,
};
#[cfg(feature = "tantivy")]
use crate::search::SearcherService;
use std::path::Path;
#[cfg(feature = "tantivy")]
use std::sync::atomic::Ordering;
use std::sync::{Arc, atomic::AtomicBool};
use tokio::sync::mpsc;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;

const TABLES_DATA_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024;
#[cfg(feature = "tantivy")]
const SEARCH_INITIALIZATION_RETRY_DELAY: Duration = Duration::from_secs(5);
/// How long the open calls and the search indexer may take together to end.
/// The port is free before that, so another server may already run on it.
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(30);

pub async fn run_server(
    db_pool: sqlx::PgPool,
    db_config: &DatabaseConfig,
    postgres_binary_dir: Option<&Path>,
    database_mode: DatabaseMode,
) -> Result<(), Box<dyn std::error::Error>> {
    super::install_exchange_rate_sources()?;
    let shutdown = CancellationToken::new();
    let database = crate::db::DatabaseContext::new(db_pool.clone());
    let background = crate::db::background_pool(db_config);
    let data_pool = crate::data_db::connect(db_config)?;
    // Unreachable or broken data must not stop the server; its readers report it.
    if let Err(error) = crate::data_db::prepare(&db_pool, &data_pool).await {
        tracing::error!(%error, "Data database is not ready");
    }

    // Initialize JWT for authentication
    crate::auth::jwt::init_jwt()?;
    {
        let mut connection = db_pool.acquire().await?;
        crate::connection_management::policy::Policy::load(&mut connection).await?;
    }

    // Build the authorization policy from the Rust base plus the stored data
    // grants (see auth::rbac for the two-plane model).
    crate::auth::rbac::init_rbac(&db_pool).await?;
    crate::diagnostics::init_internal_error_recorder(background.clone());

    let listen_address =
        std::env::var("GRPC_LISTEN_ADDRESS").unwrap_or_else(|_| "[::1]:50051".to_string());
    let addr = listen_address.parse()?;
    tracing::info!("Unified Server listening on {}", addr);

    let (indexer_tx, indexer_rx) = mpsc::channel::<IndexCommand>(100); // Buffer of 100 messages
    let search_ready = Arc::new(AtomicBool::new(false));
    #[cfg(feature = "tantivy")]
    let (search_backend, mut indexer_worker) =
        start_search_indexer(&db_pool, background.clone(), indexer_rx, search_ready.clone());
    #[cfg(not(feature = "tantivy"))]
    drop(indexer_rx);
    let mut jobs = vec![
        crate::connection_management::maintenance::start_cleanup(background.clone()),
        spawn_post_idempotency_cleanup(background.clone()),
    ];

    let reflection_service = ReflectionBuilder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1()?;

    let table_definition_service = TableDefinitionService {
        db_pool: database.clone(),
    };
    let table_validation_service = TableValidationSvc {
        db: database.clone(),
    };
    let table_interaction_service = TableInteractionService {
        db_pool: database.clone(),
    };
    let tables_data_service = TablesDataService {
        db_pool: database.clone(),
        indexer_tx: indexer_tx.clone(),
    };
    let accounting_service = AccountingServiceImpl {
        db_pool: db_pool.clone(),
        indexer_tx: indexer_tx.clone(),
    };
    let financial_reports_service = FinancialReportsService {
        db_pool: db_pool.clone(),
    };
    let auth_service = AuthServiceImpl {
        db_pool: db_pool.clone(),
    };
    let backup_service = BackupServiceImpl::new(
        db_pool.clone(),
        data_pool.clone(),
        db_config,
        postgres_binary_dir,
        database_mode,
    )?;
    let document_data_service = DocumentDataServiceImpl {
        db_pool: database.clone(),
    };
    let ecb_service = EcbServiceImpl {
        db_pool: db_pool.clone(),
    };
    let companies_service =
        crate::modules::companies::grpc::CompaniesService::new(database.clone(), data_pool.clone(), indexer_tx.clone(), shutdown.clone())?;
    let pricing_service = crate::modules::pricing::grpc::PricingService {
        db_pool: database.clone(),
        indexer_tx: indexer_tx.clone(),
    };
    let exchange_rate_service = ExchangeRateServiceImpl {
        db_pool: db_pool.clone(),
    };
    let search_admin_service = SearchAdminService::new(db_pool.clone(), indexer_tx.clone());
    let search_health_service = SearchHealthService::new(db_pool.clone(), search_ready.clone());
    #[cfg(feature = "tantivy")]
    let search_service =
        AuthorizedSearchService::with_readiness(database.clone(), search_ready, search_backend);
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
    let reporting_service = ReportingServiceImpl::new(db_pool.clone(), analytics_service.clone());
    // Every service below AuthService is wrapped in this. It verifies the bearer
    // token and rejects one whose session has been revoked, so authentication is
    // a property of being routed to rather than something each handler repeats.
    let auth_layer = AuthLayer::new(db_pool.clone());
    if std::env::var_os("DISABLE_ECB_IMPORTER").is_none() {
        jobs.push(spawn_ecb_importer(background.clone())?);
    }
    jobs.push(crate::modules::einvoicing::spawn_tracking(
        database.on(background.clone()),
        indexer_tx.clone(),
    ));
    jobs.push(companies_service.start_reconciliation(background.clone()));
    if std::env::var_os("DISABLE_CZ_COMPANY_SYNC").is_none() {
        jobs.push(crate::modules::companies_cz::sync::spawn(
            background.clone(), data_pool.clone(), companies_service.wake.clone(),
        ));
    }
    if std::env::var_os("DISABLE_SK_COMPANY_SYNC").is_none() {
        jobs.push(crate::modules::companies_sk::sync::spawn(
            background.clone(), data_pool.clone(), companies_service.wake.clone(),
        ));
    }

    let server = Server::builder()
        .add_service(auth_layer.wrap(common::proto::kompress::ui_assistance::ui_assistance_server::UiAssistanceServer::new(
            crate::ui_assistance::grpc::UiAssistanceService::new(db_pool.clone()))
            .max_decoding_message_size(64 * 1024)))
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
        .add_service(auth_layer.wrap(FinancialReportsServer::new(financial_reports_service)))
        .add_service(auth_layer.wrap(TableScriptServer::new(table_script_service)))
        .add_service(auth_layer.wrap(TableInteractionServer::new(table_interaction_service)))
        // AuthService and ConnectionManagement have public entry points that must be
        // reachable without a token, so its authenticated calls authenticate
        // themselves. See auth::grpc.
        .add_service(AuthServiceServer::new(auth_service))
        .add_service(common::proto::kompress::auth::two_factor_auth_server::TwoFactorAuthServer::new(
            crate::auth::totp::TwoFactorService { pool: db_pool.clone() },
        ).max_decoding_message_size(16 * 1024))
        .add_service(common::proto::kompress::ssh_auth::ssh_auth_server::SshAuthServer::new(
            crate::ssh_auth::grpc::SshAuthService(crate::ssh_auth::SshAuth::new(db_pool.clone())),
        ).max_decoding_message_size(16 * 1024))
        .add_service(common::proto::kompress::connection_management::connection_management_server::ConnectionManagementServer::new(
            crate::connection_management::grpc::ConnectionManagementService { pool: db_pool.clone() },
        ))
        .add_service(auth_layer.wrap(BackupServiceServer::new(backup_service)))
        .add_service(auth_layer.wrap(DocumentDataServiceServer::new(document_data_service)
            .max_decoding_message_size(64 * 1024 * 1024)
            .max_encoding_message_size(64 * 1024 * 1024)))
        .add_service(auth_layer.wrap(EcbServiceServer::new(ecb_service)))
        .add_service(auth_layer.wrap(common::proto::kompress::companies::companies_server::CompaniesServer::new(companies_service)))
        .add_service(auth_layer.wrap(common::proto::kompress::pricing::pricing_server::PricingServer::new(pricing_service)
            .max_decoding_message_size(TABLES_DATA_MAX_DECODING_MESSAGE_SIZE)))
        .add_service(auth_layer.wrap(common::proto::kompress::inventory_valuation::inventory_valuation_server::InventoryValuationServer::new(
            crate::modules::inventory_valuation::grpc::InventoryValuationService { db_pool: db_pool.clone() })
            .max_decoding_message_size(TABLES_DATA_MAX_DECODING_MESSAGE_SIZE)))
        .add_service(auth_layer.wrap(common::proto::kompress::bank_reconciliation::bank_reconciliation_server::BankReconciliationServer::new(
            crate::modules::bank_reconciliation::grpc::BankReconciliationService { db_pool: db_pool.clone(), indexer_tx: indexer_tx.clone() })
            .max_decoding_message_size(9 * 1024 * 1024).max_encoding_message_size(16 * 1024 * 1024)))
        .add_service(auth_layer.wrap(common::proto::kompress::single_entry_accounting::single_entry_accounting_server::SingleEntryAccountingServer::new(
            crate::modules::single_entry_accounting::grpc::SingleEntryAccountingService { db_pool: db_pool.clone() })
            .max_decoding_message_size(9 * 1024 * 1024).max_encoding_message_size(16 * 1024 * 1024)))
        .add_service(auth_layer.wrap(common::proto::kompress::posting_templates::posting_templates_server::PostingTemplatesServer::new(
            crate::modules::posting_templates::grpc::PostingTemplatesService { db_pool: database.clone(), indexer_tx: indexer_tx.clone() })
            .max_decoding_message_size(4 * 1024 * 1024).max_encoding_message_size(16 * 1024 * 1024)))
        .add_service(auth_layer.wrap(common::proto::kompress::connect_tables::connect_tables_setup_server::ConnectTablesSetupServer::new(
            crate::modules::connect_tables::SetupService { db: database.clone() })))
        .add_service(auth_layer.wrap(common::proto::kompress::connect_tables::connect_tables_review_server::ConnectTablesReviewServer::new(
            crate::modules::connect_tables::ReviewService { db: database.clone(), indexer: indexer_tx.clone() })))
        .add_service(auth_layer.wrap(common::proto::kompress::xml::xml_server::XmlServer::new(
            crate::modules::xml::grpc::XmlService { db_pool: database.clone(), indexer_tx: indexer_tx.clone() })
            .max_decoding_message_size(110 * 1024 * 1024).max_encoding_message_size(110 * 1024 * 1024)))
        .add_service(auth_layer.wrap(common::proto::kompress::einvoicing::einvoicing_server::EinvoicingServer::new(
            crate::modules::einvoicing::grpc::EinvoicingService { db_pool: database.clone(), indexer_tx: indexer_tx.clone() })
            // A reviewed PDF on issue, then XML and PDF together on retrieval.
            .max_decoding_message_size(34 * 1024 * 1024).max_encoding_message_size(160 * 1024 * 1024)))
        .add_service(auth_layer.wrap(common::proto::kompress::legal_archive::legal_archive_server::LegalArchiveServer::new(
            crate::modules::legal_archive::grpc::LegalArchiveService { db_pool: database.clone() })
            .max_decoding_message_size(110 * 1024 * 1024).max_encoding_message_size(110 * 1024 * 1024)))
        .add_service(auth_layer.wrap(common::proto::kompress::sales::sales_server::SalesServer::new(
            crate::modules::sales::grpc::SalesService { db_pool: database.clone() })
            .max_decoding_message_size(4 * 1024 * 1024).max_encoding_message_size(16 * 1024 * 1024)))
        .add_service(auth_layer.wrap(ExchangeRateServiceServer::new(exchange_rate_service)));
    #[cfg(feature = "custom_eshop")]
    let server = server.add_service(
        auth_layer.wrap(
            common::proto::kompress::eshop::eshop_server::EshopServer::new(
                crate::modules::eshop::grpc::EshopService {
                    db_pool: database.clone(),
                    indexer_tx: indexer_tx.clone(),
                    worker: crate::modules::eshop::worker::SyncWorker::start(
                        database.on(background),
                        indexer_tx.clone(),
                        &shutdown,
                    ),
                    shutdown: shutdown.clone(),
                },
            )
            .max_decoding_message_size(11 * 1024 * 1024)
            .max_encoding_message_size(16 * 1024 * 1024),
        ),
    );
    #[cfg(feature = "tantivy")]
    let server = server.add_service(auth_layer.wrap(SearcherServer::new(search_service)));
    let stop = || {
        shutdown.cancel();
        database.record_changes.stop();
        for job in &jobs {
            job.abort();
        }
    };
    let serving = server
        .add_service(auth_layer.wrap(SearchAdminServiceServer::new(search_admin_service)))
        .add_service(auth_layer.wrap(SearchHealthServiceServer::new(search_health_service)))
        .add_service(auth_layer.wrap(Search2Server::new(search2_service)))
        .add_service(auth_layer.wrap(AnalyticsServiceServer::new(analytics_service)))
        .add_service(auth_layer.wrap(ReportingServiceServer::new(reporting_service)))
        .add_service(reflection_service)
        .serve_with_shutdown(addr, async {
            shutdown_signal().await;
            tracing::info!("Stopping the server");
            // The port is free from now on, so another server may already do this work.
            stop();
        });
    serve_and_drain(
        serving,
        &shutdown,
        &stop,
        indexer_tx,
        #[cfg(feature = "tantivy")]
        &mut indexer_worker,
    )
    .await?;
    Ok(())
}

async fn serve_and_drain<E>(
    serving: impl Future<Output = Result<(), E>>,
    shutdown: &CancellationToken,
    stop: impl FnOnce(),
    indexer_tx: mpsc::Sender<IndexCommand>,
    #[cfg(feature = "tantivy")] indexer_worker: &mut tokio::task::JoinHandle<()>,
) -> Result<(), E> {
    // Keep a server error even if the indexer runs out of time.
    let mut server_result = Ok(());
    #[cfg(feature = "tantivy")]
    let indexer_abort = indexer_worker.abort_handle();
    let drain = async {
        server_result = serving.await;
        stop();
        drop(indexer_tx);
        #[cfg(feature = "tantivy")]
        if let Err(error) = indexer_worker.await {
            tracing::error!(%error, "Search indexer task failed during shutdown");
        }
    };
    let time_is_up = async {
        shutdown.cancelled().await;
        sleep(SHUTDOWN_LIMIT).await;
    };
    tokio::select! {
        () = drain => {}
        () = time_is_up => {
            tracing::warn!(limit_seconds = SHUTDOWN_LIMIT.as_secs(), "Server shutdown timed out, aborting remaining work");
            // What it has not written stays marked in the database for the next start.
            #[cfg(feature = "tantivy")]
            indexer_abort.abort();
        }
    }
    server_result
}

#[cfg(feature = "tantivy")]
fn start_search_indexer(
    db_pool: &sqlx::PgPool,
    background: sqlx::PgPool,
    indexer_rx: mpsc::Receiver<IndexCommand>,
    search_ready: Arc<AtomicBool>,
) -> (Arc<SearcherService>, tokio::task::JoinHandle<()>) {
    let search_backend = Arc::new(SearcherService::new(db_pool.clone()));
    let worker_search_backend = search_backend.clone();
    let worker = tokio::spawn(async move {
        loop {
            if indexer_rx.is_closed() {
                break;
            }
            if let Err(error) = initialize_search_indexes(&background).await {
                tracing::error!(
                    %error,
                    retry_delay_seconds = SEARCH_INITIALIZATION_RETRY_DELAY.as_secs(),
                    "Failed to initialize search indexes; retrying"
                );
                sleep(SEARCH_INITIALIZATION_RETRY_DELAY).await;
                continue;
            }

            if let Err(error) = synchronize_search_index(&background).await {
                tracing::error!(
                    %error,
                    retry_delay_seconds = SEARCH_INITIALIZATION_RETRY_DELAY.as_secs(),
                    "Failed to catch up the search index; retrying"
                );
                sleep(SEARCH_INITIALIZATION_RETRY_DELAY).await;
                continue;
            }

            if indexer_rx.is_closed() {
                break;
            }
            search_ready.store(true, Ordering::Release);
            if let Err(error) = crate::search::fulltext::indexer::announce_search_ready(&background).await {
                tracing::warn!(%error, "Failed to announce that searches are ready");
            }
            indexer_task(
                background,
                indexer_rx,
                search_ready,
                worker_search_backend,
            )
            .await;
            break;
        }
    });
    (search_backend, worker)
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

#[cfg(all(test, feature = "tantivy"))]
mod tests {
    use super::*;
    use std::future::pending;
    use tokio::time::{Instant, timeout};

    #[tokio::test(start_paused = true)]
    async fn server_completion_closes_the_channel_and_waits_for_the_indexer() {
        let shutdown = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel(1);
        let mut worker = tokio::spawn(async move {
            assert!(rx.recv().await.is_none());
            sleep(Duration::from_secs(1)).await;
        });
        let start = Instant::now();
        let serving = async { Ok::<_, ()>(()) };
        serve_and_drain(serving, &shutdown, || shutdown.cancel(), tx, &mut worker).await.unwrap();
        assert!(shutdown.is_cancelled());
        assert!(worker.is_finished());
        assert_eq!(start.elapsed().as_secs(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_aborts_the_indexer_if_calls_stay_open() {
        let shutdown = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(1);
        let mut worker = tokio::spawn(pending::<()>());
        shutdown.cancel();
        let serving = pending::<Result<(), ()>>();
        let result = serve_and_drain(serving, &shutdown, || {}, tx, &mut worker).await;
        assert_eq!(result, Ok(()));
        let error = timeout(Duration::from_secs(1), worker).await.unwrap().unwrap_err();
        assert!(error.is_cancelled());
    }

    #[tokio::test(start_paused = true)]
    async fn indexer_shares_the_deadline_and_preserves_the_server_error() {
        let shutdown = CancellationToken::new();
        let (tx, _rx) = mpsc::channel(1);
        let mut worker = tokio::spawn(pending::<()>());
        let start = Instant::now();
        shutdown.cancel();
        let serving = async {
            sleep(Duration::from_secs(20)).await;
            Err("server error")
        };
        let result = serve_and_drain(serving, &shutdown, || {}, tx, &mut worker).await;
        assert_eq!(result, Err("server error"));
        assert_eq!(start.elapsed().as_secs(), SHUTDOWN_LIMIT.as_secs());
        let error = timeout(Duration::from_secs(1), worker).await.unwrap().unwrap_err();
        assert!(error.is_cancelled());
    }
}

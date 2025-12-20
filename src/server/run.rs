use tonic::transport::Server;
use tonic_reflection::server::Builder as ReflectionBuilder;

use crate::indexer::{indexer_task, IndexCommand};
use tokio::sync::mpsc;

#[rustfmt::skip]
use crate::server::services::{
    TableStructureHandler,
    TableDefinitionService,
    TablesDataService,
    TableScriptService,
    AuthServiceImpl,
    Search2Service,
};
use crate::table_validation::get::service::TableValidationSvc;
use common::proto::komp_ac::FILE_DESCRIPTOR_SET;
use common::proto::komp_ac::{
    auth::auth_service_server::AuthServiceServer, search2::search2_server::Search2Server,
    table_definition::table_definition_server::TableDefinitionServer,
    table_script::table_script_server::TableScriptServer,
    table_structure::table_structure_service_server::TableStructureServiceServer,
    table_validation::table_validation_service_server::TableValidationServiceServer,
    tables_data::tables_data_server::TablesDataServer,
};
use search::{SearcherServer, SearcherService};

pub async fn run_server(db_pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
    // Initialize JWT for authentication
    crate::auth::logic::jwt::init_jwt()?;

    let addr = "[::1]:50051".parse()?;
    tracing::info!("Unified Server listening on {}", addr);

    // 1. Create the MPSC channel for indexer commands
    let (indexer_tx, indexer_rx) = mpsc::channel::<IndexCommand>(100); // Buffer of 100 messages

    // 2. Spawn the background indexer task
    let indexer_pool = db_pool.clone();
    tokio::spawn(indexer_task(indexer_pool, indexer_rx));

    let reflection_service = ReflectionBuilder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1()?;

    // Initialize services, passing the indexer sender to the relevant ones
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
    let table_script_service = TableScriptService {
        db_pool: db_pool.clone(),
    };
    let auth_service = AuthServiceImpl {
        db_pool: db_pool.clone(),
    };
    let search_service = SearcherService {
        pool: db_pool.clone(),
    };
    let search2_service = Search2Service {
        db_pool: db_pool.clone(),
    };

    Server::builder()
        .add_service(TableStructureServiceServer::new(TableStructureHandler {
            db_pool: db_pool.clone(),
        }))
        .add_service(TableDefinitionServer::new(table_definition_service))
        .add_service(TableValidationServiceServer::new(table_validation_service))
        .add_service(TablesDataServer::new(tables_data_service))
        .add_service(TableScriptServer::new(table_script_service))
        .add_service(AuthServiceServer::new(auth_service))
        .add_service(SearcherServer::new(search_service))
        .add_service(Search2Server::new(search2_service))
        .add_service(reflection_service)
        .serve(addr)
        .await?;

    Ok(())
}

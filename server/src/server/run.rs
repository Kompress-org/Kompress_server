// src/server/run.rs
use tonic::transport::Server;
use tonic_reflection::server::Builder as ReflectionBuilder;

use common::proto::multieko2::FILE_DESCRIPTOR_SET;
use crate::server::services::{
    AdresarService,
    UctovnictvoService,
    TableStructureHandler,
    TableDefinitionService,
    TablesDataService,
    TableScriptService,
    AuthServiceImpl
};
use common::proto::multieko2::{
    adresar::adresar_server::AdresarServer,
    uctovnictvo::uctovnictvo_server::UctovnictvoServer,
    table_structure::table_structure_service_server::TableStructureServiceServer,
    table_definition::table_definition_server::TableDefinitionServer,
    tables_data::tables_data_server::TablesDataServer,
    table_script::table_script_server::TableScriptServer,
    auth::auth_service_server::AuthServiceServer
};
use search::run_search_service;

pub async fn run_server(db_pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
    // Initialize JWT for authentication
    crate::auth::logic::jwt::init_jwt()?;

    // ====================  SEARCH SERVER SETUP ==================
    let search_addr = "[::1]:50052".to_string();
    println!("Spawning Search Service on {}", search_addr);

    tokio::spawn(async move {
        if let Err(e) = run_search_service(&search_addr).await {
            eprintln!("[Error] Search service failed to start: {}", e);
        }
    });
    // ============================================================
    
    let addr = "[::1]:50051".parse()?;

    let reflection_service = ReflectionBuilder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1()?;

    // Initialize services
    let table_definition_service = TableDefinitionService { db_pool: db_pool.clone() };
    let tables_data_service = TablesDataService { db_pool: db_pool.clone() };
    let table_script_service = TableScriptService { db_pool: db_pool.clone() };
    let auth_service = AuthServiceImpl { db_pool: db_pool.clone() };

    Server::builder()
        .add_service(AdresarServer::new(AdresarService { db_pool: db_pool.clone() }))
        .add_service(UctovnictvoServer::new(UctovnictvoService { db_pool: db_pool.clone() }))
        .add_service(TableStructureServiceServer::new(TableStructureHandler { db_pool: db_pool.clone() }))
        .add_service(TableDefinitionServer::new(table_definition_service))
        .add_service(TablesDataServer::new(tables_data_service))
        .add_service(TableScriptServer::new(table_script_service))
        .add_service(AuthServiceServer::new(auth_service))
        .add_service(reflection_service)
        .serve(addr)
        .await?;

    Ok(())
}

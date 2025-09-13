// src/server/services/table_validation_service.rs

use tonic::transport::Server;
use sqlx::PgPool;

use common::proto::komp_ac::table_validation::table_validation_service_server::TableValidationServiceServer;
use crate::table_validation::get::service::TableValidationSvc;

pub fn svc(db: PgPool) -> TableValidationServiceServer<TableValidationSvc> {
    TableValidationServiceServer::new(TableValidationSvc { db })
}

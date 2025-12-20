// src/server/services/table_validation_service.rs

use sqlx::PgPool;

use crate::table_validation::get::service::TableValidationSvc;
use common::proto::komp_ac::table_validation::table_validation_service_server::TableValidationServiceServer;

pub fn svc(db: PgPool) -> TableValidationServiceServer<TableValidationSvc> {
    TableValidationServiceServer::new(TableValidationSvc { db })
}

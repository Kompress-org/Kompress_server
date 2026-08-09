// src/server/services/table_structure_service.rs
use crate::table_structure::handlers::get_table_structure;
use common::proto::komp_ac::table_structure::table_structure_service_server::TableStructureService;
use common::proto::komp_ac::table_structure::{
    GetTableStructureRequest, GetTableStructureResponse,
};
use crate::auth::logic::rbac;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

#[derive(Debug)]
pub struct TableStructureHandler {
    pub db_pool: PgPool,
}

impl TableStructureHandler {
    pub fn new(db_pool: PgPool) -> Self {
        Self { db_pool }
    }
}

#[tonic::async_trait]
impl TableStructureService for TableStructureHandler {
    async fn get_table_structure(
        &self,
        request: Request<GetTableStructureRequest>,
    ) -> Result<Response<GetTableStructureResponse>, Status> {
        // A table's shape is what a data role needs in order to enter rows, so
        // read access to the table is enough; structural roles get it through
        // their own area.
        // Only a plain denial falls through to the per-table check; anything
        // else (an uninitialized policy, a poisoned lock) is a real fault and
        // must not be reported as a permission problem.
        if let Err(error) = rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await {
            if error.code() != tonic::Code::PermissionDenied {
                return Err(error);
            }
            let profile_name = request.get_ref().profile_name.clone();
            for table_name in request.get_ref().table_names.clone() {
                rbac::authorize_table(
                    &self.db_pool,
                    &request,
                    &profile_name,
                    &table_name,
                    rbac::action::READ,
                )
                .await?;
            }
        }
        let req_payload = request.into_inner();
        let response = get_table_structure(&self.db_pool, req_payload).await?;
        Ok(Response::new(response))
    }
}

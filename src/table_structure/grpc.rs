// src/table_structure/grpc.rs
use crate::auth::rbac;
use crate::table_structure::{get_table_import_descriptor, get_table_structure_seen_by};
use common::proto::kompress::table_structure::table_structure_service_server::TableStructureService;
use common::proto::kompress::table_structure::{
    GetTableImportDescriptorRequest, GetTableImportDescriptorResponse, GetTableStructureRequest,
    GetTableStructureResponse,
};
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
        // their own area. A bulk transfer needs the shape for the same reason
        // -- the columns a CSV is mapped onto, and the columns an export writes
        // out -- so either transfer grant answers here too, on the table it was
        // granted on.
        // Only a plain denial falls through to the per-table check; anything
        // else (an uninitialized policy, a poisoned lock) is a real fault and
        // must not be reported as a permission problem.
        let mut limited_role = None;
        if let Err(error) = rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await {
            if error.code() != tonic::Code::PermissionDenied {
                return Err(error);
            }
            let role = rbac::role_of(&self.db_pool, &request).await?;
            let profile_name = request.get_ref().profile_name.clone();
            for table_name in request.get_ref().table_names.clone() {
                rbac::authorize_table_for_role_any(
                    &self.db_pool,
                    &role,
                    &profile_name,
                    &table_name,
                    &[
                        rbac::action::READ,
                        rbac::action::EXPORT,
                        rbac::action::IMPORT,
                    ],
                )
                .await?;
            }
            limited_role = Some(role);
        }
        let req_payload = request.into_inner();
        let response =
            get_table_structure_seen_by(&self.db_pool, req_payload, limited_role.as_deref()).await?;
        Ok(Response::new(response))
    }

    async fn get_table_import_descriptor(
        &self,
        request: Request<GetTableImportDescriptorRequest>,
    ) -> Result<Response<GetTableImportDescriptorResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        if let Err(error) = rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await {
            if error.code() != tonic::Code::PermissionDenied {
                return Err(error);
            }
            rbac::authorize_table_for_role_any(
                &self.db_pool,
                &role,
                &request.get_ref().profile_name,
                &request.get_ref().table_name,
                &[rbac::action::READ, rbac::action::IMPORT],
            )
            .await?;
        }
        let mut response =
            get_table_import_descriptor(&self.db_pool, request.into_inner()).await?;
        // Matching a link by a column of the linked table reads that table, so
        // the columns are offered only to a role that may read it.
        for link in response
            .fields
            .iter_mut()
            .filter_map(|field| field.link.as_mut())
        {
            if !rbac::may_read_table_definition(&self.db_pool, &role, link.target_table_id).await? {
                link.target_match_columns.clear();
            }
        }
        Ok(Response::new(response))
    }
}

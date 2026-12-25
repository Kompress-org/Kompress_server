use common::proto::kompress::connect_tables as api;
use tonic::{Request, Response, Status};

pub(crate) struct SetupService {
    pub db: crate::db::DatabaseContext,
}

pub(super) async fn load(
    connection: &mut sqlx::PgConnection,
    schema_id: i64,
    name: &str,
) -> Result<api::Connection, Status> {
    Err(Status::unimplemented(""))
}

#[tonic::async_trait]
impl api::connect_tables_setup_server::ConnectTablesSetup for SetupService {
    async fn list_connections(
        &self,
        _: Request<api::ConnectionsRequest>,
    ) -> Result<Response<api::Connections>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn put_connection(
        &self,
        _: Request<api::PutConnectionRequest>,
    ) -> Result<Response<api::Connection>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn delete_connection(
        &self,
        _: Request<api::DeleteConnectionRequest>,
    ) -> Result<Response<api::DeleteConnectionResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn list_presets(
        &self,
        _: Request<api::ConnectionsRequest>,
    ) -> Result<Response<api::Connections>, Status> {
        Err(Status::unimplemented(""))
    }
}

// src/server/services/tables_data_service.rs

use crate::indexer::IndexCommand;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use crate::auth::logic::jwt::Claims;
use crate::shared::temporal::validate_timezone;
use crate::tables_data::handlers::{
    delete_table_data, get_table_data_count,
    post_table_data_for_timezone, post_table_data_bulk_for_timezone, put_table_data_for_timezone,
    get_table_data_for_timezone, get_table_data_by_position_for_timezone,
};
use common::proto::komp_ac::common::CountResponse;
use common::proto::komp_ac::tables_data::tables_data_server::TablesData;
use common::proto::komp_ac::tables_data::{
    DeleteTableDataRequest, DeleteTableDataResponse, GetTableDataByPositionRequest,
    GetTableDataCountRequest, GetTableDataRequest, GetTableDataResponse, PostTableDataBulkRequest,
    PostTableDataBulkResponse, PostTableDataRequest, PostTableDataResponse, PutTableDataRequest,
    PutTableDataResponse,
};
use sqlx::PgPool;

#[derive(Debug)]
pub struct TablesDataService {
    pub db_pool: PgPool,
    pub indexer_tx: mpsc::Sender<IndexCommand>,
}

fn authorize_accountant<T>(request: &Request<T>) -> Result<(), Status> {
    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or(Status::unauthenticated("Missing authentication claims"))?;

    if claims.role != "accountant" {
        return Err(Status::permission_denied(
            "Only accountant role can modify table data",
        ));
    }

    Ok(())
}

fn authorize_admin<T>(request: &Request<T>) -> Result<(), Status> {
    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or(Status::unauthenticated("Missing authentication claims"))?;

    if claims.role != "admin" {
        return Err(Status::permission_denied(
            "Only admin role can perform bulk table data operations",
        ));
    }

    Ok(())
}

async fn load_user_timezone(
    db_pool: &PgPool,
    request: &Request<impl Send + Sync>,
) -> Result<String, Status> {
    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or(Status::unauthenticated("Missing authentication claims"))?;

    let timezone = sqlx::query_scalar::<_, String>("SELECT timezone FROM users WHERE id = $1")
        .bind(claims.sub)
        .fetch_optional(db_pool)
        .await
        .map_err(|error| Status::internal(format!("Failed to load user timezone: {}", error)))?
        .ok_or_else(|| Status::unauthenticated("Authenticated user not found"))?;
    validate_timezone(&timezone).map_err(|error| {
        Status::internal(format!("Stored user timezone is invalid: {}", error.message()))
    })?;
    Ok(timezone)
}

#[tonic::async_trait]
impl TablesData for TablesDataService {
    async fn post_table_data(
        &self,
        request: Request<PostTableDataRequest>,
    ) -> Result<Response<PostTableDataResponse>, Status> {
        authorize_accountant(&request)?;
        let user_timezone = load_user_timezone(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let response = post_table_data_for_timezone(&self.db_pool, request, &self.indexer_tx, &user_timezone).await?;
        Ok(Response::new(response))
    }

    // BULK api is for admin only from the import page of client
    async fn post_table_data_bulk(
        &self,
        request: Request<PostTableDataBulkRequest>,
    ) -> Result<Response<PostTableDataBulkResponse>, Status> {
        authorize_admin(&request)?;
        let user_timezone = load_user_timezone(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let response = post_table_data_bulk_for_timezone(&self.db_pool, request, &self.indexer_tx, &user_timezone).await?;
        Ok(Response::new(response))
    }

    async fn put_table_data(
        &self,
        request: Request<PutTableDataRequest>,
    ) -> Result<Response<PutTableDataResponse>, Status> {
        authorize_accountant(&request)?;
        let user_timezone = load_user_timezone(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let response = put_table_data_for_timezone(&self.db_pool, request, &self.indexer_tx, &user_timezone).await?;
        Ok(Response::new(response))
    }

    async fn delete_table_data(
        &self,
        request: Request<DeleteTableDataRequest>,
    ) -> Result<Response<DeleteTableDataResponse>, Status> {
        authorize_accountant(&request)?;
        let request = request.into_inner();
        let response = delete_table_data(&self.db_pool, request, &self.indexer_tx).await?;
        Ok(Response::new(response))
    }

    async fn get_table_data(
        &self,
        request: Request<GetTableDataRequest>,
    ) -> Result<Response<GetTableDataResponse>, Status> {
        let user_timezone = load_user_timezone(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let response = get_table_data_for_timezone(&self.db_pool, request, &user_timezone).await?;
        Ok(Response::new(response))
    }

    async fn get_table_data_count(
        &self,
        request: Request<GetTableDataCountRequest>,
    ) -> Result<Response<CountResponse>, Status> {
        let request = request.into_inner();
        let response = get_table_data_count(&self.db_pool, request).await?;
        Ok(Response::new(response))
    }

    async fn get_table_data_by_position(
        &self,
        request: Request<GetTableDataByPositionRequest>,
    ) -> Result<Response<GetTableDataResponse>, Status> {
        let user_timezone = load_user_timezone(&self.db_pool, &request).await?;
        let request = request.into_inner();
        let response = get_table_data_by_position_for_timezone(&self.db_pool, request, &user_timezone).await?;
        Ok(Response::new(response))
    }
}

#[cfg(test)]
mod tests {
    use super::{authorize_accountant, authorize_admin};
    use crate::auth::logic::jwt::Claims;
    use time::OffsetDateTime;
    use tonic::{Code, Request};
    use uuid::Uuid;

    fn make_claims(role: &str) -> Claims {
        Claims {
            sub: Uuid::nil(),
            exp: OffsetDateTime::now_utc().unix_timestamp() + 60,
            role: role.to_string(),
            username: "test-user".to_string(),
        }
    }

    #[test]
    fn authorize_accountant_allows_accountant_role() {
        let mut request = Request::new(());
        request.extensions_mut().insert(make_claims("accountant"));

        let result = authorize_accountant(&request);

        assert!(result.is_ok());
    }

    #[test]
    fn authorize_accountant_rejects_non_accountant_role() {
        let mut request = Request::new(());
        request.extensions_mut().insert(make_claims("admin"));

        let error = authorize_accountant(&request).expect_err("non-accountant should be rejected");

        assert_eq!(error.code(), Code::PermissionDenied);
        assert_eq!(
            error.message(),
            "Only accountant role can modify table data"
        );
    }

    #[test]
    fn authorize_accountant_requires_authorization_header() {
        let request = Request::new(());

        let error = authorize_accountant(&request).expect_err("missing claims should be rejected");

        assert_eq!(error.code(), Code::Unauthenticated);
        assert_eq!(error.message(), "Missing authentication claims");
    }

    #[test]
    fn authorize_admin_allows_admin_role() {
        let mut request = Request::new(());
        request.extensions_mut().insert(make_claims("admin"));

        let result = authorize_admin(&request);

        assert!(result.is_ok());
    }

    #[test]
    fn authorize_admin_rejects_non_admin_role() {
        let mut request = Request::new(());
        request.extensions_mut().insert(make_claims("accountant"));

        let error = authorize_admin(&request).expect_err("non-admin should be rejected");

        assert_eq!(error.code(), Code::PermissionDenied);
        assert_eq!(
            error.message(),
            "Only admin role can perform bulk table data operations"
        );
    }

    #[test]
    fn authorize_admin_requires_authorization_header() {
        let request = Request::new(());

        let error = authorize_admin(&request).expect_err("missing claims should be rejected");

        assert_eq!(error.code(), Code::Unauthenticated);
        assert_eq!(error.message(), "Missing authentication claims");
    }
}

// src/server/services/auth_service.rs
use crate::auth::handlers::{
    login::{authorization_snapshot, login},
    register::register,
    roles::{add_role, list_roles, remove_role},
    timezone::set_timezone as save_timezone,
};
use crate::auth::logic::jwt;
use common::proto::komp_ac::auth::{
    AddRoleRequest, AuthResponse, AuthorizationSnapshot, GetAuthorizationRequest,
    ListRolesRequest, ListRolesResponse, LoginRequest, LoginResponse, RegisterRequest,
    RemoveRoleRequest, Role, SetTimezoneRequest, UserPreferences, auth_service_server::AuthService,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

#[derive(Debug)]
pub struct AuthServiceImpl {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl AuthService for AuthServiceImpl {
    async fn register(
        &self,
        request: Request<RegisterRequest>,
    ) -> Result<Response<AuthResponse>, Status> {
        let response = register(&self.db_pool, request.into_inner()).await?;
        Ok(response)
    }

    async fn login(
        &self,
        request: Request<LoginRequest>,
    ) -> Result<Response<LoginResponse>, Status> {
        let response = login(&self.db_pool, request.into_inner()).await?;
        Ok(response)
    }

    async fn get_authorization(
        &self,
        request: Request<GetAuthorizationRequest>,
    ) -> Result<Response<AuthorizationSnapshot>, Status> {
        let token = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or_else(|| Status::unauthenticated("Missing authorization header"))?;
        let claims =
            jwt::validate_token(token).map_err(|e| Status::unauthenticated(e.to_string()))?;
        let snapshot = authorization_snapshot(&claims.role)?;

        Ok(Response::new(snapshot))
    }

    async fn set_timezone(
        &self,
        request: Request<SetTimezoneRequest>,
    ) -> Result<Response<UserPreferences>, Status> {
        save_timezone(&self.db_pool, request).await
    }

    async fn list_roles(
        &self,
        request: Request<ListRolesRequest>,
    ) -> Result<Response<ListRolesResponse>, Status> {
        list_roles(&self.db_pool, request).await
    }

    async fn add_role(
        &self,
        request: Request<AddRoleRequest>,
    ) -> Result<Response<Role>, Status> {
        add_role(&self.db_pool, request).await
    }

    async fn remove_role(
        &self,
        request: Request<RemoveRoleRequest>,
    ) -> Result<Response<Role>, Status> {
        remove_role(&self.db_pool, request).await
    }
}

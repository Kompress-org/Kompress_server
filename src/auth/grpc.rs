// src/auth/grpc.rs
//
// AuthService deliberately does not sit behind AuthInterceptor: Register and
// Login have to be reachable without a token. Authenticated calls
// authenticate themselves with `authenticate` and are then authorized inside
// the handlers.
use crate::auth::handlers::{
    login::{authorization_snapshot, login},
    password::{change_password, reset_user_password},
    register::register,
    roles::{
        add_role, grant_permission, list_grantable_objects, list_role_permissions, list_roles,
        remove_role, revoke_permission,
    },
    timezone::set_timezone as save_timezone,
    users::{assign_user_role, list_users},
};
use crate::auth::middleware::authenticate;
use crate::auth::identity::rate_limit;
use common::proto::komp_ac::auth::{
    AddRoleRequest, AssignUserRoleRequest, AuthResponse, AuthorizationSnapshot,
    ChangePasswordRequest, GetAuthorizationRequest, GrantPermissionRequest,
    ListGrantableObjectsRequest, ListGrantableObjectsResponse, ListRolePermissionsRequest,
    ListRolesRequest, ListRolesResponse, ListUsersRequest, ListUsersResponse, LoginRequest,
    LoginResponse, PasswordOperationResponse, RegisterRequest, RemoveRoleRequest,
    ResetUserPasswordRequest, RevokePermissionRequest, Role, RolePermissions, SetTimezoneRequest,
    UserPreferences, UserSummary,
    auth_service_server::AuthService,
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
        rate_limit::check_registration(&request)?;
        register(&self.db_pool, request.into_inner()).await
    }

    async fn login(
        &self,
        request: Request<LoginRequest>,
    ) -> Result<Response<LoginResponse>, Status> {
        rate_limit::check_login(&request)?;
        login(&self.db_pool, request.into_inner()).await
    }

    async fn change_password(
        &self,
        mut request: Request<ChangePasswordRequest>,
    ) -> Result<Response<PasswordOperationResponse>, Status> {
        authenticate(&mut request)?;
        change_password(&self.db_pool, request).await
    }

    async fn get_authorization(
        &self,
        mut request: Request<GetAuthorizationRequest>,
    ) -> Result<Response<AuthorizationSnapshot>, Status> {
        authenticate(&mut request)?;
        let role = crate::auth::rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(authorization_snapshot(&role)?))
    }

    async fn set_timezone(
        &self,
        request: Request<SetTimezoneRequest>,
    ) -> Result<Response<UserPreferences>, Status> {
        save_timezone(&self.db_pool, request).await
    }

    async fn list_roles(
        &self,
        mut request: Request<ListRolesRequest>,
    ) -> Result<Response<ListRolesResponse>, Status> {
        authenticate(&mut request)?;
        list_roles(&self.db_pool, request).await
    }

    async fn add_role(&self, mut request: Request<AddRoleRequest>) -> Result<Response<Role>, Status> {
        authenticate(&mut request)?;
        add_role(&self.db_pool, request).await
    }

    async fn remove_role(
        &self,
        mut request: Request<RemoveRoleRequest>,
    ) -> Result<Response<Role>, Status> {
        authenticate(&mut request)?;
        remove_role(&self.db_pool, request).await
    }

    async fn grant_permission(
        &self,
        mut request: Request<GrantPermissionRequest>,
    ) -> Result<Response<RolePermissions>, Status> {
        authenticate(&mut request)?;
        grant_permission(&self.db_pool, request).await
    }

    async fn revoke_permission(
        &self,
        mut request: Request<RevokePermissionRequest>,
    ) -> Result<Response<RolePermissions>, Status> {
        authenticate(&mut request)?;
        revoke_permission(&self.db_pool, request).await
    }

    async fn list_role_permissions(
        &self,
        mut request: Request<ListRolePermissionsRequest>,
    ) -> Result<Response<RolePermissions>, Status> {
        authenticate(&mut request)?;
        list_role_permissions(&self.db_pool, request).await
    }

    async fn list_grantable_objects(
        &self,
        mut request: Request<ListGrantableObjectsRequest>,
    ) -> Result<Response<ListGrantableObjectsResponse>, Status> {
        authenticate(&mut request)?;
        list_grantable_objects(&self.db_pool, request).await
    }

    async fn assign_user_role(
        &self,
        mut request: Request<AssignUserRoleRequest>,
    ) -> Result<Response<UserSummary>, Status> {
        authenticate(&mut request)?;
        assign_user_role(&self.db_pool, request).await
    }

    async fn reset_user_password(
        &self,
        mut request: Request<ResetUserPasswordRequest>,
    ) -> Result<Response<PasswordOperationResponse>, Status> {
        authenticate(&mut request)?;
        reset_user_password(&self.db_pool, request).await
    }

    async fn list_users(
        &self,
        mut request: Request<ListUsersRequest>,
    ) -> Result<Response<ListUsersResponse>, Status> {
        authenticate(&mut request)?;
        list_users(&self.db_pool, request).await
    }
}

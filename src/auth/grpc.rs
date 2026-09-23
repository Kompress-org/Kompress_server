// src/auth/grpc.rs
//
// AuthService deliberately does not sit behind AuthLayer: Register and Login
// have to be reachable without a token. Authenticated calls authenticate
// themselves with `authenticate`, which runs the same checks the layer does,
// and are then authorized inside the handlers.
use crate::auth::handlers::{
    login::{authorization_snapshot, login},
    password::{change_password, reset_user_password},
    register::register,
    sessions::{logout, revoke_user_sessions},
    roles::{
        add_role, grant_permission, list_grantable_objects, list_role_permissions, list_roles,
        remove_role, revoke_permission,
    },
    timezone::set_timezone as save_timezone,
    users::{assign_user_role, list_users},
};
use crate::auth::middleware::authenticate;
use crate::auth::identity::rate_limit;
use crate::diagnostics::grpc::{get_internal_error, list_internal_errors};
use common::proto::komp_ac::auth::{
    AddRoleRequest, AssignUserRoleRequest, AuthResponse, AuthorizationSnapshot,
    ChangePasswordRequest, GetAuthorizationRequest, GetInternalErrorRequest,
    GetServerIdentityRequest, GrantPermissionRequest,
    InternalError, ListGrantableObjectsRequest, ListGrantableObjectsResponse,
    ListInternalErrorsRequest, ListInternalErrorsResponse, ListRolePermissionsRequest,
    ListRolesRequest, ListRolesResponse, ListUsersRequest, ListUsersResponse, LoginRequest,
    LoginResponse, LogoutRequest, LogoutResponse, PasswordOperationResponse, RegisterRequest,
    RemoveRoleRequest, ResetUserPasswordRequest, RevokePermissionRequest,
    RevokeUserSessionsRequest, RevokeUserSessionsResponse, Role, RolePermissions,
    ServerIdentity, SetTimezoneRequest, UserPreferences, UserSummary,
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
    async fn get_server_identity(
        &self,
        _request: Request<GetServerIdentityRequest>,
    ) -> Result<Response<ServerIdentity>, Status> {
        let instance_id = sqlx::query_scalar::<_, uuid::Uuid>(
            "SELECT instance_id FROM server_identity WHERE singleton",
        )
        .fetch_optional(&self.db_pool)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to read server identity: {error}")))?
        .ok_or_else(|| crate::error::internal("Server identity is missing"))?;
        Ok(Response::new(ServerIdentity {
            instance_id: instance_id.to_string(),
            connection_management_version: 1,
        }))
    }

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
        authenticate(&self.db_pool, &mut request).await?;
        crate::passkeys::proofs::require(&self.db_pool, &request, common::proto::komp_ac::passkeys::Purpose::ChangePassword).await?;
        change_password(&self.db_pool, request).await
    }

    async fn get_authorization(
        &self,
        mut request: Request<GetAuthorizationRequest>,
    ) -> Result<Response<AuthorizationSnapshot>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        let role = crate::auth::rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(authorization_snapshot(&role)?))
    }

    async fn set_timezone(
        &self,
        mut request: Request<SetTimezoneRequest>,
    ) -> Result<Response<UserPreferences>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        save_timezone(&self.db_pool, request).await
    }

    async fn logout(
        &self,
        mut request: Request<LogoutRequest>,
    ) -> Result<Response<LogoutResponse>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        logout(&self.db_pool, request).await
    }

    async fn revoke_user_sessions(
        &self,
        mut request: Request<RevokeUserSessionsRequest>,
    ) -> Result<Response<RevokeUserSessionsResponse>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        revoke_user_sessions(&self.db_pool, request).await
    }

    async fn list_roles(
        &self,
        mut request: Request<ListRolesRequest>,
    ) -> Result<Response<ListRolesResponse>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        list_roles(&self.db_pool, request).await
    }

    async fn add_role(&self, mut request: Request<AddRoleRequest>) -> Result<Response<Role>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        crate::passkeys::proofs::require(&self.db_pool, &request, common::proto::komp_ac::passkeys::Purpose::AddRole).await?;
        add_role(&self.db_pool, request).await
    }

    async fn remove_role(
        &self,
        mut request: Request<RemoveRoleRequest>,
    ) -> Result<Response<Role>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        crate::passkeys::proofs::require(&self.db_pool, &request, common::proto::komp_ac::passkeys::Purpose::RemoveRole).await?;
        remove_role(&self.db_pool, request).await
    }

    async fn grant_permission(
        &self,
        mut request: Request<GrantPermissionRequest>,
    ) -> Result<Response<RolePermissions>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        crate::passkeys::proofs::require(&self.db_pool, &request, common::proto::komp_ac::passkeys::Purpose::GrantPermission).await?;
        grant_permission(&self.db_pool, request).await
    }

    async fn revoke_permission(
        &self,
        mut request: Request<RevokePermissionRequest>,
    ) -> Result<Response<RolePermissions>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        crate::passkeys::proofs::require(&self.db_pool, &request, common::proto::komp_ac::passkeys::Purpose::RevokePermission).await?;
        revoke_permission(&self.db_pool, request).await
    }

    async fn list_role_permissions(
        &self,
        mut request: Request<ListRolePermissionsRequest>,
    ) -> Result<Response<RolePermissions>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        list_role_permissions(&self.db_pool, request).await
    }

    async fn list_grantable_objects(
        &self,
        mut request: Request<ListGrantableObjectsRequest>,
    ) -> Result<Response<ListGrantableObjectsResponse>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        list_grantable_objects(&self.db_pool, request).await
    }

    async fn list_internal_errors(
        &self,
        mut request: Request<ListInternalErrorsRequest>,
    ) -> Result<Response<ListInternalErrorsResponse>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        list_internal_errors(&self.db_pool, request).await
    }

    async fn get_internal_error(
        &self,
        mut request: Request<GetInternalErrorRequest>,
    ) -> Result<Response<InternalError>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        get_internal_error(&self.db_pool, request).await
    }

    async fn assign_user_role(
        &self,
        mut request: Request<AssignUserRoleRequest>,
    ) -> Result<Response<UserSummary>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        crate::passkeys::proofs::require(&self.db_pool, &request, common::proto::komp_ac::passkeys::Purpose::AssignRole).await?;
        assign_user_role(&self.db_pool, request).await
    }

    async fn reset_user_password(
        &self,
        mut request: Request<ResetUserPasswordRequest>,
    ) -> Result<Response<PasswordOperationResponse>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        crate::passkeys::proofs::require(&self.db_pool, &request, common::proto::komp_ac::passkeys::Purpose::ResetPassword).await?;
        reset_user_password(&self.db_pool, request).await
    }

    async fn list_users(
        &self,
        mut request: Request<ListUsersRequest>,
    ) -> Result<Response<ListUsersResponse>, Status> {
        authenticate(&self.db_pool, &mut request).await?;
        list_users(&self.db_pool, request).await
    }
}

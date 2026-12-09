// src/auth/handlers/sessions.rs
//
// Logout, and its administrative counterpart.

use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::{rbac, sessions};
use common::proto::kompress::auth::{
    LogoutRequest, LogoutResponse, RevokeUserSessionsRequest, RevokeUserSessionsResponse,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

pub async fn logout(
    pool: &PgPool,
    request: Request<LogoutRequest>,
) -> Result<Response<LogoutResponse>, Status> {
    let user_id = rbac::claims(&request)?.sub;
    // Read before revoking: afterwards the caller's token no longer
    // authenticates, and the record should say which role was signed out.
    let role = rbac::role_of(pool, &request).await?;

    let session = request
        .extensions()
        .get::<crate::connection_management::SessionId>()
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-e19fd8522c51"))?;
    crate::connection_management::sessions::revoke(pool, session.0, user_id).await?;

    audit::succeeded(
        pool,
        AuthEvent::LoggedOut,
        AuthEventRecord::new()
            .actor(user_id, role.as_str())
            .detail(session.0.to_string()),
    )
    .await;

    Ok(Response::new(LogoutResponse {}))
}

pub async fn revoke_user_sessions(
    pool: &PgPool,
    request: Request<RevokeUserSessionsRequest>,
) -> Result<Response<RevokeUserSessionsResponse>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::USER).await?;
    let actor_role = rbac::role_of(pool, &request).await?;
    let actor_id = rbac::claims(&request)?.sub;
    let username = request.into_inner().username;

    let target =
        sqlx::query!("SELECT id, role FROM users WHERE username = $1", &username)
            .fetch_optional(pool)
            .await
            .map(|row| row.map(|row| (row.id, row.role)))
            .map_err(|error| {
                crate::error::internal(format!("Failed to load target user: {error}"))
            })?
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::NotFound,
                    "server-template-6985203b7626",
                    &[("v0", format!("{}", username))],
                )
            })?;
    let (target_id, target_role) = target;

    // Same ranking rule as a password reset: evicting a user is administering
    // them, and nobody administers their own level or above.
    if !rbac::outranks(&actor_role, &target_role) {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-246ca6e1fa44",
            &[
                ("v0", format!("{}", actor_role)),
                ("v1", format!("{}", target_role)),
            ],
        ));
    }

    sessions::revoke_all_if_role(pool, target_id, &target_role).await?;

    audit::succeeded(
        pool,
        AuthEvent::SessionsRevoked,
        AuthEventRecord::new()
            .actor(actor_id, actor_role.as_str())
            .subject_user(target_id, username.as_str()),
    )
    .await;

    Ok(Response::new(RevokeUserSessionsResponse {}))
}

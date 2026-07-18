// src/auth/handlers/login.rs
use crate::auth::logic::{jwt, rbac};
use crate::db::PgPool;
use bcrypt::verify;
use common::proto::komp_ac::auth::{
    AuthorizationSnapshot, LoginRequest, LoginResponse, Permission,
};
use sqlx::Row;
use tonic::{Response, Status};

pub async fn login(
    pool: &PgPool,
    request: LoginRequest,
) -> Result<Response<LoginResponse>, Status> {
    let user = sqlx::query(
        r#"
        SELECT id, username, password_hash, role, timezone
        FROM users
        WHERE username = $1 OR email = $1
        "#,
    )
    .bind(request.identifier)
    .fetch_optional(pool)
    .await
    .map_err(|e| Status::internal(e.to_string()))?
    .ok_or_else(|| Status::unauthenticated("Invalid credentials"))?;

    // Handle the optional password_hash
    let password_hash: Option<String> = user.try_get("password_hash")
        .map_err(|error| Status::internal(error.to_string()))?;
    let password_hash = password_hash
        .ok_or_else(|| Status::internal("User account has no password set"))?;

    // Verify the password
    if !verify(&request.password, &password_hash).map_err(|e| Status::internal(e.to_string()))? {
        return Err(Status::unauthenticated("Invalid credentials"));
    }

    let user_id = user.try_get("id").map_err(|error| Status::internal(error.to_string()))?;
    let role: String = user.try_get("role").map_err(|error| Status::internal(error.to_string()))?;
    let username: String = user.try_get("username").map_err(|error| Status::internal(error.to_string()))?;
    let timezone: String = user.try_get("timezone").map_err(|error| Status::internal(error.to_string()))?;
    let token = jwt::generate_token(user_id, &role, &username)
        .map_err(|e| Status::internal(e.to_string()))?;
    let authorization = authorization_snapshot(&role)?;

    Ok(Response::new(LoginResponse {
        access_token: token,
        token_type: "Bearer".to_string(),
        expires_in: 86400, // 24 hours
        user_id: user_id.to_string(),
        role,
        username,
        authorization: Some(authorization),
        timezone,
    }))
}

pub fn authorization_snapshot(role: &str) -> Result<AuthorizationSnapshot, Status> {
    let permissions = rbac::effective_permissions(role)
        .map_err(|e| Status::internal(e.to_string()))?
        .into_iter()
        .map(|(resource, action)| Permission { resource, action })
        .collect();

    Ok(AuthorizationSnapshot {
        role: role.to_string(),
        permissions,
    })
}

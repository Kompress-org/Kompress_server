// src/auth/handlers/login.rs
use crate::auth::logic::{jwt, rbac};
use crate::db::PgPool;
use bcrypt::verify;
use common::proto::komp_ac::auth::{
    AuthorizationSnapshot, LoginRequest, LoginResponse, Permission,
};
use tonic::{Response, Status};

#[derive(sqlx::FromRow)]
struct LoginUser {
    id: uuid::Uuid,
    username: String,
    password_hash: Option<String>,
    role: String,
    timezone: String,
    phone_country: String,
}

pub async fn login(
    pool: &PgPool,
    request: LoginRequest,
) -> Result<Response<LoginResponse>, Status> {
    let user = sqlx::query_as::<_, LoginUser>(
        r#"
        SELECT id, username, password_hash, role, timezone, phone_country
        FROM users
        WHERE username = $1 OR email = $1
        "#,
    )
    .bind(request.identifier)
    .fetch_optional(pool)
    .await
    .map_err(|e| Status::internal(e.to_string()))?
    .ok_or_else(|| Status::unauthenticated("Invalid credentials"))?;

    // A bootstrap account that has not been claimed yet cannot log in; it has
    // to go through SetInitialPassword first.
    let password_hash = user.password_hash.ok_or_else(|| {
        Status::failed_precondition(
            "This account has no password yet; claim it with SetInitialPassword",
        )
    })?;

    // Verify the password
    if !verify(&request.password, &password_hash).map_err(|e| Status::internal(e.to_string()))? {
        return Err(Status::unauthenticated("Invalid credentials"));
    }

    let token = jwt::generate_token(user.id, &user.role, &user.username)
        .map_err(|e| Status::internal(e.to_string()))?;
    let authorization = authorization_snapshot(&user.role)?;

    Ok(Response::new(LoginResponse {
        access_token: token,
        token_type: "Bearer".to_string(),
        expires_in: 86400, // 24 hours
        user_id: user.id.to_string(),
        role: user.role,
        username: user.username,
        authorization: Some(authorization),
        timezone: user.timezone,
        phone_country: user.phone_country,
    }))
}

pub fn authorization_snapshot(role: &str) -> Result<AuthorizationSnapshot, Status> {
    let permissions = rbac::effective_permissions(role)
        .map_err(|e| Status::internal(e.to_string()))?
        .into_iter()
        .map(|(object, action)| Permission { object, action })
        .collect();

    Ok(AuthorizationSnapshot {
        role: role.to_string(),
        permissions,
    })
}

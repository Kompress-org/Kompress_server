// src/auth/handlers/login.rs
use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::identity::verify_password;
use crate::auth::{jwt, rbac};
use crate::db::PgPool;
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
    let identifier = request.identifier;

    // Every refusal below is audited before it is returned. The identifier is
    // recorded as it was presented: on a failed login it is the only thing
    // known about whoever sent it.
    let refused = |detail: &'static str| AuthEventRecord::new().actor_name(identifier.as_str()).detail(detail);

    let mut users = sqlx::query_as::<_, LoginUser>(
        r#"
        SELECT id, username, password_hash, role, timezone, phone_country
        FROM users
        WHERE username = $1 OR email = $1
        "#,
    )
    .bind(&identifier)
    .fetch_all(pool)
    .await
    .map_err(crate::shared::error::internal)?;

    if users.len() > 1 {
        audit::failed(
            pool,
            AuthEvent::LoginFailed,
            refused("Identifier matches more than one account"),
        )
        .await;
        tracing::error!(identifier, "ambiguous username/email login identifier");
        return Err(Status::unauthenticated("Invalid credentials"));
    }

    let Some(user) = users.pop() else {
        audit::failed(pool, AuthEvent::LoginFailed, refused("No such username or email")).await;
        return Err(Status::unauthenticated("Invalid credentials"));
    };

    // A bootstrap account that has not been claimed yet cannot log in; it has
    // to go through SetInitialPassword first.
    let Some(password_hash) = user.password_hash else {
        audit::failed(
            pool,
            AuthEvent::LoginFailed,
            refused("Account has not been claimed yet").subject_user(user.id, user.username.as_str()),
        )
        .await;
        return Err(Status::failed_precondition(
            "This account has no password yet; claim it with SetInitialPassword",
        ));
    };

    // Verify the password
    if !verify_password(&request.password, &password_hash)
        .await
        .map_err(super::password_error)?
    {
        audit::failed(
            pool,
            AuthEvent::LoginFailed,
            refused("Wrong password").subject_user(user.id, user.username.as_str()),
        )
        .await;
        return Err(Status::unauthenticated("Invalid credentials"));
    }

    let token = jwt::generate_token(user.id)
        .map_err(|e| crate::shared::error::internal(e.to_string()))?;

    audit::succeeded(
        pool,
        AuthEvent::LoginSucceeded,
        AuthEventRecord::new()
            .actor(user.id, user.role.as_str())
            .actor_name(user.username.as_str()),
    )
    .await;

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
        .map_err(|e| crate::shared::error::internal(e.to_string()))?
        .into_iter()
        .map(|(object, action)| Permission { object, action })
        .collect();

    Ok(AuthorizationSnapshot {
        role: role.to_string(),
        permissions,
    })
}

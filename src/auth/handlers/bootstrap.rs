// src/auth/handlers/bootstrap.rs
//
// A fresh database ships with `superadmin` and `admin` accounts that have no
// password. An account in that state cannot authenticate at all -- the only
// thing it accepts is the call below, which sets a password once and turns it
// into an ordinary account.
//
// Between deploying a fresh database and someone claiming these accounts, the
// first caller to reach the server becomes superadmin. That window is the price
// of a zero-configuration bootstrap; close it by not exposing a fresh server
// publicly before claiming the accounts.

use crate::auth::error::AuthError;
use crate::auth::identity::hash_password;
use common::proto::komp_ac::auth::{AuthResponse, SetInitialPasswordRequest};
use sqlx::PgPool;
use tonic::{Response, Status};

#[derive(sqlx::FromRow)]
struct ClaimedUser {
    id: uuid::Uuid,
    username: String,
    email: Option<String>,
    role: String,
}

pub async fn set_initial_password(
    pool: &PgPool,
    payload: SetInitialPasswordRequest,
) -> Result<Response<AuthResponse>, Status> {
    if payload.password != payload.password_confirmation {
        return Err(Status::invalid_argument(
            AuthError::PasswordMismatch.to_string(),
        ));
    }
    if payload.password.is_empty() {
        return Err(Status::invalid_argument("Password is required"));
    }

    let password_hash = hash_password(&payload.password)
        .map_err(|e| Status::internal(AuthError::HashingError(e.to_string()).to_string()))?;

    // The `password_hash IS NULL` predicate is the whole guard: it makes this
    // call a one-time claim rather than a password reset anyone could invoke.
    let user = sqlx::query_as::<_, ClaimedUser>(
        r#"
        UPDATE users
        SET password_hash = $2
        WHERE username = $1 AND password_hash IS NULL
        RETURNING id, username, email, role
        "#,
    )
    .bind(&payload.username)
    .bind(&password_hash)
    .fetch_optional(pool)
    .await
    .map_err(|e| Status::internal(AuthError::DatabaseError(e.to_string()).to_string()))?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Account '{}' either does not exist or already has a password",
            payload.username
        ))
    })?;

    Ok(Response::new(AuthResponse {
        id: user.id.to_string(),
        username: user.username,
        email: user.email.unwrap_or_default(),
        role: user.role,
    }))
}

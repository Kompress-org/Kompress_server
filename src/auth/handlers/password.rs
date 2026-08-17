use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::identity::{hash_password, verify_password};
use crate::auth::{rbac, sessions};
use common::proto::komp_ac::auth::{
    ChangePasswordRequest, PasswordOperationResponse, ResetUserPasswordRequest,
};
use sqlx::PgPool;
use tonic::{Request, Response, Status};

use super::login::passwordless_builtin_matches;

#[derive(sqlx::FromRow)]
struct PasswordUser {
    id: uuid::Uuid,
    username: String,
    password_hash: Option<String>,
    role: String,
}

pub async fn change_password(
    pool: &PgPool,
    request: Request<ChangePasswordRequest>,
) -> Result<Response<PasswordOperationResponse>, Status> {
    let user_id = rbac::claims(&request)?.sub;
    let payload = request.into_inner();
    validate_new_password(&payload.new_password, &payload.new_password_confirmation)?;

    let user = find_user_by_id(pool, user_id).await?;
    let current_password_matches = match user.password_hash.as_deref() {
        Some(password_hash) => verify_password(&payload.current_password, password_hash)
            .await
            .map_err(super::password_error)?,
        None => passwordless_builtin_matches(
            &user.username,
            &user.role,
            user.password_hash.as_deref(),
            &payload.current_password,
        ),
    };

    if !current_password_matches {
        audit::failed(
            pool,
            AuthEvent::PasswordChanged,
            AuthEventRecord::new()
                .actor(user.id, user.role.as_str())
                .actor_name(user.username.as_str())
                .detail("Current password was incorrect"),
        )
        .await;
        return Err(Status::unauthenticated("Current password is incorrect"));
    }

    let password_hash = hash_password(&payload.new_password)
        .await
        .map_err(super::password_error)?;
    let update = sqlx::query(
        "UPDATE users SET password_hash = $2
         WHERE id = $1 AND password_hash IS NOT DISTINCT FROM $3",
    )
    .bind(user.id)
    .bind(password_hash)
    .bind(user.password_hash.as_deref())
    .execute(pool)
    .await
    .map_err(database_error)?;
    if update.rows_affected() == 0 {
        return Err(Status::aborted(
            "Password changed concurrently; retry with the current password",
        ));
    }

    // The point of changing a password is usually that the old one, or a
    // session opened with it, is no longer trusted. Leaving already-issued
    // tokens alive would keep whoever holds one signed in for the rest of the
    // token's life. The caller's own token goes with them, so the client has to
    // log in again -- that is the intended cost.
    sessions::revoke_all(pool, user.id).await?;

    audit::succeeded(
        pool,
        AuthEvent::PasswordChanged,
        AuthEventRecord::new()
            .actor(user.id, user.role.as_str())
            .actor_name(user.username.as_str()),
    )
    .await;

    Ok(Response::new(PasswordOperationResponse {}))
}

pub async fn reset_user_password(
    pool: &PgPool,
    request: Request<ResetUserPasswordRequest>,
) -> Result<Response<PasswordOperationResponse>, Status> {
    rbac::authorize_area(pool, &request, rbac::area::USER).await?;
    let actor_role = rbac::role_of(pool, &request).await?;
    let actor_id = rbac::claims(&request)?.sub;
    let payload = request.into_inner();
    validate_new_password(&payload.new_password, &payload.new_password_confirmation)?;

    let target = find_user_by_username(pool, &payload.username).await?;
    if !rbac::outranks(&actor_role, &target.role) {
        return Err(Status::permission_denied(format!(
            "Role '{actor_role}' may not reset the password of a user who holds the role '{}'",
            target.role
        )));
    }

    let password_hash = hash_password(&payload.new_password)
        .await
        .map_err(super::password_error)?;
    let update = sqlx::query(
        "UPDATE users SET password_hash = $2 WHERE id = $1 AND role = $3",
    )
    .bind(target.id)
    .bind(password_hash)
    .bind(&target.role)
    .execute(pool)
    .await
    .map_err(database_error)?;
    if update.rows_affected() == 0 {
        return Err(Status::aborted(
            "The target user's role changed concurrently; retry the reset",
        ));
    }

    // An administrator resetting a password is locking someone out, so the
    // sessions they already hold have to go with the old password.
    sessions::revoke_all(pool, target.id).await?;

    audit::succeeded(
        pool,
        AuthEvent::PasswordReset,
        AuthEventRecord::new()
            .actor(actor_id, actor_role.as_str())
            .subject_user(target.id, target.username.as_str()),
    )
    .await;

    Ok(Response::new(PasswordOperationResponse {}))
}

fn validate_new_password(password: &str, confirmation: &str) -> Result<(), Status> {
    if password.is_empty() {
        return Err(Status::invalid_argument("New password is required"));
    }
    if password != confirmation {
        return Err(Status::invalid_argument("Passwords do not match"));
    }
    Ok(())
}

async fn find_user_by_id(pool: &PgPool, id: uuid::Uuid) -> Result<PasswordUser, Status> {
    sqlx::query_as::<_, PasswordUser>(
        "SELECT id, username, password_hash, role FROM users WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| Status::unauthenticated("Authenticated user no longer exists"))
}

async fn find_user_by_username(pool: &PgPool, username: &str) -> Result<PasswordUser, Status> {
    sqlx::query_as::<_, PasswordUser>(
        "SELECT id, username, password_hash, role FROM users WHERE username = $1",
    )
    .bind(username)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| Status::not_found(format!("User '{username}' not found")))
}

fn database_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Password database operation failed: {error}"))
}

#[cfg(test)]
mod tests {
    use super::validate_new_password;
    use tonic::Code;

    #[test]
    fn new_password_is_required_and_must_match() {
        assert_eq!(
            validate_new_password("", "").unwrap_err().code(),
            Code::InvalidArgument
        );
        assert_eq!(
            validate_new_password("new password", "different")
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert!(validate_new_password("new password", "new password").is_ok());
    }
}

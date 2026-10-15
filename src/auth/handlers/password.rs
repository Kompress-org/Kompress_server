use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::identity::hash_password;
use crate::auth::rbac;
use common::proto::komp_ac::auth::{
    ChangePasswordRequest, PasswordOperationResponse, ResetUserPasswordRequest,
};
use jiff_sqlx::ToSqlx;
use sqlx::PgPool;
use tonic::{Request, Response, Status};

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
    let payload = request.get_ref();
    validate_new_password(&payload.new_password, &payload.new_password_confirmation)?;

    let user = find_user_by_id(pool, user_id).await?;
    let actor = crate::ssh_auth::service::binding(&request)?;
    let session_id = actor.session;
    let password_hash = hash_password(&payload.new_password)
        .await
        .map_err(super::password_error)?;
    // Keep this device signed in while revoking the user's other sessions.
    let mut transaction = pool.begin().await.map_err(database_error)?;
    sqlx::query("SELECT id FROM users WHERE id = $1 FOR UPDATE")
        .bind(user.id)
        .execute(&mut *transaction)
        .await
        .map_err(database_error)?;
    crate::auth::security_policy::verify_password_on(
        &mut transaction,
        actor,
        &payload.current_password,
    )
    .await?;
    crate::auth::security_policy::require_on(
        &mut transaction,
        actor,
        crate::auth::security_policy::Access::Sensitive,
        user.password_hash.is_none(),
    )
    .await?;
    let update = sqlx::query(
        "UPDATE users SET password_hash = $2
         WHERE id = $1 AND password_hash IS NOT DISTINCT FROM $3",
    )
    .bind(user.id)
    .bind(password_hash)
    .bind(user.password_hash.as_deref())
    .execute(&mut *transaction)
    .await
    .map_err(database_error)?;
    if update.rows_affected() == 0 {
        return Err(crate::i18n::status(
            tonic::Code::Aborted,
            "server-d2e4dcf3ca0e",
        ));
    }
    sqlx::query(
        "UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, $3)
         WHERE user_id = $1 AND id <> $2",
    )
    .bind(user.id)
    .bind(session_id)
    .bind(crate::connection_management::sessions::now().to_sqlx())
    .execute(&mut *transaction)
    .await
    .map_err(database_error)?;
    sqlx::query("DELETE FROM auth_totp_challenges WHERE user_id = $1")
        .bind(user.id)
        .execute(&mut *transaction)
        .await
        .map_err(database_error)?;
    sqlx::query("UPDATE connection_sessions SET password_verified_at = $2 WHERE id = $1")
        .bind(session_id)
        .bind(crate::connection_management::sessions::now().to_sqlx())
        .execute(&mut *transaction)
        .await
        .map_err(database_error)?;
    transaction.commit().await.map_err(database_error)?;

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
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-519b0f843d89",
            &[
                ("v0", format!("{}", actor_role)),
                ("v1", format!("{}", target.role)),
            ],
        ));
    }

    let password_hash = hash_password(&payload.new_password)
        .await
        .map_err(super::password_error)?;
    // The expected role makes the authorization decision above concurrency
    // safe, while the single update makes password reset and revocation atomic.
    let update = sqlx::query(
        "UPDATE users SET password_hash = $2, token_epoch = token_epoch + 1
         WHERE id = $1 AND role = $3",
    )
    .bind(target.id)
    .bind(password_hash)
    .bind(&target.role)
    .execute(pool)
    .await
    .map_err(database_error)?;
    if update.rows_affected() == 0 {
        return Err(crate::i18n::status(
            tonic::Code::Aborted,
            "server-00cfda9432fe",
        ));
    }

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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-757b294785e7",
        ));
    }
    if password != confirmation {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b6eb82cd3300",
        ));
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
    .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-bb0bb8377cf2"))
}

async fn find_user_by_username(pool: &PgPool, username: &str) -> Result<PasswordUser, Status> {
    sqlx::query_as::<_, PasswordUser>(
        "SELECT id, username, password_hash, role FROM users WHERE username = $1",
    )
    .bind(username)
    .fetch_optional(pool)
    .await
    .map_err(database_error)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-6985203b7626",
            &[("v0", format!("{}", username))],
        )
    })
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

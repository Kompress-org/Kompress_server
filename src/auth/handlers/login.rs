// src/auth/handlers/login.rs
use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::identity::{check_password_length, verify_password};
use crate::auth::rbac;
use crate::db::PgPool;
use common::proto::kompress::auth::{
    AuthorizationSnapshot, LoginRequest, LoginResponse, Permission,
};
use tonic::{Response, Status};

struct LoginUser {
    id: uuid::Uuid,
    username: String,
    password_hash: Option<String>,
    role: String,
    timezone: String,
    phone_country: String,
    token_epoch: i32,
}

pub(super) fn passwordless_builtin_matches(
    username: &str,
    role: &str,
    password_hash: Option<&str>,
    password: &str,
) -> bool {
    password.is_empty()
        && password_hash.is_none()
        && ((username == rbac::SUPERADMIN && role == rbac::SUPERADMIN)
            || (username == rbac::ADMIN && role == rbac::ADMIN))
}

pub async fn login(
    pool: &PgPool,
    request: LoginRequest,
) -> Result<Response<LoginResponse>, Status> {
    let identifier = request.identifier;

    // Every refusal below is audited before it is returned. The identifier is
    // recorded as it was presented: on a failed login it is the only thing
    // known about whoever sent it.
    let refused = |detail: &'static str| {
        AuthEventRecord::new()
            .actor_name(identifier.as_str())
            .detail(detail)
    };

    // Answered before the account is looked up, so that the different reply
    // does not tell whether the account exists.
    if let Err(error) = check_password_length(&request.password) {
        audit::failed(
            pool,
            AuthEvent::LoginFailed,
            refused("Password is over the length limit"),
        )
        .await;
        return Err(super::password_error(error));
    }

    let mut users = sqlx::query_as!(
        LoginUser,
        r#"
        SELECT id, username, password_hash, role, timezone, phone_country, token_epoch
        FROM users
        WHERE username = $1 OR email = $1
        "#,
        &identifier,
    )
    .fetch_all(pool)
    .await
    .map_err(crate::error::internal)?;

    if users.len() > 1 {
        audit::failed(
            pool,
            AuthEvent::LoginFailed,
            refused("Identifier matches more than one account"),
        )
        .await;
        tracing::error!(identifier, "ambiguous username/email login identifier");
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-7ec371a97f3b",
        ));
    }

    let Some(user) = users.pop() else {
        audit::failed(
            pool,
            AuthEvent::LoginFailed,
            refused("No such username or email"),
        )
        .await;
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-7ec371a97f3b",
        ));
    };

    let password_matches = match user.password_hash.as_deref() {
        Some(password_hash) => verify_password(&request.password, password_hash)
            .await
            .map_err(super::password_error)?,
        None => passwordless_builtin_matches(
            &user.username,
            &user.role,
            user.password_hash.as_deref(),
            &request.password,
        ),
    };

    if !password_matches {
        audit::failed(
            pool,
            AuthEvent::LoginFailed,
            refused("Wrong password").subject_user(user.id, user.username.as_str()),
        )
        .await;
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-7ec371a97f3b",
        ));
    }

    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let current: (i32, Option<String>) =
        sqlx::query!("SELECT token_epoch, password_hash FROM users WHERE id = $1 FOR UPDATE", user.id)
            .fetch_one(&mut *tx)
            .await
            .map(|row| (row.token_epoch, row.password_hash))
            .map_err(crate::error::internal)?;
    if current != (user.token_epoch, user.password_hash.clone()) {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-47aac78f78ca",
        ));
    }
    if let Some(second_factor) = crate::auth::totp::begin_login_on(
        &mut tx,
        user.id,
        user.token_epoch,
        request.client.clone(),
        None,
    )
    .await?
    {
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(Response::new(LoginResponse {
            second_factor: Some(second_factor),
            ..Default::default()
        }));
    }
    let mut session = crate::connection_management::sessions::issue_on(
        &mut tx,
        user.id,
        user.token_epoch,
        request.client,
    )
    .await?;
    crate::connection_management::sessions::authenticated_on(
        &mut tx,
        user.id,
        user.token_epoch,
        &mut session,
        None,
    )
    .await?;
    tx.commit().await.map_err(crate::error::internal)?;
    let token = session.access_token.clone();

    audit::succeeded(
        pool,
        AuthEvent::LoginSucceeded,
        AuthEventRecord::new()
            .actor(user.id, user.role.as_str())
            .actor_name(user.username.as_str())
            .detail(session.session_id.clone()),
    )
    .await;

    let authorization = authorization_snapshot(&user.role)?;

    Ok(Response::new(LoginResponse {
        access_token: token,
        token_type: "Bearer".to_string(),
        expires_in: session
            .access_expires_at
            .parse::<jiff::Timestamp>()
            .map_err(crate::error::internal)?
            .duration_since(crate::connection_management::sessions::now())
            .as_secs()
            .max(0) as i32,
        user_id: user.id.to_string(),
        role: user.role,
        username: user.username,
        authorization: Some(authorization),
        timezone: user.timezone,
        phone_country: user.phone_country,
        requires_security_setup: session.requires_security_setup,
        session: Some(session),
        second_factor: None,
    }))
}

#[cfg(test)]
mod tests {
    use super::{LoginUser, passwordless_builtin_matches};
    use crate::auth::rbac;
    use uuid::Uuid;

    fn passwordless_user(username: &str, role: &str) -> LoginUser {
        LoginUser {
            id: Uuid::new_v4(),
            username: username.to_string(),
            password_hash: None,
            role: role.to_string(),
            timezone: "UTC".to_string(),
            phone_country: "SK".to_string(),
            token_epoch: 0,
        }
    }

    #[test]
    fn seeded_structural_accounts_accept_only_an_empty_password() {
        for (username, role) in [
            (rbac::SUPERADMIN, rbac::SUPERADMIN),
            (rbac::ADMIN, rbac::ADMIN),
        ] {
            let user = passwordless_user(username, role);
            assert!(passwordless_builtin_matches(
                &user.username,
                &user.role,
                user.password_hash.as_deref(),
                ""
            ));
            assert!(!passwordless_builtin_matches(
                &user.username,
                &user.role,
                user.password_hash.as_deref(),
                "password"
            ));
        }
    }

    #[test]
    fn other_null_password_hashes_do_not_enable_passwordless_login() {
        for (username, role) in [
            ("someone", rbac::ADMIN),
            (rbac::ADMIN, rbac::GUEST),
            ("someone", rbac::GUEST),
        ] {
            assert!(!passwordless_builtin_matches(username, role, None, ""));
        }
    }
}

pub fn authorization_snapshot(role: &str) -> Result<AuthorizationSnapshot, Status> {
    let permissions = rbac::effective_permissions(role)
        .map_err(|e| crate::error::internal(e.to_string()))?
        .into_iter()
        .map(|(object, action)| Permission { object, action })
        .collect();

    Ok(AuthorizationSnapshot {
        role: role.to_string(),
        permissions,
    })
}

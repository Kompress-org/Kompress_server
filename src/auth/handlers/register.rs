// src/auth/handlers/register.rs
use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::error::AuthError;
use crate::auth::identity::hash_password;
use crate::column_types::email_address::is_valid_email_address;
use crate::column_types::phone_number::validate_phone_country;
use crate::column_types::temporal::validate_timezone;
use crate::db::PgPool;
use common::proto::kompress::auth::{AuthResponse, RegisterRequest};
use tonic::{Response, Status};

/// Self-registration always lands on `guest`, which holds nothing. Deciding
/// what a user may do is an administrative act, so the role is never taken
/// from the request -- otherwise anyone could register as an admin.
const DEFAULT_ROLE: &str = crate::auth::rbac::GUEST;

const MAX_USERNAME_CHARS: usize = 30;

struct RegisteredUser {
    id: uuid::Uuid,
    username: String,
    email: Option<String>,
    role: String,
}

pub async fn register(
    pool: &PgPool,
    payload: RegisterRequest,
) -> Result<Response<AuthResponse>, Status> {
    // Validate required fields
    if payload.username.trim().is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d18de1563a61",
        ));
    }
    if payload.username.chars().count() > MAX_USERNAME_CHARS {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-af4ec43563df",
            &[("v0", MAX_USERNAME_CHARS.to_string())],
        ));
    }
    if payload.email.trim().is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-aae929110124",
        ));
    }
    if !is_valid_email_address(&payload.email) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4eaf1d802905",
        ));
    }
    if payload.username == payload.email {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-72479a77c0bb",
        ));
    }

    // Validate passwords match
    if payload.password != payload.password_confirmation {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-b6eb82cd3300"));
    }

    validate_timezone(&payload.timezone)?;
    let phone_country = validate_phone_country(&payload.phone_country)?;

    let identity_exists = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1
               FROM users
               WHERE username = $1 OR email = $1
                  OR username = $2 OR email = $2
           ) AS "exists!""#,
        &payload.username,
        &payload.email,
    )
    .fetch_one(pool)
    .await
    .map_err(crate::error::internal)?;
    if identity_exists {
        return Err(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-73fe79e00ade",
        ));
    }

    let password_hash = hash_password(&payload.password)
        .await
        .map_err(super::password_error)?;

    let role_to_insert = DEFAULT_ROLE;
    let mut transaction = pool.begin().await.map_err(crate::error::internal)?;

    // The two advisory locks serialize registrations that mention either
    // identifier. Sorting prevents deadlocks when two requests swap username
    // and email, while the second existence check closes the race between the
    // initial validation and the insert.
    let mut identifiers = [payload.username.as_str(), payload.email.as_str()];
    identifiers.sort_unstable();
    for identifier in identifiers {
        sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", identifier)
            .execute(&mut *transaction)
            .await
            .map_err(crate::error::internal)?;
    }

    let identity_exists = sqlx::query_scalar!(
        r#"SELECT EXISTS (
               SELECT 1
               FROM users
               WHERE username = $1 OR email = $1
                  OR username = $2 OR email = $2
           ) AS "exists!""#,
        &payload.username,
        &payload.email,
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(crate::error::internal)?;
    if identity_exists {
        return Err(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-73fe79e00ade",
        ));
    }

    // Insert user
    let user = sqlx::query_as!(
        RegisteredUser,
        r#"
        INSERT INTO users (username, email, password_hash, role, timezone, phone_country)
        VALUES ($1, $2, $3, $4, $5, $6)
        RETURNING id, username, email, role
        "#,
        payload.username,
        payload.email,
        password_hash,
        role_to_insert,
        payload.timezone,
        AsRef::<str>::as_ref(&phone_country),
    )
    .fetch_one(&mut *transaction)
    .await
    .map_err(|e| {
        if let Some(db_err) = e.as_database_error() {
            if db_err.constraint() == Some("users_role_fkey") {
                return crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-8d0269cbb5f4",
                    &[("v0", format!("{}", role_to_insert))],
                );
            }
            // Check for specific constraint violations
            if let Some(constraint) = db_err.constraint() {
                if constraint.contains("users_username_key") {
                    return crate::i18n::status(
                        tonic::Code::AlreadyExists,
                        "server-extra-fafff666ac86",
                    );
                }
                if constraint.contains("users_email_key") {
                    return crate::i18n::status(
                        tonic::Code::AlreadyExists,
                        "server-extra-81c3408bb445",
                    );
                }
            }
        }
        if e.to_string().contains("duplicate key") {
            crate::i18n::status(tonic::Code::AlreadyExists, "server-final-1f8d96843636")
        } else {
            crate::error::internal(AuthError::DatabaseError(e.to_string()))
        }
    })?;

    transaction.commit().await.map_err(crate::error::internal)?;

    audit::succeeded(
        pool,
        AuthEvent::UserRegistered,
        AuthEventRecord::new()
            .actor(user.id, user.role.as_str())
            .actor_name(user.username.as_str())
            .detail(format!("Self-registered on the '{}' role", user.role)),
    )
    .await;

    let email = user
        .email
        .ok_or_else(|| crate::error::internal("Registered user has no email"))?;

    Ok(Response::new(AuthResponse {
        id: user.id.to_string(),
        username: user.username,
        email,
        role: user.role,
    }))
}

#[cfg(test)]
mod tests {
    use super::register;
    use crate::db::PgPool;
    use common::proto::kompress::auth::RegisterRequest;
    use tonic::Code;

    /// The pool never connects, because the address is refused before the
    /// database is asked whether it is taken.
    #[tokio::test]
    async fn an_address_that_only_looks_like_another_is_refused() {
        let pool = PgPool::connect_lazy("postgres://localhost/register_test").unwrap();
        for email in [
            "\u{200B}admin@firma.sk",
            "admin\u{A0}@firma.sk",
            "\u{202E}admin@firma.sk",
            "admin@firma.sk\u{FEFF}",
            "Admin <admin@firma.sk>",
        ] {
            let error = register(
                &pool,
                RegisterRequest {
                    username: "newcomer".to_string(),
                    email: email.to_string(),
                    password: "correct horse battery staple".to_string(),
                    password_confirmation: "correct horse battery staple".to_string(),
                    timezone: "UTC".to_string(),
                    phone_country: "SK".to_string(),
                },
            )
            .await
            .unwrap_err();

            assert_eq!(error.code(), Code::InvalidArgument, "{email:?}");
            assert_eq!(error.message(), "Invalid email address", "{email:?}");
        }
    }
}

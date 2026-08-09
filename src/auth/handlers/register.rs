// src/auth/handlers/register.rs
use crate::auth::audit::{self, AuthEvent, AuthEventRecord};
use crate::auth::error::AuthError;
use crate::db::PgPool;
use crate::shared::phone_number::validate_phone_country;
use crate::shared::temporal::validate_timezone;
use crate::auth::identity::hash_password;
use common::proto::komp_ac::auth::{AuthResponse, RegisterRequest};
use tonic::{Response, Status};

/// Self-registration always lands on `guest`, which holds nothing. Deciding
/// what a user may do is an administrative act, so the role is never taken
/// from the request -- otherwise anyone could register as an admin.
const DEFAULT_ROLE: &str = crate::auth::rbac::GUEST;

#[derive(sqlx::FromRow)]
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
    if payload.email.trim().is_empty() {
        return Err(Status::invalid_argument("Email is required"));
    }
    if payload.username == payload.email {
        return Err(Status::invalid_argument(
            "Username and email must be different",
        ));
    }

    // Validate passwords match
    if payload.password != payload.password_confirmation {
        return Err(Status::invalid_argument(
            AuthError::PasswordMismatch.to_string(),
        ));
    }

    validate_timezone(&payload.timezone)?;
    let phone_country = validate_phone_country(&payload.phone_country)?;

    let identity_exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM users
               WHERE username = $1 OR email = $1
                  OR username = $2 OR email = $2
           )"#,
    )
    .bind(&payload.username)
    .bind(&payload.email)
    .fetch_one(pool)
    .await
    .map_err(crate::shared::error::internal)?;
    if identity_exists {
        return Err(Status::already_exists("Username or email already exists"));
    }

    let password_hash = hash_password(&payload.password)
        .await
        .map_err(super::password_error)?;

    let role_to_insert = DEFAULT_ROLE;
    let mut transaction = pool
        .begin()
        .await
        .map_err(crate::shared::error::internal)?;

    // The two advisory locks serialize registrations that mention either
    // identifier. Sorting prevents deadlocks when two requests swap username
    // and email, while the second existence check closes the race between the
    // initial validation and the insert.
    let mut identifiers = [payload.username.as_str(), payload.email.as_str()];
    identifiers.sort_unstable();
    for identifier in identifiers {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(identifier)
            .execute(&mut *transaction)
            .await
            .map_err(crate::shared::error::internal)?;
    }

    let identity_exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1
               FROM users
               WHERE username = $1 OR email = $1
                  OR username = $2 OR email = $2
           )"#,
    )
    .bind(&payload.username)
    .bind(&payload.email)
    .fetch_one(&mut *transaction)
    .await
    .map_err(crate::shared::error::internal)?;
    if identity_exists {
        return Err(Status::already_exists("Username or email already exists"));
    }

    // Insert user
    let user = sqlx::query_as::<_, RegisteredUser>(
        r#"
        INSERT INTO users (username, email, password_hash, role, timezone, phone_country)
        VALUES ($1, $2, $3, $4, $5, $6)
        RETURNING id, username, email, role
        "#,
    )
    .bind(payload.username)
    .bind(payload.email)
    .bind(password_hash)
    .bind(role_to_insert)
    .bind(payload.timezone)
    .bind(phone_country.as_ref())
    .fetch_one(&mut *transaction)
    .await
    .map_err(|e| {
        if let Some(db_err) = e.as_database_error() {
            if db_err.constraint() == Some("users_role_fkey") {
                return Status::invalid_argument(format!(
                    "Invalid role specified: '{}'",
                    role_to_insert
                ));
            }
            // Check for specific constraint violations
            if let Some(constraint) = db_err.constraint() {
                if constraint.contains("users_username_key") {
                    return Status::already_exists("Username already exists".to_string());
                }
                if constraint.contains("users_email_key") {
                    return Status::already_exists("Email already exists".to_string());
                }
            }
        }
        if e.to_string().contains("duplicate key") {
            Status::already_exists(AuthError::UserExists.to_string())
        } else {
            crate::shared::error::internal(AuthError::DatabaseError(e.to_string()))
        }
    })?;

    transaction
        .commit()
        .await
        .map_err(crate::shared::error::internal)?;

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
        .ok_or_else(|| crate::shared::error::internal("Registered user has no email"))?;

    Ok(Response::new(AuthResponse {
        id: user.id.to_string(),
        username: user.username,
        email,
        role: user.role,
    }))
}

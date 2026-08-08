// src/auth/handlers/register.rs
use crate::auth::models::AuthError;
use crate::db::PgPool;
use crate::shared::phone_number::validate_phone_country;
use crate::shared::temporal::validate_timezone;
use bcrypt::{DEFAULT_COST, hash};
use common::proto::komp_ac::auth::{AuthResponse, RegisterRequest};
use tonic::{Response, Status};

const DEFAULT_ROLE: &str = "accountant";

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

    // Validate passwords match
    if payload.password != payload.password_confirmation {
        return Err(Status::invalid_argument(
            AuthError::PasswordMismatch.to_string(),
        ));
    }

    validate_timezone(&payload.timezone)?;
    let phone_country = validate_phone_country(&payload.phone_country)?;

    // Hash password
    let password_hash = hash(payload.password, DEFAULT_COST)
        .map_err(|e| Status::internal(AuthError::HashingError(e.to_string()).to_string()))?;

    let role_to_insert = if payload.role.is_empty() {
        DEFAULT_ROLE
    } else {
        &payload.role
    };

    let role_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM roles WHERE name = $1)",
    )
    .bind(role_to_insert)
    .fetch_one(pool)
    .await
    .map_err(|e| Status::internal(AuthError::DatabaseError(e.to_string()).to_string()))?;

    if !role_exists {
        return Err(Status::invalid_argument(format!(
            "Invalid role specified: '{}'",
            role_to_insert
        )));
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
    .fetch_one(pool)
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
            Status::internal(AuthError::DatabaseError(e.to_string()).to_string())
        }
    })?;

    let email = user
        .email
        .ok_or_else(|| Status::internal("Registered user has no email"))?;

    Ok(Response::new(AuthResponse {
        id: user.id.to_string(),
        username: user.username,
        email,
        role: user.role,
    }))
}

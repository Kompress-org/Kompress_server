// src/auth/error.rs

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("Passwords do not match")]
    PasswordMismatch,
    #[error("User already exists")]
    UserExists,
    #[error("Database error: {0}")]
    DatabaseError(#[source] sqlx::Error),
    #[error("Hashing error: {0}")]
    HashingError(String),
    #[error("Invalid credentials")]
    InvalidCredentials,
    #[error("JWT error: {0}")]
    JwtError(String),
    #[error("Configuration error: {0}")]
    ConfigError(String),
}

// src/auth/jwt/keys.rs
//
// The signing material. Held in a `OnceLock` so the hot path reads it without
// locking, and installed once at startup by [`init_jwt`].

use crate::auth::error::AuthError;
use jsonwebtoken::{DecodingKey, EncodingKey};
use std::sync::OnceLock;

static KEYS: OnceLock<Keys> = OnceLock::new();

pub(super) struct Keys {
    pub(super) encoding: EncodingKey,
    pub(super) decoding: DecodingKey,
}

impl Keys {
    /// An empty secret is refused, since anyone could sign tokens with it.
    pub(super) fn new(secret: &[u8]) -> Result<Self, AuthError> {
        if secret.is_empty() {
            return Err(AuthError::ConfigError("JWT_SECRET must not be empty".to_string()));
        }
        let invalid = |error: jsonwebtoken::errors::Error| {
            AuthError::ConfigError(format!("Invalid JWT_SECRET: {error}"))
        };
        Ok(Keys {
            encoding: EncodingKey::from_secret(secret).map_err(invalid)?,
            decoding: DecodingKey::from_secret(secret).map_err(invalid)?,
        })
    }
}

pub fn init_jwt() -> Result<(), AuthError> {
    let secret = std::env::var("JWT_SECRET")
        .map_err(|_| AuthError::ConfigError("JWT_SECRET must be set".to_string()))?;

    KEYS.set(Keys::new(secret.as_bytes())?)
        .map_err(|_| AuthError::ConfigError("Failed to initialize JWT keys".to_string()))?;

    Ok(())
}

pub(super) fn keys() -> Result<&'static Keys, AuthError> {
    KEYS.get()
        .ok_or(AuthError::ConfigError("JWT not initialized".to_string()))
}

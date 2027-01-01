// src/auth/jwt/mod.rs
//
// Minting and verifying access tokens.

pub mod claims;
pub mod keys;

pub use claims::Claims;
pub use keys::init_jwt;

use crate::auth::error::AuthError;
use jiff::Timestamp;
use jsonwebtoken::{Header, Validation, decode, encode};
use uuid::Uuid;

/// Mints an access token for `user_id`, stamped with the session `epoch` the
/// user's row carries right now. The token stops being accepted as soon as that
/// epoch is incremented; see [`crate::auth::sessions`].
pub fn generate_token(
    user_id: Uuid,
    epoch: i32,
    session: Uuid,
    server: Uuid,
    expires: i64,
) -> Result<String, AuthError> {
    let keys = keys::keys()?;

    let issued_at = Timestamp::now();
    let claims = Claims {
        sub: user_id,
        exp: expires,
        iat: issued_at.as_second(),
        epoch,
    };

    let claims = SessionClaims {
        claims,
        sid: session,
        aud: server,
    };
    sign(keys, &claims)
}

fn sign(keys: &keys::Keys, claims: &SessionClaims) -> Result<String, AuthError> {
    encode(&Header::default(), claims, &keys.encoding)
        .map_err(|e| AuthError::JwtError(e.to_string()))
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SessionClaims {
    #[serde(flatten)]
    pub claims: Claims,
    pub sid: Uuid,
    pub aud: Uuid,
}

pub fn validate_session_token(token: &str) -> Result<SessionClaims, AuthError> {
    verify(keys::keys()?, token)
}

fn verify(keys: &keys::Keys, token: &str) -> Result<SessionClaims, AuthError> {
    let mut validation = Validation::default();
    // The audience is matched against this deployment in ensure_live.
    validation.validate_aud = false;
    validation.leeway = 0;
    decode::<SessionClaims>(token, &keys.decoding, &validation)
        .map(|data| data.claims)
        .map_err(|_| AuthError::JwtError("Session expired or invalid; sign in again".into()))
}

pub fn validate_token(token: &str) -> Result<Claims, AuthError> {
    validate_session_token(token).map(|session| session.claims)
}

#[cfg(test)]
mod tests;

// src/auth/jwt/mod.rs
//
// Minting and verifying access tokens.

pub mod claims;
pub mod keys;

pub use claims::Claims;
pub use keys::init_jwt;

use crate::auth::error::AuthError;
use jsonwebtoken::{Header, Validation, decode, encode};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

/// Mints an access token for `user_id`, stamped with the session `epoch` the
/// user's row carries right now. The token stops being accepted as soon as that
/// epoch is incremented; see [`crate::auth::sessions`].
pub fn generate_token(user_id: Uuid, epoch: i32) -> Result<String, AuthError> {
    let keys = keys::keys()?;

    let issued_at = OffsetDateTime::now_utc();
    let exp = issued_at + Duration::days(1);
    let claims = Claims {
        sub: user_id,
        exp: exp.unix_timestamp(),
        iat: issued_at.unix_timestamp(),
        epoch,
    };

    encode(&Header::default(), &claims, &keys.encoding)
        .map_err(|e| AuthError::JwtError(e.to_string()))
}

pub fn validate_token(token: &str) -> Result<Claims, AuthError> {
    let keys = keys::keys()?;

    decode::<Claims>(token, &keys.decoding, &Validation::default())
        .map(|data| data.claims)
        .map_err(|e| AuthError::JwtError(e.to_string()))
}

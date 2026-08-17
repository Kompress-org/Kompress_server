// src/auth/jwt/claims.rs

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Claims {
    pub sub: Uuid,
    pub exp: i64,
    pub iat: i64,
    /// The session generation this token was minted under. A token is accepted
    /// only while this still matches `users.token_epoch`, which is what makes
    /// logout and password changes able to kill tokens already in circulation.
    /// See [`crate::auth::sessions`].
    pub epoch: i32,
}

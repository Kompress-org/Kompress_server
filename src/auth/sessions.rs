// src/auth/sessions.rs
//
// Session revocation.
//
// Tokens are stateless, so nothing can be withdrawn by editing a token that has
// already been handed out. What can be withdrawn is the server's willingness to
// accept it: every user row carries a `token_epoch`, every token carries the
// epoch it was minted under, and a token is honored only while the two agree.
// Incrementing the column is therefore the single act that means "every token
// issued for this user before now is dead", and it is what logout, a password
// change and an administrator revocation all do.
//
// The granularity is deliberate. One counter per user cannot tell one device
// from another, so revoking revokes everywhere -- signing out of the web UI ends
// the TUI session too. Per-device sign-out would need a session identity inside
// the token and a row per live session to match it against, with the rows to
// expire and reap that implies. This is the blunt version, and being blunt is
// what keeps it free of state that can drift.

use sqlx::PgPool;
use tonic::Status;
use uuid::Uuid;

use crate::auth::jwt::Claims;

/// The epoch a token minted for `user_id` right now must carry.
pub async fn current_epoch(pool: &PgPool, user_id: Uuid) -> Result<i32, Status> {
    sqlx::query_scalar::<_, i32>("SELECT token_epoch FROM users WHERE id = $1")
        .bind(user_id)
        .fetch_optional(pool)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to read session epoch: {error}")))?
        .ok_or_else(|| Status::unauthenticated("Authenticated user no longer exists"))
}

/// Kills every token already issued for `user_id`, and returns the epoch that
/// new tokens must now carry.
///
/// The read-modify-write is a single statement so that two concurrent
/// revocations cannot both read the same epoch and collapse into one bump.
pub async fn revoke_all(pool: &PgPool, user_id: Uuid) -> Result<i32, Status> {
    sqlx::query_scalar::<_, i32>(
        "UPDATE users SET token_epoch = token_epoch + 1 WHERE id = $1 RETURNING token_epoch",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to revoke sessions: {error}")))?
    .ok_or_else(|| Status::not_found("User not found"))
}

/// Revokes every token for `user_id` only if their role still matches the role
/// used by the caller's authorization decision.
pub async fn revoke_all_if_role(
    pool: &PgPool,
    user_id: Uuid,
    expected_role: &str,
) -> Result<i32, Status> {
    sqlx::query_scalar::<_, i32>(
        "UPDATE users SET token_epoch = token_epoch + 1
         WHERE id = $1 AND role = $2
         RETURNING token_epoch",
    )
    .bind(user_id)
    .bind(expected_role)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to revoke sessions: {error}")))?
    .ok_or_else(|| {
        Status::aborted("The target user's role changed concurrently; retry session revocation")
    })
}

/// Rejects a token whose epoch a revocation has left behind.
///
/// Every authenticated request runs this, so it is one indexed primary-key
/// lookup on the hot path. That cost is the price of revocation working at all:
/// a stateless token that is never checked against anything cannot be recalled.
pub async fn ensure_current(pool: &PgPool, claims: &Claims) -> Result<(), Status> {
    if current_epoch(pool, claims.sub).await? != claims.epoch {
        return Err(Status::unauthenticated(
            "Session has been revoked; sign in again",
        ));
    }
    Ok(())
}

/// Rejects a revoked token and returns the user's current role from the same lookup.
pub async fn ensure_current_role(pool: &PgPool, claims: &Claims) -> Result<String, Status> {
    let current = sqlx::query_as::<_, (i32, String)>(
        "SELECT token_epoch, role FROM users WHERE id = $1",
    )
    .bind(claims.sub)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to read session: {error}")))?
    .ok_or_else(|| Status::unauthenticated("Authenticated user no longer exists"))?;
    if current.0 != claims.epoch {
        return Err(Status::unauthenticated(
            "Session has been revoked; sign in again",
        ));
    }
    Ok(current.1)
}

// src/auth/sessions.rs
//
// Session revocation.
//
// Every access token carries the user's token_epoch. Incrementing it revokes
// every session issued before that change, including refresh credentials.
// Administrator revocation and explicit "sign out all" use this mechanism.
// Password changes revoke other device sessions while keeping the caller signed in.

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
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-bb0bb8377cf2"))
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
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-4a1793e9900c"))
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
    .ok_or_else(|| crate::i18n::status(tonic::Code::Aborted, "server-a52c0bf8dd35"))
}

/// Rejects a token whose epoch a revocation has left behind.
///
/// Every authenticated request runs this, so it is one indexed primary-key
/// lookup on the hot path. That cost is the price of revocation working at all:
/// a stateless token that is never checked against anything cannot be recalled.
pub async fn ensure_current(pool: &PgPool, claims: &Claims) -> Result<(), Status> {
    if current_epoch(pool, claims.sub).await? != claims.epoch {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-7a0eb9e34707",
        ));
    }
    Ok(())
}

/// Rejects a revoked token and returns the user's current role from the same lookup.
pub async fn ensure_current_role(pool: &PgPool, claims: &Claims) -> Result<String, Status> {
    let current =
        sqlx::query_as::<_, (i32, String)>("SELECT token_epoch, role FROM users WHERE id = $1")
            .bind(claims.sub)
            .fetch_optional(pool)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to read session: {error}")))?
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::Unauthenticated, "server-bb0bb8377cf2")
            })?;
    if current.0 != claims.epoch {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-7a0eb9e34707",
        ));
    }
    Ok(current.1)
}

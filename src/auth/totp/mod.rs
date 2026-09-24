mod crypto;
mod service;
pub(crate) mod preferences;

pub async fn require_recent<T>(pool: &sqlx::PgPool, request: &tonic::Request<T>) -> Result<(), tonic::Status> {
    let actor = crate::ssh_auth::service::binding(request)?;
    let required: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM auth_totp WHERE user_id = $1 AND secret IS NOT NULL)")
        .bind(actor.user).fetch_one(pool).await.map_err(crate::error::internal)?;
    if !required { return Ok(()); }
    let verified: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM connection_sessions WHERE id = $1 AND second_factor_verified_at > $2)")
        .bind(actor.session).bind(crate::connection_management::sessions::now() - 300).fetch_one(pool).await.map_err(crate::error::internal)?;
    if !verified { return Err(tonic::Status::failed_precondition("Verify an authenticator or recovery code in Account Security, or sign in again with a code, then retry this action within five minutes")); }
    Ok(())
}
pub use service::{TwoFactorService, begin_login_on};
#[cfg(test)]
mod database_tests;

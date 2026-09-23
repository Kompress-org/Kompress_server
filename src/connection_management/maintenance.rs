use sqlx::PgPool;
use tonic::Status;
use uuid::Uuid;

pub struct Cleanup(tokio::task::JoinHandle<()>);
impl Drop for Cleanup { fn drop(&mut self) { self.0.abort(); } }

pub fn start_cleanup(pool: PgPool) -> Cleanup {
    Cleanup(tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(3600));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let cutoff = super::sessions::now() - 7 * 24 * 3600;
            let result = sqlx::query(
                "DELETE FROM connection_sessions WHERE id IN (
                 SELECT s.id FROM connection_sessions s JOIN users u ON u.id = s.user_id
                 WHERE s.expires_at < $1 OR s.revoked_at < $1
                    OR s.last_activity_at + s.idle_seconds < $1
                    OR (s.epoch <> u.token_epoch AND s.last_activity_at < $1)
                 ORDER BY s.expires_at LIMIT 1000)")
                .bind(cutoff).execute(&pool).await;
            if let Err(error) = result { tracing::error!(%error, "Connection session cleanup failed"); }
            if let Err(error) = sqlx::query(
                "DELETE FROM auth_passkey_proofs WHERE token_hash IN (
                 SELECT token_hash FROM auth_passkey_proofs WHERE expires_at < $1 ORDER BY expires_at LIMIT 1000)")
                .bind(super::sessions::now()).execute(&pool).await {
                tracing::error!(%error, "Passkey proof cleanup failed");
            }
        }
    }))
}

/// Explicit operation for a restored clone. Reusing the old identity is reserved
/// for replacing the same deployment; a separate deployment must get a new one.
pub async fn reset_identity(pool: &PgPool, expected: Uuid) -> Result<Uuid, Status> {
    let next = Uuid::new_v4();
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let current: Option<Uuid> = sqlx::query_scalar("SELECT instance_id FROM server_identity WHERE singleton FOR UPDATE")
        .fetch_optional(&mut *tx).await.map_err(crate::error::internal)?;
    if current != Some(expected) { return Err(Status::failed_precondition("Server identity does not match; no changes made")); }
    let enrolled: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM auth_passkeys)")
        .fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    if enrolled {
        return Err(Status::failed_precondition("Remove enrolled passkeys before resetting the server identity; their relying party cannot change"));
    }
    let changed = sqlx::query("UPDATE server_identity SET instance_id = $1 WHERE singleton AND instance_id = $2")
        .bind(next).bind(expected).execute(&mut *tx).await.map_err(crate::error::internal)?;
    if changed.rows_affected() != 1 { return Err(Status::failed_precondition("Server identity does not match; no changes made")); }
    sqlx::query("UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, $1)")
        .bind(super::sessions::now()).execute(&mut *tx).await.map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(next)
}

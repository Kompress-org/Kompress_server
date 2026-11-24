use jiff_sqlx::ToSqlx;
use sqlx::PgPool;
use tonic::Status;
use uuid::Uuid;

pub struct Cleanup(tokio::task::JoinHandle<()>);
impl Drop for Cleanup {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub fn start_cleanup(pool: PgPool) -> Cleanup {
    Cleanup(tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(3600));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let cutoff =
                match super::sessions::now().checked_sub(jiff::SignedDuration::from_hours(168)) {
                    Ok(cutoff) => cutoff,
                    Err(error) => {
                        tracing::error!(%error, "Invalid session cleanup cutoff");
                        continue;
                    }
                };
            let result = sqlx::query!(
                "DELETE FROM connection_sessions WHERE id IN (
                 SELECT s.id FROM connection_sessions s JOIN users u ON u.id = s.user_id
                 WHERE s.expires_at < $1 OR s.revoked_at < $1
                    OR s.last_activity_at + make_interval(secs => s.idle_seconds::DOUBLE PRECISION) < $1
                    OR (s.epoch <> u.token_epoch AND s.last_activity_at < $1)
                 ORDER BY s.expires_at LIMIT 1000)", cutoff.to_sqlx() as _)
                .execute(&pool).await;
            if let Err(error) = result {
                tracing::error!(%error, "Connection session cleanup failed");
            }
            let result = sqlx::query!("DELETE FROM auth_totp_challenges WHERE token_hash IN (SELECT token_hash FROM auth_totp_challenges WHERE expires_at <= $1 ORDER BY expires_at LIMIT 1000)", super::sessions::now().to_sqlx() as _)
                .execute(&pool).await;
            if let Err(error) = result {
                tracing::error!(%error, "Authenticator challenge cleanup failed");
            }
        }
    }))
}

/// Explicit operation for a restored clone. Reusing the old identity is reserved
/// for replacing the same deployment; a separate deployment must get a new one.
pub async fn reset_identity(pool: &PgPool, expected: Uuid) -> Result<Uuid, Status> {
    let next = Uuid::new_v4();
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let changed = sqlx::query!(
        "UPDATE server_identity SET instance_id = $1 WHERE singleton AND instance_id = $2",
        next,
        expected,
    )
    .execute(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    if changed.rows_affected() != 1 {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-24f73b4fbeea",
        ));
    }
    sqlx::query!(
        "UPDATE connection_sessions SET revoked_at = COALESCE(revoked_at, $1)",
        super::sessions::now().to_sqlx() as _,
    )
    .execute(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(next)
}

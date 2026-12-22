//! Only two operations are available here. Read the status of an existing
//! submission or archive a confirmed one. Neither operation submits XML.

use std::time::Duration;

use common::proto::kompress::einvoicing::SyncDeliveryRequest;
use tokio::time::{sleep, timeout};
use tonic::Status;

use super::{archive, postman};
use crate::db::DatabaseContext;

pub(crate) fn start(db: DatabaseContext) {
    tokio::spawn(async move {
        loop {
            match attempt(&db).await {
                Ok(true) => continue,
                Ok(false) => (),
                Err(error) => tracing::warn!(%error, "Cannot claim invoice delivery work"),
            }
            sleep(Duration::from_secs(5)).await;
        }
    });
}

#[derive(sqlx::FromRow)]
struct Claim {
    id: i64,
    profile: String,
    confirmed: bool,
    attempts: i32,
    lease: jiff_sqlx::Timestamp,
}

impl Claim {
    async fn run(&self, db: &DatabaseContext) -> Result<(), Status> {
        if self.confirmed {
            archive::archive_delivery(db, &self.profile, self.id, None).await?;
        } else {
            postman::sync(
                db,
                &SyncDeliveryRequest {
                    profile_name: self.profile.clone(),
                    delivery_id: self.id,
                },
            )
            .await?;
        }
        Ok(())
    }
}

pub(super) async fn attempt(db: &DatabaseContext) -> Result<bool, sqlx::Error> {
    // Module tables may not yet exist on a new installation.
    if !sqlx::query_scalar::<_, bool>(
        "SELECT to_regclass('public.einvoicing_deliveries') IS NOT NULL",
    )
    .fetch_one(db.pool())
    .await?
    {
        return Ok(false);
    }
    // Claim in one statement across server processes. The lease outlasts the
    // whole operation and expires on a crash. No transaction spans a request.
    // Company REST only supports GET by provider ID. Replaying a key is a POST.
    let claim = sqlx::query_as::<_, Claim>(
        "WITH due AS (
             SELECT d.id, s.name AS profile
             FROM einvoicing_deliveries d
             JOIN einvoicing_channels c ON c.id = d.channel_id AND c.schema_id = d.schema_id
             JOIN schemas s ON s.id = d.schema_id
             WHERE NOT d.retried AND d.archive_id IS NULL
               AND d.next_attempt_at <= CURRENT_TIMESTAMP
               AND EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = s.name AND module_id = $1)
               AND CASE WHEN d.confirmed_at IS NOT NULL THEN
                   EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = s.name AND module_id = $2)
               ELSE NOT c.disabled AND d.created_at > CURRENT_TIMESTAMP - INTERVAL '30 days'
                   AND d.provider_document_id <> ''
                   AND d.status IN ('accepted', 'unconfirmed') AND (d.progress IS NULL OR d.progress = 'open')
                   AND c.protocol = $3 AND d.route->>'protocol' = c.protocol END
             ORDER BY d.next_attempt_at, d.id LIMIT 1 FOR UPDATE OF d SKIP LOCKED
         )
         UPDATE einvoicing_deliveries d SET next_attempt_at = clock_timestamp() + INTERVAL '2 minutes'
         FROM due WHERE d.id = due.id
         RETURNING d.id, due.profile, d.confirmed_at IS NOT NULL AS confirmed, d.attempts, d.next_attempt_at AS lease",
    )
    .bind(super::ID).bind(crate::modules::legal_archive::ID).bind(super::protocol::Protocol::Ipostar.as_str())
    .fetch_optional(db.pool()).await?;
    let Some(claim) = claim else { return Ok(false) };
    match timeout(Duration::from_secs(90), claim.run(db)).await {
        Ok(Ok(())) => (),
        Ok(Err(error)) => {
            tracing::warn!(id = claim.id, code = ?error.code(), "Invoice delivery work deferred")
        }
        Err(_) => tracing::warn!(id = claim.id, "Invoice delivery work timed out"),
    }
    // Confirmation replaces the poll lease with immediately due archive work.
    // A terminal report or successful archive clears it. Never overwrite either.
    let seconds = (30_i32 << claim.attempts.min(10)).min(6 * 3600);
    sqlx::query(
        "UPDATE einvoicing_deliveries
         SET next_attempt_at = clock_timestamp() + $3::INTEGER * INTERVAL '1 second', attempts = attempts + 1
         WHERE id = $1 AND next_attempt_at = $2",
    )
    .bind(claim.id)
    .bind(claim.lease)
    .bind(seconds)
    .execute(db.pool())
    .await?;
    Ok(true)
}

use crate::db::DatabaseContext;
use sqlx::PgPool;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

const RETENTION_DAYS: i32 = 7;
const CLEANUP_BATCH_SIZE: i64 = 10_000;
const MAX_BATCHES_PER_RUN: usize = 10;
const CLEANUP_INTERVAL: Duration = Duration::from_secs(60 * 60);

pub fn spawn_post_idempotency_cleanup(pool: DatabaseContext) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(CLEANUP_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            match delete_expired_post_idempotency_records(&pool).await {
                Ok(deleted) if deleted > 0 => {
                    tracing::info!(deleted, "Deleted expired POST idempotency records");
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(
                        %error,
                        "Failed to delete expired POST idempotency records"
                    );
                }
            }
        }
    })
}

async fn delete_expired_post_idempotency_records(pool: &DatabaseContext) -> Result<u64, sqlx::Error> {
    let mut deleted_total = 0;
    for _ in 0..MAX_BATCHES_PER_RUN {
        let step = pool.setup_pause.step().await;
        let deleted =
            delete_expired_post_idempotency_batch(pool, RETENTION_DAYS, CLEANUP_BATCH_SIZE).await?;
        drop(step);
        deleted_total += deleted;
        if deleted < CLEANUP_BATCH_SIZE as u64 {
            break;
        }
        tokio::task::yield_now().await;
    }
    Ok(deleted_total)
}

async fn delete_expired_post_idempotency_batch(
    pool: &PgPool,
    retention_days: i32,
    batch_size: i64,
) -> Result<u64, sqlx::Error> {
    sqlx::query!(
        r#"WITH expired AS (
               SELECT actor_id, idempotency_key
               FROM table_data_post_idempotency
               WHERE created_at < CURRENT_TIMESTAMP - make_interval(days => $1)
               ORDER BY created_at
               LIMIT $2
               FOR UPDATE SKIP LOCKED
           )
           DELETE FROM table_data_post_idempotency records
           USING expired
           WHERE records.actor_id = expired.actor_id
             AND records.idempotency_key = expired.idempotency_key"#,
        retention_days,
        batch_size,
    )
    .execute(pool)
    .await
    .map(|result| result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::delete_expired_post_idempotency_batch;
    use sqlx::PgPool;
    use uuid::Uuid;

    async fn insert_record(pool: &PgPool, key: Uuid, age_days: i32) {
        sqlx::query(
            r#"INSERT INTO table_data_post_idempotency
               (actor_id, idempotency_key, profile_name, table_name, request_hash,
                inserted_id, row_revision, created_at)
               VALUES ('00000000-0000-0000-0000-000000000000', $1,
                       'profile', 'table', decode(repeat('00', 32), 'hex'),
                       1, 1, CURRENT_TIMESTAMP - make_interval(days => $2))"#,
        )
        .bind(key)
        .bind(age_days)
        .execute(pool)
        .await
        .unwrap();
    }

    #[sqlx::test]
    async fn cleanup_deletes_only_records_older_than_retention(pool: PgPool) {
        let expired = Uuid::new_v4();
        let retained = Uuid::new_v4();
        insert_record(&pool, expired, 8).await;
        insert_record(&pool, retained, 6).await;

        let deleted = delete_expired_post_idempotency_batch(&pool, 7, 10)
            .await
            .unwrap();

        assert_eq!(deleted, 1);
        let remaining = sqlx::query_scalar::<_, Uuid>(
            "SELECT idempotency_key FROM table_data_post_idempotency",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(remaining, vec![retained]);
    }

    #[sqlx::test]
    async fn cleanup_respects_batch_size(pool: PgPool) {
        for _ in 0..3 {
            insert_record(&pool, Uuid::new_v4(), 8).await;
        }

        let deleted = delete_expired_post_idempotency_batch(&pool, 7, 2)
            .await
            .unwrap();

        assert_eq!(deleted, 2);
        let remaining =
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM table_data_post_idempotency")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(remaining, 1);
    }
}

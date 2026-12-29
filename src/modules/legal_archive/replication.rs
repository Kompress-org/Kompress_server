//! Transfer one committed record at a time. If the process stops after the
//! archive commits, the next attempt compares the entire row before retiring it.

use std::time::Duration;

use anyhow::{Result, ensure};
use common::proto::kompress::backup::ArchiveTransferStatus;
use sqlx::PgPool;
use uuid::Uuid;

use super::chain::ChainRow;
use crate::db::DatabaseContext;

#[derive(sqlx::FromRow)]
struct QueueStatus {
    identity_id: Uuid,
    pending: i64,
    oldest: Option<jiff_sqlx::Timestamp>,
    now: jiff_sqlx::Timestamp,
    error: Option<String>,
}

pub(crate) async fn transfer_status(
    work: &PgPool,
    archive: &PgPool,
    database_name: String,
) -> sqlx::Result<ArchiveTransferStatus> {
    let QueueStatus { identity_id, pending, oldest, now, error } = sqlx::query_as(
        "SELECT (SELECT identity_id FROM legal_archive_pair) AS identity_id,
                count(*) AS pending, min(a.archived_at) AS oldest, CURRENT_TIMESTAMP AS now,
                (SELECT detail FROM legal_archive_transfer_error ORDER BY failed_at DESC LIMIT 1) AS error
         FROM legal_archive_pending p JOIN legal_archive a ON a.id = p.id",
    )
    .fetch_one(work).await?;
    // The queue can be empty throughout an outage. Keep its diagnostics
    // available even if acquiring an archive connection stalls.
    let probe = sqlx::query_scalar::<_, bool>(
        "SELECT identity_id = $1 AND has_table_privilege('legal_archive', 'SELECT')
                AND has_table_privilege('legal_archive', 'INSERT')
         FROM legal_archive_pair",
    )
    .bind(identity_id)
    .fetch_one(archive);
    let healthy = matches!(tokio::time::timeout(Duration::from_secs(2), probe).await, Ok(Ok(true)));
    Ok(ArchiveTransferStatus {
        database_name,
        healthy,
        pending,
        oldest_age_seconds: oldest.map_or(0, |time| {
            now.to_jiff()
                .duration_since(time.to_jiff())
                .as_secs()
                .max(0)
        }),
        last_error: error.unwrap_or_default(),
    })
}

pub(crate) fn start_replication(db: &DatabaseContext) -> tokio::task::JoinHandle<()> {
    let work = db.pool().clone();
    let archive = db
        .archive_pool()
        .expect("archive prepared at startup")
        .clone();
    tokio::spawn(async move {
        loop {
            match transfer(&work, &archive).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => tracing::error!(%error, "Cannot process the legal archive queue"),
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    })
}

/// The shared lock covers both commits. A dump can pause us between records.
/// A second worker may wait for this row, but must never skip a predecessor.
async fn transfer(work: &PgPool, archive: &PgPool) -> Result<bool> {
    let mut tx = work.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    let available: bool = sqlx::query_scalar(
        "SELECT pg_try_advisory_xact_lock_shared(hashtextextended('legal_archive_dump', 0))",
    )
    .fetch_one(&mut *tx)
    .await?;
    if !available {
        tx.rollback().await?;
        return Ok(false);
    }
    let entry = sqlx::query_as::<_, ChainRow>(
        "SELECT a.*, a.metadata::text AS metadata_text, p.content
         FROM legal_archive_pending p JOIN legal_archive a ON a.id = p.id
         WHERE NOT EXISTS (
             SELECT 1 FROM legal_archive_transfer_error e JOIN legal_archive failed ON failed.id = e.id
             WHERE failed.schema_id = a.schema_id AND e.failed_at > CURRENT_TIMESTAMP - INTERVAL '30 seconds'
         )
         ORDER BY p.id LIMIT 1 FOR UPDATE OF p",
    )
    .fetch_optional(&mut *tx).await?;
    let Some(entry) = entry else {
        tx.rollback().await?;
        return Ok(false);
    };
    let pair: Uuid = sqlx::query_scalar("SELECT identity_id FROM legal_archive_pair")
        .fetch_one(&mut *tx)
        .await?;
    // A stalled connection must not keep a backup waiting indefinitely. Even
    // an uncertain COMMIT is safe to retry because the row is checked on replay.
    let outcome = tokio::time::timeout(Duration::from_secs(120), copy(archive, pair, &entry))
        .await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("Archive transfer timed out")));
    match outcome {
        Ok(()) => {
            sqlx::query("DELETE FROM legal_archive_pending WHERE id = $1")
                .bind(entry.id)
                .execute(&mut *tx)
                .await?;
        }
        Err(error) => {
            tracing::error!(id = entry.id, schema_id = entry.schema_id, %error, "Legal archive transfer deferred");
            sqlx::query(
                "INSERT INTO legal_archive_transfer_error (id, failed_at, detail)
                 VALUES ($1, clock_timestamp(), $2)
                 ON CONFLICT (id) DO UPDATE SET failed_at = EXCLUDED.failed_at, detail = EXCLUDED.detail",
            )
            .bind(entry.id).bind(error.to_string()).execute(&mut *tx).await?;
        }
    }
    tx.commit().await?;
    Ok(true)
}

async fn copy(archive: &PgPool, pair: Uuid, entry: &ChainRow) -> Result<()> {
    let mut tx = archive.begin().await?;
    let identity: Uuid = sqlx::query_scalar("SELECT identity_id FROM legal_archive_pair")
        .fetch_one(&mut *tx)
        .await?;
    ensure!(pair == identity, "Archive database identity mismatch");

    let previous: Option<String> = sqlx::query_scalar(
        "SELECT chain_sha256 FROM legal_archive WHERE schema_id = $1 AND id < $2 ORDER BY id DESC LIMIT 1",
    )
    .bind(entry.schema_id).bind(entry.id).fetch_optional(&mut *tx).await?;
    if let Some(problem) = entry.problem(previous.as_deref()) {
        anyhow::bail!("{problem}");
    }

    // Keep PostgreSQL's exact JSONB numeric representation through the transfer.
    let inserted: Option<bool> = sqlx::query_scalar(
        "INSERT INTO legal_archive
             (id, schema_id, kind, title, media_type, content, content_sha256, byte_size,
              search_text, source_table_id, source_record_id, metadata, archived_by,
              prev_entry_sha256, chain_sha256, retain_until, chain_version, archived_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::text::jsonb, $13, $14, $15, $16, $17, $18)
         ON CONFLICT (id) DO NOTHING
         RETURNING encode(sha256(content), 'hex') = content_sha256",
    )
    .bind(entry.id).bind(entry.schema_id).bind(&entry.kind).bind(&entry.title)
    .bind(&entry.media_type).bind(entry.content.as_deref()).bind(&entry.content_sha256)
    .bind(entry.byte_size).bind(&entry.search_text).bind(entry.source_table_id)
    .bind(entry.source_record_id).bind(&entry.metadata_text).bind(entry.archived_by)
    .bind(&entry.prev_entry_sha256).bind(&entry.chain_sha256).bind(entry.retain_until)
    .bind(entry.chain_version).bind(entry.archived_at)
    .fetch_optional(&mut *tx).await?;
    if let Some(valid) = inserted {
        ensure!(valid, "Archive content changed during transfer");
    } else {
        let saved = sqlx::query_as::<_, ChainRow>(
            "SELECT a.*, a.metadata::text AS metadata_text FROM legal_archive a WHERE schema_id = $1 AND id = $2",
        )
        .bind(entry.schema_id).bind(entry.id).fetch_optional(&mut *tx).await?;
        ensure!(
            saved.as_ref() == Some(entry),
            "Archive entry differs from queued record"
        );
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::legal_archive::service;
    use crate::modules::xml::tests::database::{PROFILE, setup};
    use common::proto::kompress::legal_archive as api;

    // Separate search paths give the SQLx test database two independent
    // transactions and schemas without touching the configured archive.
    async fn fixture(pool: &PgPool) -> (DatabaseContext, PgPool, Uuid) {
        let (db, _) = setup(pool, &["legal_archive"]).await;
        sqlx::query("CREATE SCHEMA archive_store")
            .execute(pool)
            .await
            .unwrap();
        let options = (*pool.connect_options())
            .clone()
            .options([("search_path", "archive_store")]);
        let archive = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        sqlx::raw_sql(include_str!(
            "../../../migrations/archive/20261229135549_create_legal_archive.sql"
        ))
        .execute(&archive)
        .await
        .unwrap();
        let pair: Uuid = sqlx::query_scalar("SELECT identity_id FROM legal_archive_pair")
            .fetch_one(pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO legal_archive_pair (identity_id) VALUES ($1)")
            .bind(pair)
            .execute(&archive)
            .await
            .unwrap();
        (db.with_archive(archive.clone()), archive, pair)
    }

    async fn store(db: &DatabaseContext, title: &str) -> api::Entry {
        service::store_file(
            db,
            api::StoreFileRequest {
                profile_name: PROFILE.into(),
                title: title.into(),
                media_type: "application/pdf".into(),
                content: vec![0, 1, 255, 7],
                metadata_json: r#"{"note":"original"}"#.into(),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap()
    }

    #[sqlx::test(migrations = false)]
    async fn archive_outage_is_visible_with_an_empty_queue_and_reads_are_retryable(pool: PgPool) {
        let (db, archive, _) = fixture(&pool).await;
        let original = store(&db, "Stored").await;
        assert!(transfer(&pool, &archive).await.unwrap());
        let status = transfer_status(&pool, &archive, "archive_store".into()).await.unwrap();
        assert!(status.healthy);
        assert_eq!(status.pending, 0);

        archive.close().await;
        let status = transfer_status(&pool, &archive, "archive_store".into()).await.unwrap();
        assert!(!status.healthy);
        assert_eq!(status.pending, 0);
        let read = service::get_entry(&db, PROFILE, original.id).await.unwrap_err();
        assert_eq!(read.code(), tonic::Code::Unavailable);
        let verify = service::verify_chain(&db, PROFILE).await.unwrap_err();
        assert_eq!(verify.code(), tonic::Code::Unavailable);

        let queued = store(&db, "Queued").await;
        assert!(transfer(&pool, &archive).await.unwrap());
        let status = transfer_status(&pool, &archive, "archive_store".into()).await.unwrap();
        assert!(!status.healthy);
        assert_eq!(status.pending, 1);
        assert!(!status.last_error.is_empty());
        assert_eq!(service::get_entry(&db, PROFILE, queued.id).await.unwrap(), queued);
    }

    #[sqlx::test(migrations = false)]
    async fn archive_transfer_resumes_after_remote_commit(pool: PgPool) {
        let (db, archive, pair) = fixture(&pool).await;
        let first = store(&db, "First").await;
        let second = store(&db, "Second").await;
        let row: ChainRow = sqlx::query_as(
            "SELECT a.*, a.metadata::text AS metadata_text, p.content
             FROM legal_archive a JOIN legal_archive_pending p USING (id) WHERE a.id = $1",
        )
        .bind(first.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(copy(&archive, Uuid::new_v4(), &row).await.is_err());
        copy(&archive, pair, &row).await.unwrap();
        // Simulate a crash before retiring the first pending row.
        assert!(transfer(&pool, &archive).await.unwrap());
        assert_eq!(
            service::get_entry(&db, PROFILE, first.id).await.unwrap(),
            first
        );
        assert_eq!(
            service::get_entry(&db, PROFILE, second.id).await.unwrap(),
            second
        );
        assert!(service::verify_chain(&db, PROFILE).await.unwrap().valid);
        assert!(transfer(&pool, &archive).await.unwrap());
        assert!(!transfer(&pool, &archive).await.unwrap());
        let report = service::verify_chain(&db, PROFILE).await.unwrap();
        assert!(report.valid);
        assert_eq!(report.verified_count, 2);
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM legal_archive ORDER BY id")
            .fetch_all(&archive)
            .await
            .unwrap();
        assert_eq!(ids, [first.id, second.id]);
        assert!(
            sqlx::query("DELETE FROM legal_archive")
                .execute(&archive)
                .await
                .is_err()
        );
        archive.close().await;
    }

    #[sqlx::test(migrations = false)]
    async fn archive_rollback_and_failed_profile_do_not_block_other_profiles(pool: PgPool) {
        let (db, archive, _) = fixture(&pool).await;
        let other: i64 =
            sqlx::query_scalar("INSERT INTO schemas (name) VALUES ('other') RETURNING id")
                .fetch_one(&pool)
                .await
                .unwrap();
        let other_record = || service::Store {
            kind: super::super::EntryKind::File,
            title: "Other profile".into(),
            media_type: "text/plain".into(),
            content: b"other".to_vec(),
            search_text: String::new(),
            source: None,
            metadata: serde_json::json!({}),
            archived_by: None,
        };
        let mut tx = pool.begin().await.unwrap();
        service::store_on(&mut tx, other, other_record())
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        assert!(!transfer(&pool, &archive).await.unwrap());

        let first = store(&db, "Interrupted").await;
        store(&db, "Must wait for the first").await;
        sqlx::query(
            "INSERT INTO legal_archive_transfer_error (id, failed_at, detail)
             VALUES ($1, CURRENT_TIMESTAMP, 'deferred')",
        )
        .bind(first.id)
        .execute(&pool)
        .await
        .unwrap();
        let mut tx = pool.begin().await.unwrap();
        let ready = service::store_on(&mut tx, other, other_record())
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert!(transfer(&pool, &archive).await.unwrap());
        let copied: Vec<i64> = sqlx::query_scalar("SELECT id FROM legal_archive")
            .fetch_all(&archive)
            .await
            .unwrap();
        assert_eq!(copied, [ready]);
        let status = transfer_status(&pool, &archive, "archive_store".into())
            .await
            .unwrap();
        assert_eq!(status.pending, 2);
        assert_eq!(status.last_error, "deferred");
        sqlx::query("DELETE FROM legal_archive_transfer_error")
            .execute(&pool)
            .await
            .unwrap();
        assert!(transfer(&pool, &archive).await.unwrap());
        assert!(transfer(&pool, &archive).await.unwrap());
        assert!(service::verify_chain(&db, PROFILE).await.unwrap().valid);
        archive.close().await;
    }

    #[sqlx::test(migrations = false)]
    async fn archive_dump_pauses_transfer_and_conflict_preserves_bytes(pool: PgPool) {
        let (db, archive, _) = fixture(&pool).await;
        let first = store(&db, "First").await;
        let mut dump = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('legal_archive_dump', 0))")
            .execute(&mut *dump)
            .await
            .unwrap();
        assert!(!transfer(&pool, &archive).await.unwrap());
        dump.rollback().await.unwrap();
        sqlx::query(
            "INSERT INTO legal_archive (id, schema_id, kind, title, media_type, content, content_sha256,
                 byte_size, chain_sha256)
             VALUES ($1, 1, 'file', 'Conflict', 'application/pdf', $2, repeat('0', 64), 1, repeat('0', 64))",
        ).bind(first.id).bind(&[1_u8][..]).execute(&archive).await.unwrap();
        assert!(transfer(&pool, &archive).await.unwrap());
        assert!(!transfer(&pool, &archive).await.unwrap());
        let status = transfer_status(&pool, &archive, "archive_store".into())
            .await
            .unwrap();
        assert_eq!(status.pending, 1);
        assert!(!status.last_error.is_empty());
        assert_eq!(
            service::get_entry(&db, PROFILE, first.id).await.unwrap(),
            first
        );
        archive.close().await;
    }
}

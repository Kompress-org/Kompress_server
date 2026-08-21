use common::proto::komp_ac::tables_data::PostTableDataBulkRow;
use prost::Message;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use std::collections::HashSet;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::search::IndexCommand;

use super::operations::post_table_data::{
    apply_staged_rows_in_transaction, notify_committed_import_rows,
};
use super::retry::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

const MAX_STAGE_ROWS: usize = 10_000;

pub(crate) async fn begin(
    pool: &PgPool,
    actor_id: Uuid,
    profile_name: &str,
) -> Result<Uuid, Status> {
    crate::catalog::table_resolution::require_data_scope(pool, profile_name).await?;
    let import_id = Uuid::new_v4();
    let mut transaction = pool.begin().await.map_err(|error| {
        crate::error::internal(format!(
            "Failed to start import session transaction: {error}"
        ))
    })?;
    // Staging has no profile side effects, so an abandoned session is safe to replace when the
    // same actor explicitly starts over.
    sqlx::query("DELETE FROM table_data_imports WHERE actor_id = $1 AND profile_name = $2")
        .bind(actor_id)
        .bind(profile_name)
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to replace stale import: {error}"))
        })?;
    sqlx::query(
        r#"INSERT INTO table_data_imports (id, actor_id, profile_name)
           VALUES ($1, $2, $3)"#,
    )
    .bind(import_id)
    .bind(actor_id)
    .bind(profile_name)
    .execute(&mut *transaction)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to start import staging session: {error}"))
    })?;
    transaction.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit import session: {error}"))
    })?;
    Ok(import_id)
}

pub(crate) async fn profile_for_actor(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
) -> Result<String, Status> {
    sqlx::query_scalar::<_, String>(
        "SELECT profile_name FROM table_data_imports WHERE id = $1 AND actor_id = $2",
    )
    .bind(import_id)
    .bind(actor_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load import session: {error}")))?
    .ok_or_else(|| Status::not_found("Import session not found"))
}

pub(crate) async fn stage(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
    table_name: &str,
    rows: Vec<PostTableDataBulkRow>,
) -> Result<(i64, i64), Status> {
    if rows.is_empty() {
        return Err(Status::invalid_argument(
            "Import chunk requires at least one row",
        ));
    }
    if rows.len() > MAX_STAGE_ROWS {
        return Err(Status::invalid_argument(format!(
            "Import chunk supports at most {MAX_STAGE_ROWS} rows"
        )));
    }

    let staged_rows = i64::try_from(rows.len())
        .map_err(|_| Status::invalid_argument("Import chunk is too large"))?;
    let mut transaction = pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start staging transaction: {error}"))
    })?;
    let status = sqlx::query_scalar::<_, String>(
        r#"SELECT status FROM table_data_imports
           WHERE id = $1 AND actor_id = $2 FOR UPDATE"#,
    )
    .bind(import_id)
    .bind(actor_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock import session: {error}")))?;
    if status.as_deref() != Some("staging") {
        return Err(Status::not_found("Import session not found"));
    }

    let mut insert = QueryBuilder::<Postgres>::new(
        "INSERT INTO table_data_import_staged_rows (import_id, table_name, row_payload) ",
    );
    insert.push_values(rows, |mut values, row| {
        values
            .push_bind(import_id)
            .push_bind(table_name)
            .push_bind(row.encode_to_vec());
    });
    insert
        .build()
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to stage import rows: {error}")))?;
    sqlx::query("UPDATE table_data_imports SET updated_at = CURRENT_TIMESTAMP WHERE id = $1")
        .bind(import_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to update import session: {error}"))
        })?;
    let total = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*)::BIGINT FROM table_data_import_staged_rows WHERE import_id = $1",
    )
    .bind(import_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to count staged rows: {error}")))?;
    transaction.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit staged import chunk: {error}"))
    })?;
    Ok((staged_rows, total))
}

pub(crate) async fn staged_tables_for_actor(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
) -> Result<(String, Vec<String>, Option<i64>), Status> {
    let (profile_name, status, inserted_rows) = sqlx::query_as::<_, (String, String, Option<i64>)>(
        r#"SELECT profile_name, status, inserted_rows
           FROM table_data_imports WHERE id = $1 AND actor_id = $2"#,
    )
    .bind(import_id)
    .bind(actor_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load import session: {error}")))?
    .ok_or_else(|| Status::not_found("Import session not found"))?;
    if status == "committed" {
        return Ok((profile_name, Vec::new(), inserted_rows));
    }
    let tables = sqlx::query_scalar::<_, String>(
        r#"SELECT DISTINCT staged.table_name
           FROM table_data_import_staged_rows staged
           JOIN table_data_imports import ON import.id = staged.import_id
           WHERE import.id = $1 AND import.actor_id = $2
           ORDER BY staged.table_name"#,
    )
    .bind(import_id)
    .bind(actor_id)
    .fetch_all(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load staged tables: {error}")))?;
    Ok((profile_name, tables, None))
}

pub(crate) async fn commit(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
    authorized_tables: &[String],
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<i64, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = commit_attempt(
            pool,
            import_id,
            actor_id,
            authorized_tables,
            indexer_tx,
            user_timezone,
            phone_country,
        )
        .await;
        match result {
            Err(status)
                if attempt < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                wait_before_transaction_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(crate::error::internal(
        "Import transaction retry loop exhausted",
    ))
}

async fn commit_attempt(
    pool: &PgPool,
    import_id: Uuid,
    actor_id: Uuid,
    authorized_tables: &[String],
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<i64, Status> {
    let mut transaction = pool.begin().await.map_err(|error| {
        crate::error::internal(format!("Failed to start import transaction: {error}"))
    })?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to isolate import: {error}")))?;

    let (profile_name, status, inserted_rows) = sqlx::query_as::<_, (String, String, Option<i64>)>(
        r#"SELECT profile_name, status, inserted_rows FROM table_data_imports
           WHERE id = $1 AND actor_id = $2 FOR UPDATE"#,
    )
    .bind(import_id)
    .bind(actor_id)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to lock import session: {error}")))?
    .ok_or_else(|| Status::not_found("Import session not found"))?;
    if status == "committed" {
        transaction.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to finish committed import lookup: {error}"))
        })?;
        return inserted_rows.ok_or_else(|| {
            crate::error::internal("Committed import is missing its inserted row count")
        });
    }

    let staged = sqlx::query(
        r#"SELECT table_name, row_payload
           FROM table_data_import_staged_rows
           WHERE import_id = $1 ORDER BY ordinal"#,
    )
    .bind(import_id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load staged rows: {error}")))?;
    if staged.is_empty() {
        return Err(Status::failed_precondition(
            "Import contains no staged rows",
        ));
    }
    let authorized_tables = authorized_tables
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let mut rows = Vec::with_capacity(staged.len());
    for row in staged {
        let table_name: String = row
            .try_get("table_name")
            .map_err(|error| crate::error::internal(format!("Invalid staged table: {error}")))?;
        let payload: Vec<u8> = row
            .try_get("row_payload")
            .map_err(|error| crate::error::internal(format!("Invalid staged row: {error}")))?;
        // Authorization is checked before entering the long-running transaction. Recheck the
        // exact staged table set here so a concurrently staged table cannot cross that boundary.
        if !authorized_tables.contains(table_name.as_str()) {
            return Err(Status::permission_denied(
                "Import changed while it was being authorized; retry the import",
            ));
        }
        let decoded = PostTableDataBulkRow::decode(payload.as_slice()).map_err(|error| {
            crate::error::internal(format!("Stored import row could not be decoded: {error}"))
        })?;
        rows.push((table_name, decoded));
    }

    let responses = apply_staged_rows_in_transaction(
        pool,
        &mut transaction,
        &profile_name,
        &rows,
        Some(actor_id),
        indexer_tx,
        user_timezone,
        phone_country,
    )
    .await?;
    let inserted_rows = i64::try_from(responses.len())
        .map_err(|_| crate::error::internal("Committed import row count overflowed"))?;
    sqlx::query("DELETE FROM table_data_import_staged_rows WHERE import_id = $1")
        .bind(import_id)
        .execute(&mut *transaction)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to clear staged rows: {error}")))?;
    sqlx::query(
        r#"UPDATE table_data_imports
           SET status = 'committed', inserted_rows = $2, updated_at = CURRENT_TIMESTAMP
           WHERE id = $1"#,
    )
    .bind(import_id)
    .bind(inserted_rows)
    .execute(&mut *transaction)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to finalize import: {error}")))?;
    transaction.commit().await.map_err(|error| {
        crate::error::internal(format!("Failed to commit complete import: {error}"))
    })?;
    notify_committed_import_rows(indexer_tx, &profile_name, &responses).await;
    Ok(inserted_rows)
}

pub(crate) async fn abort(pool: &PgPool, import_id: Uuid, actor_id: Uuid) -> Result<bool, Status> {
    let deleted = sqlx::query(
        "DELETE FROM table_data_imports WHERE id = $1 AND actor_id = $2 AND status = 'staging'",
    )
    .bind(import_id)
    .bind(actor_id)
    .execute(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to abort import: {error}")))?
    .rows_affected();
    Ok(deleted == 1)
}
